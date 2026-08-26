use std::ffi::OsString;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use tickr::installation_store::InstallationStore;
use tickr_conductor::config::ControlPlaneRelayConfig;
use tickr_proto::installation::installation_bootstrap::Variant;
use tickr_proto::installation::InstallationBootstrap;
use uuid::Uuid;

const CONTROL_PLANE_HARNESS_ENV: &str = "TICKR_GUEST_ONBOARDING_SMOKE_HARNESS";
const WORKFLOW_PAYLOAD_SENTINEL: &str = "guest-release-payload-sentinel";

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct ManagedProcess {
    label: &'static str,
    child: Child,
    stdin: ChildStdin,
    logs: Arc<Mutex<Vec<String>>>,
}

impl ManagedProcess {
    fn start(
        label: &'static str,
        binary: &Path,
        arguments: &[&str],
        environment: &[(String, OsString)],
        current_dir: &Path,
    ) -> Result<Self> {
        let mut child = Command::new(binary)
            .args(arguments)
            .envs(environment.iter().cloned())
            .current_dir(current_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("starting {label} from {}", binary.display()))?;
        let stdin = child.stdin.take().context("capturing process stdin")?;
        let stdout = child.stdout.take().context("capturing process stdout")?;
        let stderr = child.stderr.take().context("capturing process stderr")?;
        let logs = Arc::new(Mutex::new(Vec::new()));
        for reader in [
            Box::new(stdout) as Box<dyn Read + Send>,
            Box::new(stderr) as Box<dyn Read + Send>,
        ] {
            let captured = Arc::clone(&logs);
            thread::spawn(move || {
                for line in BufReader::new(reader).lines().map_while(Result::ok) {
                    lock(&captured).push(line);
                }
            });
        }
        Ok(Self {
            label,
            child,
            stdin,
            logs,
        })
    }

    fn ensure_running(&mut self) -> Result<()> {
        if let Some(status) = self.child.try_wait()? {
            bail!(
                "{} exited early with {status}; logs={:?}",
                self.label,
                self.logs()
            );
        }
        Ok(())
    }

    fn wait_for_event(&mut self, event: &str, timeout: Duration) -> Result<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            self.ensure_running()?;
            for line in self.logs() {
                let Some(payload) = line.strip_prefix("SMOKE:") else {
                    continue;
                };
                let value: Value = serde_json::from_str(payload)?;
                if value["event"] == event {
                    return Ok(value);
                }
            }
            if Instant::now() >= deadline {
                bail!(
                    "{} did not emit {event}; logs={:?}",
                    self.label,
                    self.logs()
                );
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn command(&mut self, command: &str, event: &str, timeout: Duration) -> Result<Value> {
        writeln!(self.stdin, "{command}")?;
        self.stdin.flush()?;
        self.wait_for_event(event, timeout)
    }

    fn wait_for_exit(&mut self, timeout: Duration) -> Result<Vec<String>> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.child.try_wait()?.is_some() {
                return Ok(self.logs());
            }
            if Instant::now() >= deadline {
                bail!("{} did not exit; logs={:?}", self.label, self.logs());
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn stop(&mut self) -> Result<Vec<String>> {
        if self.child.try_wait()?.is_none() {
            self.child.kill()?;
            let _ = self.child.wait()?;
        }
        Ok(self.logs())
    }

    fn logs(&self) -> Vec<String> {
        lock(&self.logs).clone()
    }
}

impl Drop for ManagedProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct SmokeEnvironment {
    _root: tempfile::TempDir,
    home: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
    api_address: SocketAddr,
}

impl SmokeEnvironment {
    fn new() -> Result<Self> {
        let root = tempfile::Builder::new().prefix("go-").tempdir_in("/tmp")?;
        let home = root.path().join("home");
        let config_home = root.path().join("config");
        let data_home = root.path().join("data");
        for path in [&home, &config_home, &data_home] {
            fs::create_dir_all(path)?;
        }
        Ok(Self {
            _root: root,
            home,
            config_home,
            data_home,
            api_address: reserve_loopback_address()?,
        })
    }

    fn command_environment(&self) -> Vec<(String, OsString)> {
        vec![
            ("HOME".to_owned(), self.home.as_os_str().to_owned()),
            (
                "XDG_CONFIG_HOME".to_owned(),
                self.config_home.as_os_str().to_owned(),
            ),
            (
                "XDG_DATA_HOME".to_owned(),
                self.data_home.as_os_str().to_owned(),
            ),
            (
                "TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK".to_owned(),
                "true".into(),
            ),
            (
                "TICKR_API_BIND_ADDR".to_owned(),
                self.api_address.to_string().into(),
            ),
            (
                "TICKR_DSL_PATHS".to_owned(),
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("dsl")
                    .into_os_string(),
            ),
            (
                "TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS".to_owned(),
                "1".into(),
            ),
            (
                "TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS".to_owned(),
                "1".into(),
            ),
            ("TICKR_RELAY_MAX_HALF_OPEN_SECONDS".to_owned(), "2".into()),
            ("NO_COLOR".to_owned(), "1".into()),
        ]
    }

    fn install_process_environment(&self) {
        for (name, value) in self.command_environment() {
            std::env::set_var(name, value);
        }
    }

    fn api_origin(&self) -> String {
        format!("http://{}", self.api_address)
    }
}

fn reserve_loopback_address() -> Result<SocketAddr> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener
        .local_addr()
        .context("reading reserved loopback address")
}

fn run_command(
    binary: &Path,
    arguments: &[&str],
    environment: &[(String, OsString)],
    current_dir: &Path,
) -> Result<Output> {
    Command::new(binary)
        .args(arguments)
        .envs(environment.iter().cloned())
        .current_dir(current_dir)
        .output()
        .with_context(|| format!("running {} {}", binary.display(), arguments.join(" ")))
}

fn assert_success(output: &Output, operation: &str) -> Result<()> {
    if !output.status.success() {
        bail!(
            "{operation} failed with {}; stdout={}; stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

async fn wait_for_http(process: &mut ManagedProcess, client: &Client, url: &str) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        process.ensure_running()?;
        if let Ok(response) = client.get(url).send().await {
            if response.status().is_success() {
                if let Ok(value) = response.json::<Value>().await {
                    return Ok(value);
                }
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "{} did not expose {url}; logs={:?}",
                process.label,
                process.logs()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_lite_readiness(
    lite: &mut ManagedProcess,
    client: &Client,
    api_origin: &str,
    expected: &str,
    timeout: Duration,
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        lite.ensure_running()?;
        if let Ok(response) = client.get(format!("{api_origin}/health")).send().await {
            if let Ok(body) = response.json::<Value>().await {
                if body["status"] == expected {
                    return Ok(());
                }
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "Tickr Lite readiness did not become {expected}; logs={:?}",
                lite.logs()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_workflow_ready(
    lite: &mut ManagedProcess,
    client: &Client,
    api_origin: &str,
    workflow_id: &str,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        lite.ensure_running()?;
        if let Ok(response) = client
            .get(format!("{api_origin}/api/workflows"))
            .send()
            .await
        {
            if response.status().is_success() {
                let workflows = response.json::<Value>().await?;
                if let Some(workflow) = workflows
                    .as_array()
                    .and_then(|items| items.iter().find(|workflow| workflow["id"] == workflow_id))
                {
                    match workflow["build_status"].as_str() {
                        Some("Ready") => return Ok(()),
                        Some("BuildFailed") => bail!("release Workflow build failed: {workflow}"),
                        _ => {}
                    }
                }
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "release Workflow did not become Ready; logs={:?}",
                lite.logs()
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_completed_run(
    lite: &mut ManagedProcess,
    client: &Client,
    api_origin: &str,
    workflow_id: &str,
) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        lite.ensure_running()?;
        let response = client
            .get(format!("{api_origin}/api/runs"))
            .query(&[("workflow_id", workflow_id)])
            .send()
            .await?;
        if response.status().is_success() {
            let page = response.json::<Value>().await?;
            if let Some(run) = page["items"].as_array().and_then(|items| {
                items
                    .iter()
                    .find(|run| run["workflow_id"] == workflow_id && run["state"] == "Completed")
            }) {
                return Ok(run.clone());
            }
        }
        if Instant::now() >= deadline {
            bail!("release Workflow did not complete; logs={:?}", lite.logs());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn response_json(response: reqwest::Response, operation: &str) -> Result<Value> {
    let status = response.status();
    let body = response.text().await?;
    if !status.is_success() {
        bail!("{operation} failed with {status}: {body}");
    }
    serde_json::from_str(&body).with_context(|| format!("decoding {operation} response: {body}"))
}

fn add_output_surfaces(output: &Output, surfaces: &mut Vec<String>) {
    surfaces.push(String::from_utf8_lossy(&output.stdout).into_owned());
    surfaces.push(String::from_utf8_lossy(&output.stderr).into_owned());
}

fn assert_observability_safe(surfaces: &[String], credential: &str, bootstrap: &[u8]) {
    let bootstrap_text = String::from_utf8_lossy(bootstrap);
    for surface in surfaces {
        assert!(
            !surface.contains(credential),
            "surface exposed Guest credential"
        );
        assert!(
            !surface.contains(bootstrap_text.as_ref()),
            "surface exposed Guest bootstrap payload"
        );
        assert!(
            !surface.contains(WORKFLOW_PAYLOAD_SENTINEL),
            "surface exposed Guest Workflow payload"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "cross-repository release proof; run through `just guest-onboarding-release <tickr-ctrl-root>`"]
async fn guest_onboarding_release_smoke() -> Result<()> {
    let harness_binary = std::env::var_os(CONTROL_PLANE_HARNESS_ENV)
        .map(PathBuf::from)
        .context("TICKR_GUEST_ONBOARDING_SMOKE_HARNESS is required")?;
    let control_root = harness_binary
        .parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
        .and_then(Path::parent)
        .context("control-plane harness must live below <root>/target/debug/examples")?
        .to_owned();
    let cli_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let environment = SmokeEnvironment::new()?;
    environment.install_process_environment();
    assert_eq!(fs::read_dir(&environment.config_home)?.count(), 0);
    assert_eq!(fs::read_dir(&environment.data_home)?.count(), 0);

    let mut frontend = ManagedProcess::start(
        "Control-plane harness",
        &harness_binary,
        &[],
        &[],
        &control_root,
    )?;
    let ready = frontend.wait_for_event("ready", Duration::from_secs(90))?;
    let http_origin = ready["http_origin"]
        .as_str()
        .context("Control-plane harness omitted HTTP origin")?
        .to_owned();
    let client = Client::new();
    wait_for_http(
        &mut frontend,
        &client,
        &format!("{http_origin}/api/internal/health"),
    )
    .await?;

    let receipt = Uuid::new_v4();
    let bootstrap_response = client
        .post(format!("{http_origin}/api/installations/guest-bootstrap"))
        .header("idempotency-key", receipt.to_string())
        .header("x-forwarded-for", "198.51.100.42")
        .body(Vec::new())
        .send()
        .await?;
    assert_eq!(bootstrap_response.status(), StatusCode::CREATED);
    let bootstrap_bytes = bootstrap_response.bytes().await?.to_vec();
    let bootstrap: InstallationBootstrap = serde_json::from_slice(&bootstrap_bytes)?;
    let guest = match bootstrap.variant.as_ref() {
        Some(Variant::Guest(guest)) => guest,
        _ => bail!("public Guest bootstrap returned a non-Guest variant"),
    };
    let credential = guest
        .credential
        .as_ref()
        .context("Guest bootstrap omitted credential")?
        .credential
        .clone();
    let tenant_slug = bootstrap.tenant_slug.clone();
    let tenant_id = bootstrap.tenant_id.clone();
    let bundle_path = environment._root.path().join("guest-bootstrap.json");
    fs::write(&bundle_path, &bootstrap_bytes)?;

    let command_environment = environment.command_environment();
    let setup = run_command(
        Path::new(env!("CARGO_BIN_EXE_tickr-cli")),
        &[
            "setup",
            "--from",
            bundle_path.to_str().context("bundle path UTF-8")?,
        ],
        &command_environment,
        cli_root,
    )?;
    assert_success(&setup, "Guest setup")?;
    let setup_surface = format!(
        "{}{}",
        String::from_utf8_lossy(&setup.stdout),
        String::from_utf8_lossy(&setup.stderr)
    );
    assert!(setup_surface.contains("Guest lease expires"));
    assert!(setup_surface.contains("Guest drain deadline"));
    assert!(!setup_surface.contains(&credential));

    let installation = InstallationStore::from_environment()?.resolve(None)?;
    assert_eq!(installation.installation().tenant_slug(), tenant_slug);
    assert_eq!(installation.installation().tenant_id(), tenant_id);
    assert_eq!(
        fs::read_to_string(environment.config_home.join("tickr/default-installation"))?,
        format!("{tenant_slug}\n")
    );

    let migration = run_command(
        Path::new(env!("CARGO_BIN_EXE_tickr-cli")),
        &[
            "--installation",
            &tenant_slug,
            "migrate",
            "--formation",
            "tickr-lite",
        ],
        &command_environment,
        cli_root,
    )?;
    assert_success(&migration, "Tickr Lite migration")?;

    let mut lite = ManagedProcess::start(
        "Tickr Lite",
        Path::new(env!("CARGO_BIN_EXE_tickr-lite")),
        &["--installation", &tenant_slug],
        &command_environment,
        cli_root,
    )?;
    wait_for_lite_readiness(
        &mut lite,
        &client,
        &environment.api_origin(),
        "ok",
        Duration::from_secs(90),
    )
    .await?;

    let mut source = fs::read_to_string(cli_root.join("examples/hello-world.ncl"))?;
    source = source.replace("hello from Tickr", WORKFLOW_PAYLOAD_SENTINEL);
    let registration = response_json(
        client
            .post(format!(
                "{}/api/workflows/register",
                environment.api_origin()
            ))
            .json(&json!({"namespace": "guest-release", "nickel_source": source}))
            .send()
            .await?,
        "Workflow registration",
    )
    .await?;
    let workflow_id = registration["workflow_id"]
        .as_str()
        .context("registration omitted workflow_id")?
        .to_owned();
    wait_for_workflow_ready(&mut lite, &client, &environment.api_origin(), &workflow_id).await?;

    let disconnected_at = Instant::now();
    let mut surfaces = vec![setup_surface];
    frontend.command("drop-frontend", "frontend-dropped", Duration::from_secs(30))?;
    wait_for_lite_readiness(
        &mut lite,
        &client,
        &environment.api_origin(),
        "not_ready",
        Duration::from_secs(10),
    )
    .await?;
    assert!(
        disconnected_at.elapsed() <= Duration::from_secs(10),
        "relay fault exceeded the configured half-open detection allowance"
    );
    frontend.command(
        "restart-frontend",
        "frontend-restarted",
        Duration::from_secs(30),
    )?;
    wait_for_http(
        &mut frontend,
        &client,
        &format!("{http_origin}/api/internal/health"),
    )
    .await?;
    wait_for_lite_readiness(
        &mut lite,
        &client,
        &environment.api_origin(),
        "ok",
        Duration::from_secs(90),
    )
    .await?;

    installation.apply_to_environment(None)?;
    std::env::set_var("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1");
    std::env::set_var("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1");
    std::env::set_var("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2");
    let relay_config = ControlPlaneRelayConfig::from_env()?;
    let second_lite = tokio::time::timeout(
        Duration::from_secs(5),
        tickr_conductor::relay::probe_relay_admission(relay_config),
    )
    .await
    .context("second Lite relay probe timed out")?;
    assert!(
        second_lite.is_err(),
        "second lite-local relay was admitted; control logs={:?}; Lite logs={:?}",
        frontend.logs(),
        lite.logs()
    );

    let deactivated = response_json(
        client
            .post(format!(
                "{}/api/workflows/{workflow_id}/deactivate",
                environment.api_origin()
            ))
            .send()
            .await?,
        "Workflow deactivation",
    )
    .await?;
    assert_eq!(deactivated["status"], "Inactive");
    assert_eq!(deactivated["application"]["kind"], "Applied");
    let activated = response_json(
        client
            .post(format!(
                "{}/api/workflows/{workflow_id}/activate",
                environment.api_origin()
            ))
            .send()
            .await?,
        "Workflow activation",
    )
    .await?;
    assert_eq!(activated["status"], "Active");
    assert_eq!(activated["application"]["kind"], "Applied");
    assert!(activated["workflow_version"].as_i64() > deactivated["workflow_version"].as_i64());

    let trigger = response_json(
        client
            .post(format!(
                "{}/api/workflows/{workflow_id}/trigger",
                environment.api_origin()
            ))
            .json(&json!({}))
            .send()
            .await?,
        "Workflow Trigger",
    )
    .await?;
    assert!(trigger["signal_id"].is_string());
    let completed =
        wait_for_completed_run(&mut lite, &client, &environment.api_origin(), &workflow_id).await?;
    assert_eq!(completed["state"], "Completed");
    assert_eq!(completed["workflow_id"], workflow_id);

    surfaces.extend(lite.stop()?);
    frontend.command("shutdown", "shutdown", Duration::from_secs(10))?;
    surfaces.extend(frontend.wait_for_exit(Duration::from_secs(60))?);
    add_output_surfaces(&migration, &mut surfaces);
    assert_observability_safe(&surfaces, &credential, &bootstrap_bytes);
    Ok(())
}
