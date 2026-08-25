use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use reqwest::{Client, StatusCode};
use serde_json::Value;
use tickr::installation_store::{InstallationStore, ResolvedInstallation};
use tickr_conductor::config::ControlPlaneRelayConfig;
use tickr_proto::installation::installation_bootstrap::Variant;
use tickr_proto::installation::{
    AuthenticationMode, FormationProfile, InstallationBootstrap, TenantTier,
};

const DISABLED_WARNING: &str = "WARNING: installation authentication is disabled; authentication-disabled requests do not prove caller ownership.";

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct Harness {
    child: Child,
    stdin: ChildStdin,
    messages: mpsc::Receiver<Value>,
    logs: Arc<Mutex<Vec<String>>>,
}

impl Harness {
    fn start(binary: &Path) -> Result<(Self, Value)> {
        let mut child = Command::new(binary)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("starting {}", binary.display()))?;
        let stdin = child.stdin.take().context("capturing harness stdin")?;
        let stdout = child.stdout.take().context("capturing harness stdout")?;
        let stderr = child.stderr.take().context("capturing harness stderr")?;
        let logs = Arc::new(Mutex::new(Vec::new()));
        let (messages_tx, messages) = mpsc::channel();

        let stdout_logs = Arc::clone(&logs);
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(payload) = line.strip_prefix("SMOKE:") {
                    if let Ok(value) = serde_json::from_str(payload) {
                        let _ = messages_tx.send(value);
                    }
                } else {
                    lock(&stdout_logs).push(line);
                }
            }
        });
        let stderr_logs = Arc::clone(&logs);
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                lock(&stderr_logs).push(line);
            }
        });

        let harness = Self {
            child,
            stdin,
            messages,
            logs,
        };
        let ready = harness.receive("ready", Duration::from_secs(90))?;
        Ok((harness, ready))
    }

    fn receive(&self, event: &str, timeout: Duration) -> Result<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let message = self.messages.recv_timeout(remaining).with_context(|| {
                format!("waiting for smoke event {event}; logs={:?}", self.logs())
            })?;
            if message["event"] == event {
                return Ok(message);
            }
            if Instant::now() >= deadline {
                bail!("smoke event {event} timed out; logs={:?}", self.logs());
            }
        }
    }

    fn command(&mut self, command: &str, event: &str, timeout: Duration) -> Result<Value> {
        writeln!(self.stdin, "{command}")?;
        self.stdin.flush()?;
        self.receive(event, timeout)
    }

    fn logs(&self) -> Vec<String> {
        lock(&self.logs).clone()
    }

    fn wait_for_log(&self, expected: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.logs().iter().any(|line| line.contains(expected)) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("smoke log `{expected}` timed out; logs={:?}", self.logs());
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn shutdown(mut self) -> Result<Vec<String>> {
        writeln!(self.stdin, "shutdown")?;
        self.stdin.flush()?;
        let status = self.child.wait()?;
        if !status.success() {
            bail!(
                "control smoke harness exited with {status}; logs={:?}",
                self.logs()
            );
        }
        Ok(self.logs())
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct SmokeEnvironment {
    _root: tempfile::TempDir,
    home: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
}

impl SmokeEnvironment {
    fn new() -> Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("disabled-lite-smoke")
            .tempdir_in("/tmp")?;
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
        })
    }

    fn command_environment(&self) -> Vec<(&'static str, std::ffi::OsString)> {
        vec![
            ("HOME", self.home.as_os_str().to_owned()),
            ("XDG_CONFIG_HOME", self.config_home.as_os_str().to_owned()),
            ("XDG_DATA_HOME", self.data_home.as_os_str().to_owned()),
            ("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true".into()),
            ("NO_COLOR", "1".into()),
        ]
    }

    fn install_process_environment(&self) {
        for (name, value) in self.command_environment() {
            std::env::set_var(name, value);
        }
    }
}

struct RunningLite {
    child: Child,
    logs: Arc<Mutex<Vec<String>>>,
}

impl RunningLite {
    fn start(environment: &SmokeEnvironment, tenant_slug: &str) -> Result<Self> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_tickr-lite"))
            .args(["--installation", tenant_slug])
            .envs(environment.command_environment())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("starting Tickr Lite")?;
        let stdout = child.stdout.take().context("capturing Tickr Lite stdout")?;
        let stderr = child.stderr.take().context("capturing Tickr Lite stderr")?;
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
        Ok(Self { child, logs })
    }

    fn logs(&self) -> Vec<String> {
        lock(&self.logs).clone()
    }

    fn stop(mut self) -> Result<Vec<String>> {
        unsafe {
            libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = self.child.try_wait()? {
                break status;
            }
            if Instant::now() >= deadline {
                self.child.kill()?;
                let status = self.child.wait()?;
                bail!(
                    "Tickr Lite exceeded shutdown deadline ({status}); logs={:?}",
                    self.logs()
                );
            }
            thread::sleep(Duration::from_millis(50));
        };
        if !status.success() {
            bail!("Tickr Lite exited with {status}; logs={:?}", self.logs());
        }
        Ok(self.logs())
    }
}

impl Drop for RunningLite {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn endpoint(ready: &Value, field: &str) -> Result<String> {
    ready[field]
        .as_str()
        .map(str::to_owned)
        .with_context(|| format!("harness ready response omitted {field}"))
}

fn run_cli(environment: &SmokeEnvironment, arguments: &[&str]) -> Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
        .args(arguments)
        .envs(environment.command_environment())
        .output()
        .context("running tickr-cli")
}

fn resolved_installation() -> Result<ResolvedInstallation> {
    InstallationStore::from_environment()?.resolve(None)
}

async fn relay_probe(resolved: &ResolvedInstallation, relay_override: Option<&str>) -> Result<()> {
    resolved.apply_to_environment(None)?;
    if let Some(endpoint) = relay_override {
        std::env::set_var("TICKR_CTRL_RELAY_URL", endpoint);
    }
    std::env::set_var("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1");
    std::env::set_var("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1");
    std::env::set_var("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2");
    let config = ControlPlaneRelayConfig::from_env()?;
    tokio::time::timeout(
        Duration::from_secs(5),
        tickr_conductor::relay::probe_relay_admission(config),
    )
    .await
    .context("relay admission probe timed out")??;
    Ok(())
}

async fn wait_for_relay_release(resolved: &ResolvedInstallation) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match relay_probe(resolved, None).await {
            Ok(()) => return Ok(()),
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn wait_for_lite_readiness(lite: &mut RunningLite) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if let Some(status) = lite.child.try_wait()? {
            bail!(
                "Tickr Lite exited before readiness: {status}; logs={:?}",
                lite.logs()
            );
        }
        if lite.logs().iter().any(|line| line == "Tickr Lite ready") {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("Tickr Lite did not become ready; logs={:?}", lite.logs());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn assert_disabled_bootstrap(bootstrap: &InstallationBootstrap) {
    assert_eq!(bootstrap.tenant_tier, TenantTier::Development as i32);
    assert_eq!(
        bootstrap.formation_profile,
        FormationProfile::LiteLocal as i32
    );
    assert_eq!(bootstrap.authentication, AuthenticationMode::None as i32);
    assert!(bootstrap.bootstrap_expires_at.is_none());
    assert!(matches!(bootstrap.variant, Some(Variant::Disabled(_))));
}

fn assert_snapshot(snapshot: &Value, tenants: u64) {
    assert_eq!(snapshot["tenant_count"], tenants);
    assert_eq!(snapshot["credential_count"], 0);
    assert_eq!(
        snapshot["tenants"].as_array().map(Vec::len),
        Some(tenants as usize)
    );
}

fn assert_identity_absent(surface: &str, tenant_slug: &str, tenant_id: &str) {
    assert!(
        !surface.contains(tenant_slug),
        "operator surface exposed Tenant slug: {surface}"
    );
    assert!(
        !surface.contains(tenant_id),
        "operator surface exposed TenantId: {surface}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "cross-repository smoke; run through `just disabled-lite-smoke <tickr-ctrl-root>`"]
async fn disabled_lite_smoke() -> Result<()> {
    let harness_binary = std::env::var_os("TICKR_DISABLED_LITE_SMOKE_HARNESS")
        .map(PathBuf::from)
        .context("TICKR_DISABLED_LITE_SMOKE_HARNESS is required")?;
    let environment = SmokeEnvironment::new()?;
    environment.install_process_environment();
    let (mut harness, ready) = Harness::start(&harness_binary)?;
    harness.wait_for_log(
        "installation_authentication=disabled",
        Duration::from_secs(5),
    )?;
    harness.wait_for_log(DISABLED_WARNING, Duration::from_secs(5))?;
    let frontend_startup_logs = harness.logs().join("\n");
    assert!(frontend_startup_logs.contains("installation_authentication=disabled"));
    assert!(frontend_startup_logs.contains(DISABLED_WARNING));

    let http_origin = endpoint(&ready, "http_origin")?;
    let relay_origin = endpoint(&ready, "relay_origin")?;
    let private_origin = endpoint(&ready, "private_origin")?;
    let required_http_origin = endpoint(&ready, "required_http_origin")?;
    let required_relay_origin = endpoint(&ready, "required_relay_origin")?;
    let client = Client::new();

    let bootstrap_response = client
        .post(format!("{http_origin}/api/installations/bootstrap"))
        .body(Vec::new())
        .send()
        .await?;
    assert_eq!(bootstrap_response.status(), StatusCode::CREATED);
    let bootstrap_bytes = bootstrap_response.bytes().await?;
    let bootstrap: InstallationBootstrap = serde_json::from_slice(&bootstrap_bytes)?;
    assert_disabled_bootstrap(&bootstrap);
    assert!(!String::from_utf8_lossy(&bootstrap_bytes).contains("credential"));

    let bundle_path = environment._root.path().join("disabled-bootstrap.json");
    fs::write(&bundle_path, &bootstrap_bytes)?;
    let setup = run_cli(
        &environment,
        &[
            "setup",
            "--from",
            bundle_path.to_str().context("bundle path UTF-8")?,
        ],
    )?;
    assert!(
        setup.status.success(),
        "disabled setup failed: {}",
        String::from_utf8_lossy(&setup.stderr)
    );

    let resolved = resolved_installation()?;
    assert_eq!(resolved.installation().tenant_slug(), bootstrap.tenant_slug);
    assert_eq!(resolved.installation().tenant_id(), bootstrap.tenant_id);
    let persisted: Value = serde_json::from_slice(&fs::read(resolved.config_path())?)?;
    assert_eq!(persisted["tenant_slug"], bootstrap.tenant_slug);
    assert_eq!(persisted["tenant_id"], bootstrap.tenant_id);
    assert_eq!(persisted["tenant_tier"], "development");
    assert_eq!(persisted["formation_profile"], "lite-local");
    assert_eq!(persisted["authentication"], "none");
    assert!(persisted["credential"].is_null());
    assert_eq!(
        fs::read_to_string(environment.config_home.join("tickr/default-installation"))?,
        format!("{}\n", bootstrap.tenant_slug)
    );

    let first_snapshot = harness.command("snapshot", "snapshot", Duration::from_secs(10))?;
    assert_snapshot(&first_snapshot, 1);

    let control_health_response = client
        .get(format!("{http_origin}/api/internal/health"))
        .send()
        .await?;
    assert!(control_health_response.status().is_success());
    let control_health = control_health_response.text().await?;
    let control_health_json: Value = serde_json::from_str(&control_health)?;
    assert_eq!(
        control_health_json["installation_authentication"],
        "disabled"
    );
    assert_eq!(
        control_health_json["installation_authentication_warning"],
        DISABLED_WARNING
    );
    assert_identity_absent(
        &frontend_startup_logs,
        &bootstrap.tenant_slug,
        &bootstrap.tenant_id,
    );
    assert_identity_absent(
        &control_health,
        &bootstrap.tenant_slug,
        &bootstrap.tenant_id,
    );

    let valid_http = client
        .get(format!(
            "{http_origin}/api/internal/dispatched-gates?tenant={}",
            bootstrap.tenant_id
        ))
        .header("x-tickr-tenant-slug", &bootstrap.tenant_slug)
        .header("x-tickr-tenant-id", &bootstrap.tenant_id)
        .send()
        .await?;
    assert!(
        valid_http.status().is_success(),
        "disabled protected HTTP failed with {}",
        valid_http.status()
    );

    let missing_http = client
        .get(format!(
            "{http_origin}/api/internal/dispatched-gates?tenant={}",
            bootstrap.tenant_id
        ))
        .send()
        .await?;
    assert_eq!(missing_http.status(), StatusCode::FORBIDDEN);

    let second_response = client
        .post(format!("{http_origin}/api/installations/bootstrap"))
        .body(Vec::new())
        .send()
        .await?;
    assert_eq!(second_response.status(), StatusCode::CREATED);
    let second: InstallationBootstrap = serde_json::from_slice(&second_response.bytes().await?)?;
    assert_disabled_bootstrap(&second);
    assert_ne!(bootstrap.tenant_id, second.tenant_id);

    let inconsistent_http = client
        .get(format!("{http_origin}/api/internal/events"))
        .header("x-tickr-tenant-slug", &bootstrap.tenant_slug)
        .header("x-tickr-tenant-id", &second.tenant_id)
        .send()
        .await?;
    assert_eq!(inconsistent_http.status(), StatusCode::FORBIDDEN);

    let cross_tenant_http = client
        .get(format!(
            "{http_origin}/api/internal/dispatched-gates?tenant={}",
            second.tenant_id
        ))
        .header("x-tickr-tenant-slug", &bootstrap.tenant_slug)
        .header("x-tickr-tenant-id", &bootstrap.tenant_id)
        .send()
        .await?;
    assert_eq!(cross_tenant_http.status(), StatusCode::FORBIDDEN);

    let relay_failures = harness.command(
        "relay-identity-failures",
        "relay-identity-failures",
        Duration::from_secs(15),
    )?;
    for field in ["missing", "inconsistent", "cross_tenant"] {
        assert_ne!(relay_failures[field], "Ok");
        assert!(relay_failures[field].is_string());
    }
    let second_snapshot = harness.command("snapshot", "snapshot", Duration::from_secs(10))?;
    assert_snapshot(&second_snapshot, 2);

    let public_private = client
        .get(format!("{http_origin}/private/tenants"))
        .send()
        .await?;
    assert_eq!(public_private.status(), StatusCode::NOT_FOUND);
    let private_list = client
        .get(format!("{private_origin}/private/tenants"))
        .send()
        .await?;
    assert!(private_list.status().is_success());

    let required_health_response = client
        .get(format!("{required_http_origin}/api/internal/health"))
        .send()
        .await?;
    assert!(required_health_response.status().is_success());
    let required_health: Value = required_health_response.json().await?;
    assert_eq!(required_health["installation_authentication"], "required");
    assert!(required_health
        .get("installation_authentication_warning")
        .is_none());

    let required_bootstrap = client
        .post(format!(
            "{required_http_origin}/api/installations/bootstrap"
        ))
        .header("content-type", "application/json")
        .body(bootstrap_bytes.clone())
        .send()
        .await?;
    assert_eq!(required_bootstrap.status(), StatusCode::NOT_FOUND);
    let request_downgrade = client
        .get(format!("{required_http_origin}/api/internal/events"))
        .header("x-tickr-tenant-slug", &bootstrap.tenant_slug)
        .header("x-tickr-tenant-id", &bootstrap.tenant_id)
        .header("x-tickr-installation-authentication", "disabled")
        .send()
        .await?;
    assert_eq!(request_downgrade.status(), StatusCode::UNAUTHORIZED);
    assert!(relay_probe(&resolved, Some(&required_relay_origin))
        .await
        .is_err());

    let migration = run_cli(
        &environment,
        &[
            "--installation",
            &bootstrap.tenant_slug,
            "migrate",
            "--formation",
            "tickr-lite",
        ],
    )?;
    assert!(
        migration.status.success(),
        "Tickr Lite migration failed: {}",
        String::from_utf8_lossy(&migration.stderr)
    );

    resolved.apply_to_environment(None)?;
    assert_eq!(std::env::var("TICKR_CTRL_RELAY_URL")?, relay_origin);
    relay_probe(&resolved, None)
        .await
        .with_context(|| format!("disabled relay failed; harness logs={:?}", harness.logs()))?;
    let mut lite = RunningLite::start(&environment, &bootstrap.tenant_slug)?;
    wait_for_lite_readiness(&mut lite).await?;
    let simultaneous = relay_probe(&resolved, None).await;
    assert!(
        simultaneous.is_err(),
        "second lite-local relay was admitted"
    );

    let lite_logs = lite.stop()?;
    let startup_lines = lite_logs
        .iter()
        .filter(|line| {
            line.starts_with("installation_authentication=") || line.as_str() == DISABLED_WARNING
        })
        .cloned()
        .collect::<Vec<_>>();
    assert!(startup_lines
        .iter()
        .any(|line| line == "installation_authentication=disabled"));
    assert!(startup_lines.iter().any(|line| line == DISABLED_WARNING));
    for line in &startup_lines {
        assert_identity_absent(line, &bootstrap.tenant_slug, &bootstrap.tenant_id);
    }
    wait_for_relay_release(&resolved).await?;

    let harness_logs = harness.shutdown()?;
    let harness_surface = harness_logs.join("\n");
    assert!(harness_surface.contains("installation_authentication=disabled"));
    assert!(harness_surface.contains(DISABLED_WARNING));
    assert_identity_absent(
        &harness_surface,
        &bootstrap.tenant_slug,
        &bootstrap.tenant_id,
    );
    Ok(())
}
