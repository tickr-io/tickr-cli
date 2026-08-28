use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use reqwest::header::{COOKIE, LOCATION, SET_COOKIE};
use reqwest::{Client, Response, Url};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tickr::installation_store::{InstallationStore, ResolvedInstallation};
use tickr_conductor::config::ControlPlaneRelayConfig;

const TERMS_LABEL: &str = "authenticated-smoke-v1";
const PROVIDER_CODE: &str = "authenticated-smoke-code";
const PROVIDER_TOKEN: &str = "provider-token-authenticated-smoke";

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
    fn start(binary: &Path, secret_oracle: &Path) -> Result<(Self, String)> {
        let mut child = Command::new(binary)
            .env("TICKR_SMOKE_SECRET_ORACLE", secret_oracle)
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
        let portal_origin = ready["portal_origin"]
            .as_str()
            .context("harness ready response omitted portal_origin")?
            .to_owned();
        Ok((harness, portal_origin))
    }

    fn receive(&self, event: &str, timeout: Duration) -> Result<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let value = self
                .messages
                .recv_timeout(remaining)
                .with_context(|| format!("waiting for harness {event} response"))?;
            if value["event"] == event {
                return Ok(value);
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

    fn shutdown(mut self) -> Result<Vec<String>> {
        writeln!(self.stdin, "shutdown")?;
        self.stdin.flush()?;
        let status = self.child.wait()?;
        if !status.success() {
            bail!("control smoke harness exited with {status}");
        }
        Ok(self.logs())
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
            .env("TICKR_API_BIND_ADDR", "127.0.0.1:0")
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

    fn logs(&self) -> Vec<String> {
        lock(&self.logs).clone()
    }
}

struct SmokeEnvironment {
    _root: tempfile::TempDir,
    home: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
    opener_dir: PathBuf,
    browser_url: PathBuf,
    secret_oracle: PathBuf,
}

impl SmokeEnvironment {
    fn new() -> Result<Self> {
        let root = tempfile::Builder::new().prefix("tls").tempdir_in("/tmp")?;
        let home = root.path().join("home");
        let config_home = root.path().join("config");
        let data_home = root.path().join("data");
        let opener_dir = root.path().join("bin");
        let browser_url = root.path().join("browser-url");
        let secret_oracle = root.path().join("secret-oracle");
        for path in [&home, &config_home, &data_home, &opener_dir] {
            fs::create_dir_all(path)?;
        }
        let opener = "#!/bin/sh\nprintf '%s' \"$1\" > \"$TICKR_SMOKE_BROWSER_URL\"\n";
        for executable in ["open", "xdg-open"] {
            let path = opener_dir.join(executable);
            fs::write(&path, opener)?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self {
            _root: root,
            home,
            config_home,
            data_home,
            opener_dir,
            browser_url,
            secret_oracle,
        })
    }

    fn command_environment(&self) -> Vec<(&'static str, std::ffi::OsString)> {
        let mut path = self.opener_dir.as_os_str().to_owned();
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap_or_default());
        vec![
            ("HOME", self.home.as_os_str().to_owned()),
            ("XDG_CONFIG_HOME", self.config_home.as_os_str().to_owned()),
            ("XDG_DATA_HOME", self.data_home.as_os_str().to_owned()),
            ("PATH", path),
            (
                "TICKR_SMOKE_BROWSER_URL",
                self.browser_url.as_os_str().to_owned(),
            ),
            ("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true".into()),
            ("NO_COLOR", "1".into()),
        ]
    }

    fn install_process_environment(&self) {
        for (key, value) in self.command_environment() {
            std::env::set_var(key, value);
        }
    }
}

#[derive(Default)]
struct BrowserCapture {
    surfaces: Vec<String>,
    secrets: Vec<String>,
}

async fn response_surface(response: Response, capture: &mut BrowserCapture) -> Result<String> {
    let status = response.status();
    let body = response.text().await?;
    capture
        .surfaces
        .push(format!("status={status};body={body}"));
    Ok(body)
}

fn absolute_url(origin: &str, location: &str) -> Result<Url> {
    let reference = if location.starts_with("http://") || location.starts_with("https://") {
        Url::parse(location)?
    } else {
        Url::parse(origin)?.join(location)?
    };
    let mut actual = Url::parse(origin)?;
    actual.set_path(reference.path());
    actual.set_query(reference.query());
    actual.set_fragment(None);
    Ok(actual)
}

async fn drive_browser(start_url: &str, portal_origin: &str) -> Result<BrowserCapture> {
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut capture = BrowserCapture::default();
    let binding = Url::parse(start_url)?
        .path_segments()
        .and_then(Iterator::last)
        .context("browser start URL omitted binding")?
        .to_owned();
    capture.secrets.push(binding);

    let start = client
        .get(absolute_url(portal_origin, start_url)?)
        .send()
        .await?;
    if !start.status().is_redirection() {
        bail!("browser start returned {}", start.status());
    }
    let cookie = start
        .headers()
        .get(SET_COOKIE)
        .context("browser start omitted binding cookie")?
        .to_str()?
        .split(';')
        .next()
        .context("browser binding cookie malformed")?
        .to_owned();
    if let Some((_, value)) = cookie.split_once('=') {
        capture.secrets.push(value.to_owned());
    }
    let handoff_path = start
        .headers()
        .get(LOCATION)
        .context("browser start omitted redirect")?
        .to_str()?
        .to_owned();

    let handoff = client
        .get(absolute_url(portal_origin, &handoff_path)?)
        .header(COOKIE, &cookie)
        .send()
        .await?;
    if !handoff.status().is_redirection() {
        bail!("provider handoff returned {}", handoff.status());
    }
    let provider_url = Url::parse(
        handoff
            .headers()
            .get(LOCATION)
            .context("provider handoff omitted redirect")?
            .to_str()?,
    )?;
    let provider_parameters = provider_url.query_pairs().collect::<Vec<_>>();
    let provider_state = provider_parameters
        .iter()
        .find(|(key, _)| key == "state")
        .map(|(_, value)| value.to_string())
        .context("provider handoff omitted state")?;
    let redirect_uri = provider_parameters
        .iter()
        .find(|(key, _)| key == "redirect_uri")
        .map(|(_, value)| value.to_string())
        .context("provider handoff omitted redirect_uri")?;
    capture.secrets.push(provider_state.clone());
    let mut callback_url = Url::parse(&redirect_uri)?;
    callback_url
        .query_pairs_mut()
        .append_pair("code", PROVIDER_CODE)
        .append_pair("state", &provider_state);
    let callback = client
        .get(absolute_url(portal_origin, callback_url.as_str())?)
        .header(COOKIE, &cookie)
        .send()
        .await?;
    if !callback.status().is_redirection() {
        bail!("provider callback returned {}", callback.status());
    }
    let mut next = callback
        .headers()
        .get(LOCATION)
        .context("provider callback omitted redirect")?
        .to_str()?
        .to_owned();

    if next.ends_with("/terms") {
        let terms = client
            .get(absolute_url(&portal_origin, &next)?)
            .header(COOKIE, &cookie)
            .send()
            .await?;
        response_surface(terms, &mut capture).await?;
        let accepted = client
            .post(absolute_url(&portal_origin, &next)?)
            .header(COOKIE, &cookie)
            .form(&[("terms_version", TERMS_LABEL)])
            .send()
            .await?;
        if !accepted.status().is_redirection() {
            bail!("Terms acceptance returned {}", accepted.status());
        }
        next = accepted
            .headers()
            .get(LOCATION)
            .context("Terms acceptance omitted redirect")?
            .to_str()?
            .to_owned();
    } else if next.ends_with("/reactivate") {
        let reactivation = client
            .get(absolute_url(&portal_origin, &next)?)
            .header(COOKIE, &cookie)
            .send()
            .await?;
        response_surface(reactivation, &mut capture).await?;
        let reactivated = client
            .post(absolute_url(&portal_origin, &next)?)
            .header(COOKIE, &cookie)
            .form(&[("terms_version", TERMS_LABEL), ("reactivate", "yes")])
            .send()
            .await?;
        if !reactivated.status().is_redirection() {
            bail!("reactivation returned {}", reactivated.status());
        }
        next = reactivated
            .headers()
            .get(LOCATION)
            .context("reactivation omitted redirect")?
            .to_str()?
            .to_owned();
    }

    let result = client
        .get(absolute_url(&portal_origin, &next)?)
        .header(COOKIE, &cookie)
        .send()
        .await?;
    if !result.status().is_redirection() {
        bail!("browser result returned {}", result.status());
    }
    let loopback_url = Url::parse(
        result
            .headers()
            .get(LOCATION)
            .context("browser result omitted loopback redirect")?
            .to_str()?,
    )?;
    for (key, value) in loopback_url.query_pairs() {
        if key == "code" || key == "state" {
            capture.secrets.push(value.to_string());
        }
    }
    let loopback = client.get(loopback_url).send().await?;
    response_surface(loopback, &mut capture).await?;
    Ok(capture)
}

async fn wait_for_browser_url(path: &Path, child: &mut Child) -> Result<String> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(value) = fs::read_to_string(path) {
            if Url::parse(&value).is_ok() {
                return Ok(value);
            }
        }
        if let Some(status) = child.try_wait()? {
            let mut stdout = String::new();
            let mut stderr = String::new();
            if let Some(mut stream) = child.stdout.take() {
                stream.read_to_string(&mut stdout)?;
            }
            if let Some(mut stream) = child.stderr.take() {
                stream.read_to_string(&mut stderr)?;
            }
            bail!(
                "CLI exited before browser launch with {status}: stdout={stdout}; stderr={stderr}"
            );
        }
        if Instant::now() >= deadline {
            bail!("CLI did not launch browser interaction")
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn run_auth_command(
    environment: &SmokeEnvironment,
    portal_origin: &str,
    arguments: &[&str],
) -> Result<(Output, BrowserCapture)> {
    let _ = fs::remove_file(&environment.browser_url);
    let mut child = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
        .args(arguments)
        .envs(environment.command_environment())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("starting tickr-cli authentication command")?;
    let browser_url = wait_for_browser_url(&environment.browser_url, &mut child).await?;
    let browser = drive_browser(&browser_url, portal_origin).await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if child.try_wait()?.is_some() {
            break;
        }
        if Instant::now() >= deadline {
            child.kill()?;
            let output = child.wait_with_output()?;
            bail!(
                "CLI authentication command exceeded completion deadline: stdout={}; stderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let output = child.wait_with_output()?;
    Ok((output, browser))
}

fn resolved_installation() -> Result<ResolvedInstallation> {
    InstallationStore::from_environment()?.resolve(None)
}

fn credential_from(resolved: &ResolvedInstallation) -> Result<String> {
    let value: Value = serde_json::from_slice(&fs::read(resolved.config_path())?)?;
    value["credential"]["credential"]
        .as_str()
        .map(str::to_owned)
        .context("stored Installation omitted credential")
}

fn http_endpoint_from(resolved: &ResolvedInstallation) -> Result<String> {
    let value: Value = serde_json::from_slice(&fs::read(resolved.config_path())?)?;
    value["control_plane_http_url"]
        .as_str()
        .map(str::to_owned)
        .context("stored Installation omitted Control-plane HTTP endpoint")
}

async fn protected_status(
    resolved: &ResolvedInstallation,
    credential: &str,
) -> Result<(u16, String)> {
    let response = Client::new()
        .get(format!(
            "{}/api/internal/events",
            http_endpoint_from(resolved)?.trim_end_matches('/')
        ))
        .header("x-tickr-tenant-slug", resolved.installation().tenant_slug())
        .header(
            "x-tickr-tenant-id",
            resolved.installation().tenant_id().to_string(),
        )
        .bearer_auth(credential)
        .send()
        .await?;
    let status = response.status().as_u16();
    let body = response.text().await?;
    Ok((status, body))
}

async fn relay_probe(resolved: &ResolvedInstallation, credential: &str) -> Result<()> {
    resolved.apply_to_environment(None)?;
    std::env::set_var("TICKR_CONTROL_PLANE_BEARER_TOKEN", credential);
    std::env::set_var("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1");
    std::env::set_var("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1");
    std::env::set_var("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2");
    let config = ControlPlaneRelayConfig::from_env()?;
    tokio::time::timeout(
        Duration::from_secs(5),
        tickr_conductor::relay::probe_relay_admission(config),
    )
    .await
    .context("relay admission probe timed out")?
}

async fn wait_for_lite_connection(
    lite: &mut RunningLite,
    resolved: &ResolvedInstallation,
    credential: &str,
) -> Result<String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = lite.child.try_wait()? {
            bail!(
                "Tickr Lite exited before relay admission: {status}; logs={:?}",
                lite.logs()
            );
        }
        match relay_probe(resolved, credential).await {
            Err(error)
                if format!("{error:#}").contains("Control-plane relay Tenant binding rejected") =>
            {
                return Ok(format!("{error:#}"));
            }
            _ if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(100)).await,
            result => bail!(
                "Tickr Lite did not establish relay connection: {result:?}; logs={:?}",
                lite.logs()
            ),
        }
    }
}

async fn wait_for_relay_release(
    resolved: &ResolvedInstallation,
    credential: &str,
) -> Result<String> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match relay_probe(resolved, credential).await {
            Ok(()) => return Ok("relay admission accepted".to_owned()),
            Err(error) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = error;
            }
            Err(error) => return Err(error),
        }
    }
}

fn assert_snapshot(
    snapshot: &Value,
    lifecycle: &str,
    credentials: i64,
    active_credentials: i64,
    expected_account: Option<&str>,
    expected_tenant: Option<&str>,
) {
    assert_eq!(snapshot["account_lifecycle"], lifecycle);
    assert_eq!(snapshot["identity_count"], 1);
    assert_eq!(snapshot["tenant_count"], 1);
    assert_eq!(snapshot["credential_count"], credentials);
    assert_eq!(snapshot["active_credential_count"], active_credentials);
    if let Some(account) = expected_account {
        assert_eq!(snapshot["account_id"], account);
    }
    if let Some(tenant) = expected_tenant {
        assert_eq!(snapshot["tenant_id"], tenant);
    }
}

fn collect_output(output: &Output, surfaces: &mut Vec<String>) {
    surfaces.push(String::from_utf8_lossy(&output.stdout).into_owned());
    surfaces.push(String::from_utf8_lossy(&output.stderr).into_owned());
}

fn add_secret_forms(secrets: &mut Vec<String>, secret: &str) {
    if secret.is_empty() {
        return;
    }
    secrets.push(secret.to_owned());
    let digest = Sha256::digest(secret.as_bytes());
    secrets.push(digest.iter().map(|byte| format!("{byte:02x}")).collect());
}

fn assert_secret_free(surfaces: &[String], secrets: &[String]) {
    for secret in secrets {
        if secret.len() < 8 {
            continue;
        }
        for surface in surfaces {
            assert!(
                !surface.contains(secret),
                "captured surface exposed secret `{secret}`: {surface}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "cross-repository smoke; run through `just authenticated-lifecycle-smoke <tickr-ctrl-root>`"]
async fn authenticated_lifecycle_smoke() -> Result<()> {
    let harness_binary = std::env::var_os("TICKR_AUTHENTICATED_LIFECYCLE_HARNESS")
        .map(PathBuf::from)
        .context("TICKR_AUTHENTICATED_LIFECYCLE_HARNESS is required")?;
    let environment = SmokeEnvironment::new()?;
    environment.install_process_environment();
    let (mut harness, portal_origin) = Harness::start(&harness_binary, &environment.secret_oracle)?;
    let mut surfaces = Vec::new();
    let mut secrets = vec![PROVIDER_CODE.to_owned(), PROVIDER_TOKEN.to_owned()];

    let (login, browser) = run_auth_command(
        &environment,
        &portal_origin,
        &[
            "auth",
            "login",
            "--provider",
            "google",
            "--frontend",
            &portal_origin,
        ],
    )
    .await?;
    assert!(
        login.status.success(),
        "login failed: {}",
        String::from_utf8_lossy(&login.stderr)
    );
    collect_output(&login, &mut surfaces);
    surfaces.extend(browser.surfaces);
    secrets.extend(browser.secrets);

    let enrolled = harness.command("snapshot", "snapshot", Duration::from_secs(10))?;
    assert_snapshot(&enrolled, "active", 1, 1, None, None);
    let account_id = enrolled["account_id"].as_str().unwrap().to_owned();
    let tenant_id = enrolled["tenant_id"].as_str().unwrap().to_owned();
    let tenant_slug = enrolled["tenant_slug"].as_str().unwrap().to_owned();
    let resolved = resolved_installation()?;
    assert_eq!(resolved.installation().tenant_slug(), tenant_slug);
    assert_eq!(resolved.installation().tenant_id().to_string(), tenant_id);
    let migration = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
        .args([
            "--installation",
            &tenant_slug,
            "migrate",
            "--formation",
            "tickr-lite",
        ])
        .envs(environment.command_environment())
        .output()?;
    assert!(
        migration.status.success(),
        "Tickr Lite migration failed: {}",
        String::from_utf8_lossy(&migration.stderr)
    );
    collect_output(&migration, &mut surfaces);
    let initial_config_path = resolved.config_path().to_owned();
    let tenant_data = resolved.data_dir().join("smoke-tenant-data");
    fs::write(&tenant_data, b"retained tenant data")?;
    let initial_credential = credential_from(&resolved)?;
    add_secret_forms(&mut secrets, &initial_credential);
    let verified = harness.command(
        &format!("verify {initial_credential}"),
        "verified",
        Duration::from_secs(10),
    )?;
    assert_eq!(verified["admitted"], true);
    let (initial_status, initial_body) = protected_status(&resolved, &initial_credential).await?;
    surfaces.push(format!(
        "protected status={initial_status};body={initial_body}"
    ));
    assert_ne!(initial_status, 401);
    assert_ne!(initial_status, 403);

    let mut lite = RunningLite::start(&environment, &tenant_slug)?;
    surfaces.push(wait_for_lite_connection(&mut lite, &resolved, &initial_credential).await?);
    surfaces.extend(lite.stop()?);
    surfaces.push(wait_for_relay_release(&resolved, &initial_credential).await?);

    let (rotation, browser) = run_auth_command(
        &environment,
        &portal_origin,
        &[
            "--installation",
            &tenant_slug,
            "auth",
            "rotate",
            "--provider",
            "google",
            "--frontend",
            &portal_origin,
        ],
    )
    .await?;
    assert!(
        rotation.status.success(),
        "rotation failed: {}",
        String::from_utf8_lossy(&rotation.stderr)
    );
    collect_output(&rotation, &mut surfaces);
    surfaces.extend(browser.surfaces);
    secrets.extend(browser.secrets);
    let rotated = resolved_installation()?;
    let replacement_credential = credential_from(&rotated)?;
    assert_ne!(replacement_credential, initial_credential);
    add_secret_forms(&mut secrets, &replacement_credential);
    assert_eq!(rotated.config_path(), initial_config_path);
    let rotated_snapshot = harness.command("snapshot", "snapshot", Duration::from_secs(10))?;
    assert_snapshot(
        &rotated_snapshot,
        "active",
        2,
        2,
        Some(&account_id),
        Some(&tenant_id),
    );
    for credential in [&initial_credential, &replacement_credential] {
        let (status, body) = protected_status(&rotated, credential).await?;
        surfaces.push(format!("protected status={status};body={body}"));
        assert_ne!(status, 401);
        assert_ne!(status, 403);
    }

    let mut lite = RunningLite::start(&environment, &tenant_slug)?;
    surfaces.push(wait_for_lite_connection(&mut lite, &rotated, &replacement_credential).await?);
    let deactivated = harness.command("deactivate", "snapshot", Duration::from_secs(30))?;
    assert_snapshot(
        &deactivated,
        "deactivated",
        2,
        0,
        Some(&account_id),
        Some(&tenant_id),
    );
    surfaces.extend(lite.stop()?);
    for credential in [&initial_credential, &replacement_credential] {
        let (status, body) = protected_status(&rotated, credential).await?;
        surfaces.push(format!("protected status={status};body={body}"));
        assert_eq!(status, 401);
        let error = format!("{:#}", relay_probe(&rotated, credential).await.unwrap_err());
        assert!(error.contains("Control-plane relay authentication rejected"));
        surfaces.push(error);
    }
    assert_eq!(fs::read(&tenant_data)?, b"retained tenant data");
    assert_eq!(rotated.config_path(), initial_config_path);

    let (reactivation, browser) = run_auth_command(
        &environment,
        &portal_origin,
        &[
            "auth",
            "login",
            "--provider",
            "google",
            "--frontend",
            &portal_origin,
        ],
    )
    .await?;
    assert!(
        reactivation.status.success(),
        "reactivation failed: {}",
        String::from_utf8_lossy(&reactivation.stderr)
    );
    collect_output(&reactivation, &mut surfaces);
    surfaces.extend(browser.surfaces);
    secrets.extend(browser.secrets);
    let reactivated = resolved_installation()?;
    let fresh_credential = credential_from(&reactivated)?;
    assert_ne!(fresh_credential, initial_credential);
    assert_ne!(fresh_credential, replacement_credential);
    add_secret_forms(&mut secrets, &fresh_credential);
    let active = harness.command("snapshot", "snapshot", Duration::from_secs(10))?;
    assert_snapshot(&active, "active", 3, 1, Some(&account_id), Some(&tenant_id));
    assert_eq!(reactivated.config_path(), initial_config_path);
    assert_eq!(fs::read(&tenant_data)?, b"retained tenant data");

    for credential in [&initial_credential, &replacement_credential] {
        let (status, body) = protected_status(&reactivated, credential).await?;
        surfaces.push(format!("protected status={status};body={body}"));
        assert_eq!(status, 401);
    }
    let (fresh_status, fresh_body) = protected_status(&reactivated, &fresh_credential).await?;
    surfaces.push(format!("protected status={fresh_status};body={fresh_body}"));
    assert_ne!(fresh_status, 401);
    assert_ne!(fresh_status, 403);

    let mut lite = RunningLite::start(&environment, &tenant_slug)?;
    surfaces.push(wait_for_lite_connection(&mut lite, &reactivated, &fresh_credential).await?);
    surfaces.extend(lite.stop()?);
    surfaces.push(wait_for_relay_release(&reactivated, &fresh_credential).await?);

    let health = Client::new()
        .get(format!(
            "{}/api/internal/health",
            http_endpoint_from(&reactivated)?.trim_end_matches('/')
        ))
        .send()
        .await?;
    surfaces.push(format!(
        "Health status={};body={}",
        health.status(),
        health.text().await?
    ));
    harness.command("write-secrets", "secrets-written", Duration::from_secs(10))?;
    for digest in fs::read_to_string(&environment.secret_oracle)?.lines() {
        add_secret_forms(&mut secrets, digest);
    }
    surfaces.extend(harness.shutdown()?);
    assert_secret_free(&surfaces, &secrets);
    Ok(())
}
