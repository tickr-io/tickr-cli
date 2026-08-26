use std::ffi::OsString;
use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tickr::auth_cmd::{
    login_with_browser, rotate_with_browser_and_probe, AuthProvider, BrowserLauncher,
    RelayAdmissionProbe,
};
use tickr::installation_store::{Installation, InstallationStore, ResolvedInstallation};
use tickr_proto::installation::installation_bootstrap::Variant;
use tickr_proto::installation::{
    AuthenticatedBootstrap, AuthenticationMode, ControlPlaneEndpoints, FormationProfile,
    GuestBootstrap, GuestLease, InstallationBootstrap, InstallationCredential, TenantTier,
    TickrLiteCompatibility, INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
};
use tickr_proto::TenantId;

const AUTHORIZATION_CODE: &str = "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC";
const RAW_CREDENTIAL: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PREDECESSOR_CREDENTIAL: &str = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";
const REPLACEMENT_CREDENTIAL: &str = "DDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDD";

#[derive(Clone, Deserialize)]
struct StartRequest {
    state: String,
    code_challenge: String,
    redirect_uri: String,
    target_tenant_id: Option<String>,
    predecessor_credential_id: Option<String>,
}

#[derive(Serialize)]
struct StartResponse {
    browser_interaction_url: String,
    expires_at: DateTime<Utc>,
}

#[derive(Deserialize)]
struct ExchangeRequest {
    purpose: String,
    code: String,
    state: String,
    verifier: String,
}

struct FakeFrontendState {
    origin: String,
    bootstrap: InstallationBootstrap,
    latest_start: Option<StartRequest>,
    exchange_count: usize,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

async fn start_login(
    State(state): State<Arc<Mutex<FakeFrontendState>>>,
    Json(request): Json<StartRequest>,
) -> Response {
    let redirect = reqwest::Url::parse(&request.redirect_uri);
    let valid_redirect = redirect.as_ref().is_ok_and(|redirect| {
        redirect.scheme() == "http"
            && redirect.host_str() == Some("127.0.0.1")
            && redirect.port().is_some_and(|port| port != 0)
            && redirect.path() == "/callback"
            && redirect.query().is_none()
            && redirect.fragment().is_none()
    });
    if request.state.len() != 43 || request.code_challenge.len() != 43 || !valid_redirect {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut state = lock(&state);
    state.latest_start = Some(request);
    Json(StartResponse {
        browser_interaction_url: format!("{}/auth/cli/start/google/browser-binding", state.origin),
        expires_at: Utc::now() + chrono::Duration::minutes(15),
    })
    .into_response()
}

async fn exchange_code(
    State(state): State<Arc<Mutex<FakeFrontendState>>>,
    Json(request): Json<ExchangeRequest>,
) -> Response {
    let mut state = lock(&state);
    let Some(start) = state.latest_start.as_ref() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let verifier_challenge = base64url_no_pad(&Sha256::digest(request.verifier.as_bytes()));
    let expected_purpose = if start.predecessor_credential_id.is_some() {
        "cli_credential_rotation"
    } else {
        "cli_installation_login"
    };
    if request.purpose != expected_purpose
        || request.code != AUTHORIZATION_CODE
        || request.state != start.state
        || verifier_challenge != start.code_challenge
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    state.exchange_count += 1;
    Json(state.bootstrap.clone()).into_response()
}

struct CallbackBrowser {
    state: Arc<Mutex<FakeFrontendState>>,
    wrong_state: bool,
    callbacks: Mutex<Vec<JoinHandle<Result<String>>>>,
}

impl CallbackBrowser {
    fn new(state: Arc<Mutex<FakeFrontendState>>, wrong_state: bool) -> Self {
        Self {
            state,
            wrong_state,
            callbacks: Mutex::new(Vec::new()),
        }
    }

    fn finish_callbacks(&self) -> Vec<Result<String>> {
        lock(&self.callbacks)
            .drain(..)
            .map(|callback| callback.join().expect("callback thread must not panic"))
            .collect()
    }
}

impl BrowserLauncher for CallbackBrowser {
    fn open(&self, browser_url: &str) -> Result<()> {
        let browser_url = reqwest::Url::parse(browser_url)?;
        if browser_url.path() != "/auth/cli/start/google/browser-binding" {
            anyhow::bail!("unexpected browser interaction URL");
        }
        let start = lock(&self.state)
            .latest_start
            .clone()
            .context("the browser opened before authentication start")?;
        let returned_state = if self.wrong_state {
            "ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ".to_owned()
        } else {
            start.state
        };
        let callback = std::thread::spawn(move || {
            send_callback(&start.redirect_uri, AUTHORIZATION_CODE, &returned_state)
        });
        lock(&self.callbacks).push(callback);
        Ok(())
    }
}

fn send_callback(redirect_uri: &str, code: &str, state: &str) -> Result<String> {
    let redirect = reqwest::Url::parse(redirect_uri)?;
    let host = redirect.host_str().context("callback host")?;
    let port = redirect.port().context("callback port")?;
    let mut stream = TcpStream::connect((host, port)).context("connecting to CLI loopback")?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "GET {}?code={code}&state={state} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n",
        redirect.path()
    )?;
    stream.shutdown(Shutdown::Write)?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

fn authenticated_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    authenticated_bootstrap_with_credential(
        tenant_slug,
        &format!("credential-{tenant_slug}"),
        RAW_CREDENTIAL,
    )
}

fn authenticated_bootstrap_with_credential(
    tenant_slug: &str,
    credential_id: &str,
    credential: &str,
) -> InstallationBootstrap {
    InstallationBootstrap {
        schema_version: INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
        tenant_slug: tenant_slug.to_owned(),
        tenant_id: TenantId::from_slug(tenant_slug).to_string(),
        tenant_tier: TenantTier::Solo as i32,
        control_plane: Some(ControlPlaneEndpoints {
            http: "https://control.example.test".to_owned(),
            relay: "https://relay.example.test".to_owned(),
        }),
        formation_profile: FormationProfile::LiteLocal as i32,
        compatibility: Some(TickrLiteCompatibility {
            version_requirement: ">=0.1.0,<0.2.0".to_owned(),
        }),
        authentication: AuthenticationMode::Required as i32,
        bootstrap_expires_at: Some("2999-01-01T00:00:00Z".to_owned()),
        variant: Some(Variant::Authenticated(AuthenticatedBootstrap {
            credential: Some(InstallationCredential {
                credential_id: credential_id.to_owned(),
                credential: credential.to_owned(),
                created_at: "2026-01-01T00:00:00Z".to_owned(),
                expires_at: "2999-01-01T00:00:00Z".to_owned(),
            }),
        })),
    }
}

fn guest_bootstrap(
    tenant_slug: &str,
    credential_id: &str,
    credential: &str,
) -> InstallationBootstrap {
    InstallationBootstrap {
        schema_version: INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
        tenant_slug: tenant_slug.to_owned(),
        tenant_id: TenantId::from_slug(tenant_slug).to_string(),
        tenant_tier: TenantTier::Guest as i32,
        control_plane: Some(ControlPlaneEndpoints {
            http: "https://control.example.test".to_owned(),
            relay: "https://relay.example.test".to_owned(),
        }),
        formation_profile: FormationProfile::LiteLocal as i32,
        compatibility: Some(TickrLiteCompatibility {
            version_requirement: ">=0.1.0,<0.2.0".to_owned(),
        }),
        authentication: AuthenticationMode::Required as i32,
        bootstrap_expires_at: Some("2999-01-01T00:00:00Z".to_owned()),
        variant: Some(Variant::Guest(GuestBootstrap {
            credential: Some(InstallationCredential {
                credential_id: credential_id.to_owned(),
                credential: credential.to_owned(),
                created_at: "2999-01-01T00:00:00Z".to_owned(),
                expires_at: "2999-01-01T03:00:00Z".to_owned(),
            }),
            lease: Some(GuestLease {
                lease_id: "guest-lease-01".to_owned(),
                created_at: "2999-01-01T00:00:00Z".to_owned(),
                expires_at: "2999-01-01T03:00:00Z".to_owned(),
                drain_deadline: "2999-01-01T03:05:00Z".to_owned(),
                expiry_operation_id: "guest-expiry-01".to_owned(),
            }),
        })),
    }
}

fn base64url_no_pad(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut encoded = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        encoded.push(ALPHABET[(first >> 2) as usize] as char);
        encoded.push(ALPHABET[(((first & 0x03) << 4) | (second >> 4)) as usize] as char);
        if chunk.len() > 1 {
            encoded.push(ALPHABET[(((second & 0x0f) << 2) | (third >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            encoded.push(ALPHABET[(third & 0x3f) as usize] as char);
        }
    }
    encoded
}

struct EnvironmentGuard {
    previous: Vec<(&'static str, Option<OsString>)>,
}

impl EnvironmentGuard {
    fn set(values: &[(&'static str, &Path)]) -> Self {
        let previous = values
            .iter()
            .map(|(name, value)| {
                let previous = std::env::var_os(name);
                std::env::set_var(name, value);
                (*name, previous)
            })
            .collect();
        Self { previous }
    }
}

impl Drop for EnvironmentGuard {
    fn drop(&mut self) {
        for (name, value) in self.previous.drain(..) {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}

fn tree_snapshot(root: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    fn visit(root: &Path, current: &Path, entries: &mut Vec<(PathBuf, Option<Vec<u8>>)>) {
        if !current.exists() {
            return;
        }
        let mut children = fs::read_dir(current)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>();
        children.sort();
        for child in children {
            let relative = child.strip_prefix(root).unwrap().to_owned();
            if child.is_dir() {
                entries.push((relative, None));
                visit(root, &child, entries);
            } else {
                entries.push((relative, Some(fs::read(&child).unwrap())));
            }
        }
    }

    let mut entries = Vec::new();
    visit(root, root, &mut entries);
    entries
}

#[derive(Default)]
struct RecordingRelayProbe {
    persisted_configurations: Mutex<Vec<Vec<u8>>>,
}

#[async_trait::async_trait]
impl RelayAdmissionProbe for RecordingRelayProbe {
    async fn revalidate(&self, installation: &ResolvedInstallation) -> Result<()> {
        lock(&self.persisted_configurations).push(fs::read(installation.config_path())?);
        Ok(())
    }
}

#[tokio::test]
async fn real_loopback_login_and_rotation_preserve_atomic_installation_state() {
    let roots = tempfile::tempdir().unwrap();
    let home = roots.path().join("home");
    let config_home = roots.path().join("config");
    let data_home = roots.path().join("data");
    fs::create_dir(&home).unwrap();
    let _environment = EnvironmentGuard::set(&[
        ("HOME", &home),
        ("XDG_CONFIG_HOME", &config_home),
        ("XDG_DATA_HOME", &data_home),
    ]);

    let guest_slug = "retained-guest";
    let store = InstallationStore::from_environment().unwrap();
    let guest = Installation::from_bootstrap(
        guest_bootstrap(
            guest_slug,
            "00000000-0000-4000-8000-000000000099",
            PREDECESSOR_CREDENTIAL,
        ),
        Utc::now(),
    )
    .unwrap();
    let guest_resolved = store.create(&guest).unwrap();
    let guest_runtime_state = guest_resolved.data_dir().join("tickr.db");
    fs::write(
        &guest_runtime_state,
        b"guest workflows, instances, logs, and events",
    )
    .unwrap();
    let guest_configuration_before = fs::read(guest_resolved.config_path()).unwrap();
    let guest_runtime_before = fs::read(&guest_runtime_state).unwrap();

    let frontend_state = Arc::new(Mutex::new(FakeFrontendState {
        origin: String::new(),
        bootstrap: authenticated_bootstrap("known-solo"),
        latest_start: None,
        exchange_count: 0,
    }));
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    lock(&frontend_state).origin = origin.clone();
    let application = Router::new()
        .route("/auth/cli/google/start", post(start_login))
        .route("/auth/cli/github/start", post(start_login))
        .route("/auth/cli/email/start", post(start_login))
        .route("/auth/cli/exchange", post(exchange_code))
        .with_state(Arc::clone(&frontend_state));
    let server = tokio::spawn(async move { axum::serve(listener, application).await.unwrap() });

    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), true);
    assert!(login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .is_err());
    assert!(browser.finish_callbacks()[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 400 Bad Request"));
    assert_eq!(
        fs::read_to_string(config_home.join("tickr/default-installation")).unwrap(),
        format!("{guest_slug}\n")
    );
    assert_eq!(
        fs::read(guest_resolved.config_path()).unwrap(),
        guest_configuration_before
    );
    assert_eq!(
        fs::read(&guest_runtime_state).unwrap(),
        guest_runtime_before
    );

    let invalid_solo_slug = "invalid-solo";
    let mut invalid_bootstrap = authenticated_bootstrap(invalid_solo_slug);
    invalid_bootstrap.tenant_id = TenantId::from_slug("different-solo").to_string();
    lock(&frontend_state).bootstrap = invalid_bootstrap;
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    assert!(login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .is_err());
    assert!(browser.finish_callbacks()[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
    assert_eq!(
        fs::read_to_string(config_home.join("tickr/default-installation")).unwrap(),
        format!("{guest_slug}\n")
    );
    assert!(!config_home
        .join(format!("tickr/installations/{invalid_solo_slug}"))
        .exists());
    assert!(!data_home
        .join(format!("tickr/installations/{invalid_solo_slug}"))
        .exists());
    assert_eq!(
        fs::read(guest_resolved.config_path()).unwrap(),
        guest_configuration_before
    );
    assert_eq!(
        fs::read(&guest_runtime_state).unwrap(),
        guest_runtime_before
    );
    lock(&frontend_state).bootstrap = authenticated_bootstrap("known-solo");

    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .unwrap();
    let callback_responses = browser.finish_callbacks();
    assert_eq!(callback_responses.len(), 1);
    assert!(callback_responses[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));

    let default_path = config_home.join("tickr/default-installation");
    let config_path = config_home.join("tickr/installations/known-solo/config.json");
    assert_eq!(fs::read_to_string(&default_path).unwrap(), "known-solo\n");
    let persisted = fs::read_to_string(&config_path).unwrap();
    let start = lock(&frontend_state).latest_start.clone().unwrap();
    assert!(!persisted.contains(AUTHORIZATION_CODE));
    assert!(!persisted.contains(&start.state));
    assert_eq!(lock(&frontend_state).exchange_count, 2);

    assert_eq!(
        start.target_tenant_id.as_deref(),
        Some(TenantId::from_slug(guest_slug).to_string().as_str())
    );
    assert!(start.predecessor_credential_id.is_none());
    assert_eq!(
        fs::read(guest_resolved.config_path()).unwrap(),
        guest_configuration_before
    );
    assert_eq!(
        fs::read(&guest_runtime_state).unwrap(),
        guest_runtime_before
    );
    assert_eq!(
        store
            .resolve(Some(guest_slug))
            .unwrap()
            .installation()
            .tenant_tier(),
        "guest"
    );
    assert_eq!(
        store
            .resolve(Some("known-solo"))
            .unwrap()
            .installation()
            .tenant_tier(),
        "solo"
    );

    store.select_default(guest_slug).unwrap();
    let failed_solo_slug = "failed-solo";
    lock(&frontend_state).bootstrap = authenticated_bootstrap(failed_solo_slug);
    let interrupted_selection = config_home.join(format!(
        "tickr/.default-installation.tmp.{}",
        std::process::id()
    ));
    fs::write(&interrupted_selection, b"interrupted selection").unwrap();
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    assert!(login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .is_err());
    browser.finish_callbacks();
    assert_eq!(
        fs::read_to_string(&default_path).unwrap(),
        format!("{guest_slug}\n")
    );
    assert!(!config_home
        .join(format!("tickr/installations/{failed_solo_slug}"))
        .exists());
    assert!(!data_home
        .join(format!("tickr/installations/{failed_solo_slug}"))
        .exists());
    assert_eq!(
        fs::read(guest_resolved.config_path()).unwrap(),
        guest_configuration_before
    );
    assert_eq!(
        fs::read(&guest_runtime_state).unwrap(),
        guest_runtime_before
    );
    fs::remove_file(interrupted_selection).unwrap();
    store.select_default("known-solo").unwrap();

    let wrong_tenant_slug = "wrong-solo";
    lock(&frontend_state).bootstrap = authenticated_bootstrap(wrong_tenant_slug);
    let before_wrong_tenant = (tree_snapshot(&config_home), tree_snapshot(&data_home));

    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    assert!(login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .is_err());
    assert!(browser.finish_callbacks()[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
    assert_eq!(
        (tree_snapshot(&config_home), tree_snapshot(&data_home)),
        before_wrong_tenant
    );
    assert!(!config_home
        .join(format!("tickr/installations/{wrong_tenant_slug}"))
        .exists());
    assert!(!data_home
        .join(format!("tickr/installations/{wrong_tenant_slug}"))
        .exists());
    assert_eq!(fs::read_to_string(&default_path).unwrap(), "known-solo\n");
    assert_eq!(lock(&frontend_state).exchange_count, 4);

    let before_state_mismatch = (tree_snapshot(&config_home), tree_snapshot(&data_home));
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), true);
    assert!(login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .is_err());
    assert!(browser.finish_callbacks()[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 400 Bad Request"));
    assert_eq!(
        (tree_snapshot(&config_home), tree_snapshot(&data_home)),
        before_state_mismatch
    );
    assert_eq!(lock(&frontend_state).exchange_count, 4);

    for (provider, credential_id, credential) in [
        (
            AuthProvider::Github,
            "credential-known-solo-github",
            PREDECESSOR_CREDENTIAL,
        ),
        (
            AuthProvider::Email,
            "credential-known-solo-email",
            REPLACEMENT_CREDENTIAL,
        ),
    ] {
        lock(&frontend_state).bootstrap =
            authenticated_bootstrap_with_credential("known-solo", credential_id, credential);
        let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
        login_with_browser(&origin, provider, &browser)
            .await
            .unwrap();
        assert!(browser.finish_callbacks()[0]
            .as_ref()
            .unwrap()
            .starts_with("HTTP/1.1 200 OK"));
        let config = fs::read_to_string(&config_path).unwrap();
        let start = lock(&frontend_state).latest_start.clone().unwrap();
        assert_eq!(
            start.target_tenant_id.as_deref(),
            Some(TenantId::from_slug("known-solo").to_string().as_str())
        );
        assert!(start.predecessor_credential_id.is_none());
        assert!(config.contains(credential));
        assert!(!config.contains(AUTHORIZATION_CODE));
        assert!(!config.contains(&start.state));
        assert_eq!(fs::read_to_string(&default_path).unwrap(), "known-solo\n");
    }

    let rotation_slug = "rotation-solo";
    let predecessor_id = "00000000-0000-4000-8000-000000000001";
    let replacement_id = "00000000-0000-4000-8000-000000000002";
    let next_replacement_id = "00000000-0000-4000-8000-000000000003";
    let store = InstallationStore::from_environment().unwrap();
    let rotation_installation = Installation::from_bootstrap(
        authenticated_bootstrap_with_credential(
            rotation_slug,
            predecessor_id,
            PREDECESSOR_CREDENTIAL,
        ),
        Utc::now(),
    )
    .unwrap();
    store.create(&rotation_installation).unwrap();
    let known_configuration_before_rotation = fs::read(&config_path).unwrap();
    let default_before_rotation = fs::read(&default_path).unwrap();
    lock(&frontend_state).bootstrap = authenticated_bootstrap_with_credential(
        rotation_slug,
        replacement_id,
        REPLACEMENT_CREDENTIAL,
    );
    let relay_probe = RecordingRelayProbe::default();

    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    rotate_with_browser_and_probe(
        &origin,
        AuthProvider::Google,
        &browser,
        Some(rotation_slug),
        &relay_probe,
    )
    .await
    .unwrap();
    assert!(browser.finish_callbacks()[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
    let start = lock(&frontend_state).latest_start.clone().unwrap();
    assert_eq!(
        start.target_tenant_id.as_deref(),
        Some(TenantId::from_slug(rotation_slug).to_string().as_str())
    );
    assert_eq!(
        start.predecessor_credential_id.as_deref(),
        Some(predecessor_id)
    );
    let rotation_config =
        config_home.join(format!("tickr/installations/{rotation_slug}/config.json"));
    let persisted_replacement = fs::read(&rotation_config).unwrap();
    assert!(String::from_utf8_lossy(&persisted_replacement).contains(replacement_id));
    assert!(String::from_utf8_lossy(&persisted_replacement).contains(REPLACEMENT_CREDENTIAL));
    assert!(!String::from_utf8_lossy(&persisted_replacement).contains(PREDECESSOR_CREDENTIAL));
    assert_eq!(
        fs::read(&config_path).unwrap(),
        known_configuration_before_rotation
    );
    assert_eq!(fs::read(&default_path).unwrap(), default_before_rotation);
    assert_eq!(
        lock(&relay_probe.persisted_configurations).as_slice(),
        &[persisted_replacement.clone()]
    );

    lock(&frontend_state).bootstrap = authenticated_bootstrap_with_credential(
        "known-solo",
        next_replacement_id,
        PREDECESSOR_CREDENTIAL,
    );
    let before_invalid_metadata = tree_snapshot(&config_home);
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    assert!(rotate_with_browser_and_probe(
        &origin,
        AuthProvider::Google,
        &browser,
        Some(rotation_slug),
        &relay_probe,
    )
    .await
    .is_err());
    browser.finish_callbacks();
    assert_eq!(tree_snapshot(&config_home), before_invalid_metadata);
    assert_eq!(lock(&relay_probe.persisted_configurations).len(), 1);

    store.select_default(rotation_slug).unwrap();
    let unrelated_configuration_before_reactivation = fs::read(&config_path).unwrap();
    lock(&frontend_state).bootstrap = authenticated_bootstrap_with_credential(
        rotation_slug,
        next_replacement_id,
        PREDECESSOR_CREDENTIAL,
    );
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .unwrap();
    assert!(browser.finish_callbacks()[0]
        .as_ref()
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
    let reactivation_start = lock(&frontend_state).latest_start.clone().unwrap();
    assert_eq!(
        reactivation_start.target_tenant_id.as_deref(),
        Some(TenantId::from_slug(rotation_slug).to_string().as_str())
    );
    assert_eq!(reactivation_start.predecessor_credential_id, None);
    let reactivated_configuration = fs::read(&rotation_config).unwrap();
    assert!(String::from_utf8_lossy(&reactivated_configuration).contains(PREDECESSOR_CREDENTIAL));
    assert!(!String::from_utf8_lossy(&reactivated_configuration).contains(REPLACEMENT_CREDENTIAL));
    assert_eq!(
        fs::read_to_string(&default_path).unwrap(),
        format!("{rotation_slug}\n")
    );
    assert_eq!(
        fs::read(&config_path).unwrap(),
        unrelated_configuration_before_reactivation
    );

    let failed_replacement_id = "00000000-0000-4000-8000-000000000004";
    lock(&frontend_state).bootstrap = authenticated_bootstrap_with_credential(
        rotation_slug,
        failed_replacement_id,
        REPLACEMENT_CREDENTIAL,
    );
    let interrupted_login_stage =
        rotation_config.with_file_name(format!(".config.json.tmp.{}", std::process::id()));
    fs::write(&interrupted_login_stage, b"interrupted login replacement").unwrap();
    let before_failed_login_write = fs::read(&rotation_config).unwrap();
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    assert!(login_with_browser(&origin, AuthProvider::Google, &browser)
        .await
        .is_err());
    browser.finish_callbacks();
    assert_eq!(
        fs::read(&rotation_config).unwrap(),
        before_failed_login_write
    );
    assert_eq!(
        fs::read(&config_path).unwrap(),
        unrelated_configuration_before_reactivation
    );
    fs::remove_file(&interrupted_login_stage).unwrap();

    lock(&frontend_state).bootstrap = authenticated_bootstrap_with_credential(
        rotation_slug,
        next_replacement_id,
        PREDECESSOR_CREDENTIAL,
    );
    let interrupted_stage =
        rotation_config.with_file_name(format!(".config.json.tmp.{}", std::process::id()));
    fs::write(&interrupted_stage, b"interrupted replacement").unwrap();
    let before_interrupted_write = fs::read(&rotation_config).unwrap();
    let browser = CallbackBrowser::new(Arc::clone(&frontend_state), false);
    assert!(rotate_with_browser_and_probe(
        &origin,
        AuthProvider::Google,
        &browser,
        Some(rotation_slug),
        &relay_probe,
    )
    .await
    .is_err());
    browser.finish_callbacks();
    assert_eq!(
        fs::read(&rotation_config).unwrap(),
        before_interrupted_write
    );
    assert_eq!(lock(&relay_probe.persisted_configurations).len(), 1);
    fs::remove_file(interrupted_stage).unwrap();

    let no_headless = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
        .args([
            "auth",
            "login",
            "--provider",
            "google",
            "--frontend",
            &origin,
            "--headless",
        ])
        .output()
        .unwrap();
    assert!(!no_headless.status.success());
    let error = String::from_utf8_lossy(&no_headless.stderr);
    assert!(error.contains("unexpected argument '--headless'"));

    server.abort();
}
