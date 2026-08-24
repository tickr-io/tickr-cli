use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::process::Command;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use clap::{Args, Subcommand, ValueEnum};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tickr_proto::installation::InstallationBootstrap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::installation_store::{Installation, InstallationStore};

const CALLBACK_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const MAX_CALLBACK_BYTES: usize = 8 * 1024;

#[derive(Args, Debug)]
pub struct AuthArgs {
    #[command(subcommand)]
    command: AuthCommand,
}

impl AuthArgs {
    pub fn requires_installation(&self) -> bool {
        matches!(self.command, AuthCommand::Rotate(_))
    }
}

#[derive(Subcommand, Debug)]
enum AuthCommand {
    /// Authenticate or enroll an Account and select its Solo Installation.
    Login(LoginArgs),
    /// Replace the selected Installation credential through browser authentication.
    Rotate(RotateArgs),
}

#[derive(Args, Debug)]
struct LoginArgs {
    /// Login identity provider.
    #[arg(long, value_enum)]
    provider: AuthProvider,
    /// Frontend origin serving the browser authentication interaction.
    #[arg(long, value_name = "URL")]
    frontend: String,
}

#[derive(Args, Debug)]
struct RotateArgs {
    /// Login identity provider.
    #[arg(long, value_enum)]
    provider: AuthProvider,
    /// Frontend origin serving the browser authentication interaction.
    #[arg(long, value_name = "URL")]
    frontend: String,
}

#[async_trait::async_trait]
pub trait RelayAdmissionProbe: Send + Sync {
    async fn revalidate(
        &self,
        installation: &crate::installation_store::ResolvedInstallation,
    ) -> Result<()>;
}

struct SystemRelayAdmissionProbe;

#[async_trait::async_trait]
impl RelayAdmissionProbe for SystemRelayAdmissionProbe {
    async fn revalidate(
        &self,
        installation: &crate::installation_store::ResolvedInstallation,
    ) -> Result<()> {
        installation.apply_to_environment(None)?;
        let relay = tickr_conductor::config::ControlPlaneRelayConfig::from_env()
            .context("constructing replacement relay configuration")?;
        tickr_conductor::relay::probe_relay_admission(relay).await
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum AuthProvider {
    Google,
    Github,
    Email,
}

impl AuthProvider {
    fn path(self) -> &'static str {
        match self {
            Self::Google => "google",
            Self::Github => "github",
            Self::Email => "email",
        }
    }
}

pub trait BrowserLauncher: Send + Sync {
    fn open(&self, url: &str) -> Result<()>;
}

struct SystemBrowserLauncher;

impl BrowserLauncher for SystemBrowserLauncher {
    fn open(&self, url: &str) -> Result<()> {
        let program = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        Command::new(program)
            .arg(url)
            .spawn()
            .map(|_| ())
            .context("opening the browser authentication interaction")
    }
}

#[derive(Serialize)]
struct StartRequest<'a> {
    state: &'a str,
    code_challenge: &'a str,
    redirect_uri: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_tenant_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    predecessor_credential_id: Option<&'a str>,
}

#[derive(Deserialize)]
struct StartResponse {
    browser_interaction_url: String,
    expires_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct ExchangeRequest<'a> {
    purpose: &'a str,
    code: &'a str,
    state: &'a str,
    verifier: &'a str,
}

struct LoopbackResult {
    code: String,
}

pub async fn run(args: AuthArgs, installation_override: Option<String>) -> Result<()> {
    match args.command {
        AuthCommand::Login(args) => {
            if installation_override.is_some() {
                bail!("--installation applies to auth rotate, not auth login");
            }
            login_with_browser(&args.frontend, args.provider, &SystemBrowserLauncher).await
        }
        AuthCommand::Rotate(args) => {
            rotate_with_browser(
                &args.frontend,
                args.provider,
                &SystemBrowserLauncher,
                installation_override.as_deref(),
            )
            .await
        }
    }
}

#[derive(Clone, Copy)]
enum CliAuthenticationPurpose {
    InstallationLogin,
    CredentialRotation,
}

impl CliAuthenticationPurpose {
    fn as_str(self) -> &'static str {
        match self {
            Self::InstallationLogin => "cli_installation_login",
            Self::CredentialRotation => "cli_credential_rotation",
        }
    }
}

struct TargetInstallationContext<'a> {
    target_tenant_id: &'a str,
    predecessor_credential_id: Option<&'a str>,
}

pub async fn login_with_browser(
    frontend: &str,
    provider: AuthProvider,
    browser: &dyn BrowserLauncher,
) -> Result<()> {
    let store = InstallationStore::from_environment()?;
    let selected = store
        .resolve_default_if_present()
        .context("resolving retained Installation for authentication")?;
    let target = selected.as_ref().map(|selected| TargetInstallationContext {
        target_tenant_id: selected.installation().tenant_id(),
        predecessor_credential_id: None,
    });
    let bootstrap = authenticate_with_browser(
        frontend,
        provider,
        browser,
        CliAuthenticationPurpose::InstallationLogin,
        target,
    )
    .await?;

    let installation = match selected {
        Some(selected) if bootstrap.tenant_id == selected.installation().tenant_id() => {
            let replacement = selected
                .installation()
                .replacement_from_bootstrap(bootstrap, Utc::now())
                .context("validating reactivated InstallationBootstrap")?;
            store
                .replace_credential(&selected, &replacement)
                .context("persisting reactivated Installation credential")?
                .installation()
                .clone()
        }
        Some(selected) if selected.installation().tenant_tier() == "guest" => {
            let installation = Installation::from_bootstrap(bootstrap, Utc::now())
                .context("validating fresh Solo InstallationBootstrap")?;
            if installation.tenant_tier() != "solo" {
                bail!("Guest conversion did not return a Solo Installation");
            }
            store
                .create_and_select(&installation)
                .context("persisting and selecting fresh Solo Installation")?;
            installation
        }
        Some(_) => {
            bail!("CLI authentication returned different Tenant than retained Installation");
        }
        None => {
            let installation = Installation::from_bootstrap(bootstrap, Utc::now())
                .context("validating authenticated InstallationBootstrap")?;
            store
                .create_and_select(&installation)
                .context("persisting and selecting authenticated Installation")?;
            installation
        }
    };
    println!(
        "Authenticated Installation selected: {}",
        installation.tenant_slug()
    );
    Ok(())
}

pub async fn rotate_with_browser(
    frontend: &str,
    provider: AuthProvider,
    browser: &dyn BrowserLauncher,
    installation_override: Option<&str>,
) -> Result<()> {
    rotate_with_browser_and_probe(
        frontend,
        provider,
        browser,
        installation_override,
        &SystemRelayAdmissionProbe,
    )
    .await
}

pub async fn rotate_with_browser_and_probe(
    frontend: &str,
    provider: AuthProvider,
    browser: &dyn BrowserLauncher,
    installation_override: Option<&str>,
    relay_probe: &dyn RelayAdmissionProbe,
) -> Result<()> {
    let store = InstallationStore::from_environment()?;
    let selected = store
        .resolve(installation_override)
        .context("resolving the Installation selected for credential rotation")?;
    if selected.installation().authentication_mode()
        != crate::installation_store::InstallationAuthenticationMode::Required
    {
        bail!("authentication-disabled Installations cannot rotate credentials");
    }
    let predecessor_credential_id = selected
        .installation()
        .credential_id()
        .context("selected Installation has no credential identity")?;
    let bootstrap = authenticate_with_browser(
        frontend,
        provider,
        browser,
        CliAuthenticationPurpose::CredentialRotation,
        Some(TargetInstallationContext {
            target_tenant_id: selected.installation().tenant_id(),
            predecessor_credential_id: Some(predecessor_credential_id),
        }),
    )
    .await?;
    let replacement = selected
        .installation()
        .replacement_from_bootstrap(bootstrap, Utc::now())?;
    let replaced = store
        .replace_credential(&selected, &replacement)
        .context("persisting the replacement Installation credential")?;

    // The durable replacement becomes transport input before relay admission is revalidated.
    relay_probe.revalidate(&replaced).await?;
    println!(
        "Rotated Installation credential: {}",
        replacement.tenant_slug()
    );
    Ok(())
}

async fn authenticate_with_browser(
    frontend: &str,
    provider: AuthProvider,
    browser: &dyn BrowserLauncher,
    purpose: CliAuthenticationPurpose,
    target: Option<TargetInstallationContext<'_>>,
) -> Result<InstallationBootstrap> {
    let target_matches_purpose = match purpose {
        CliAuthenticationPurpose::InstallationLogin => target
            .as_ref()
            .is_none_or(|context| context.predecessor_credential_id.is_none()),
        CliAuthenticationPurpose::CredentialRotation => target
            .as_ref()
            .is_some_and(|context| context.predecessor_credential_id.is_some()),
    };
    if !target_matches_purpose {
        bail!("CLI authentication purpose and Installation context do not match");
    }
    let frontend = validated_frontend_origin(frontend)?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .context("binding the ephemeral loopback authentication callback")?;
    let callback_address = listener
        .local_addr()
        .context("reading the loopback authentication callback address")?;
    if !callback_address.ip().is_loopback() {
        bail!("authentication callback did not bind to loopback");
    }
    let redirect_uri = format!("http://{callback_address}/callback");

    let state = opaque_value()?;
    let verifier = opaque_value()?;
    let challenge = base64url_no_pad(&Sha256::digest(verifier.as_bytes()));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .context("constructing the authentication HTTP client")?;
    let start_url = frontend
        .join(&format!("auth/cli/{}/start", provider.path()))
        .context("constructing the CLI authentication start URL")?;
    let start = client
        .post(start_url)
        .json(&StartRequest {
            state: &state,
            code_challenge: &challenge,
            redirect_uri: &redirect_uri,
            target_tenant_id: target.as_ref().map(|context| context.target_tenant_id),
            predecessor_credential_id: target
                .as_ref()
                .and_then(|context| context.predecessor_credential_id),
        })
        .send()
        .await
        .context("starting CLI authentication")?;
    if !start.status().is_success() {
        bail!("CLI authentication could not be started");
    }
    let start: StartResponse = start
        .json()
        .await
        .context("reading the CLI authentication start response")?;
    if start.expires_at <= Utc::now() {
        bail!("CLI authentication expired before browser handoff");
    }
    validate_browser_interaction_url(&frontend, &start.browser_interaction_url)?;
    browser.open(&start.browser_interaction_url)?;

    let callback = tokio::time::timeout(
        CALLBACK_TIMEOUT,
        receive_loopback_callback(listener, &state),
    )
    .await
    .context("waiting for the browser authentication callback")??;

    let exchange_url = frontend
        .join("auth/cli/exchange")
        .context("constructing the CLI authorization-code exchange URL")?;
    let exchange = client
        .post(exchange_url)
        .json(&ExchangeRequest {
            purpose: purpose.as_str(),
            code: &callback.code,
            state: &state,
            verifier: &verifier,
        })
        .send()
        .await
        .context("exchanging the CLI authorization code")?;
    if !exchange.status().is_success() {
        bail!("CLI authorization-code exchange was rejected");
    }
    exchange
        .json()
        .await
        .context("reading InstallationBootstrap from the authorization-code exchange")
}

fn validated_frontend_origin(value: &str) -> Result<Url> {
    let mut origin = Url::parse(value).context("parsing the Frontend origin")?;
    if origin.username() != ""
        || origin.password().is_some()
        || origin.query().is_some()
        || origin.fragment().is_some()
        || origin.cannot_be_a_base()
    {
        bail!("Frontend origin is not canonical");
    }
    let secure = origin.scheme() == "https";
    let insecure_loopback = origin.scheme() == "http"
        && origin
            .host_str()
            .and_then(|host| host.parse::<IpAddr>().ok())
            .is_some_and(|address| address.is_loopback());
    if !secure && !insecure_loopback {
        bail!("Frontend origin must use HTTPS or loopback HTTP");
    }
    origin.set_path("/");
    Ok(origin)
}

fn validate_browser_interaction_url(frontend: &Url, value: &str) -> Result<()> {
    let browser = Url::parse(value).context("parsing the browser interaction URL")?;
    if browser.scheme() != frontend.scheme()
        || browser.host_str() != frontend.host_str()
        || browser.port_or_known_default() != frontend.port_or_known_default()
        || !browser.path().starts_with("/auth/cli/")
        || browser.username() != ""
        || browser.password().is_some()
        || browser.fragment().is_some()
    {
        bail!("Frontend returned an invalid browser interaction URL");
    }
    Ok(())
}

async fn receive_loopback_callback(
    listener: TcpListener,
    expected_state: &str,
) -> Result<LoopbackResult> {
    let (mut stream, peer) = listener
        .accept()
        .await
        .context("accepting the browser authentication callback")?;
    let result = parse_callback(&mut stream, peer, expected_state).await;
    let (status, body) = if result.is_ok() {
        ("200 OK", "Authentication complete. Return to tickr-cli.")
    } else {
        ("400 Bad Request", "Authentication callback rejected.")
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(response.as_bytes())
        .await
        .context("responding to the browser authentication callback")?;
    result
}

async fn parse_callback(
    stream: &mut TcpStream,
    peer: SocketAddr,
    expected_state: &str,
) -> Result<LoopbackResult> {
    if !peer.ip().is_loopback() {
        bail!("authentication callback did not originate from loopback");
    }
    let mut request = Vec::with_capacity(1024);
    loop {
        if request.len() >= MAX_CALLBACK_BYTES {
            bail!("authentication callback headers are too large");
        }
        let mut chunk = [0_u8; 1024];
        let read = stream
            .read(&mut chunk)
            .await
            .context("reading the browser authentication callback")?;
        if read == 0 {
            bail!("authentication callback closed before its headers completed");
        }
        request.extend_from_slice(&chunk[..read]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let request = std::str::from_utf8(&request).context("reading callback HTTP headers")?;
    let request_line = request
        .lines()
        .next()
        .context("reading callback request line")?;
    let mut parts = request_line.split_whitespace();
    if parts.next() != Some("GET") || parts.next_back() != Some("HTTP/1.1") {
        bail!("authentication callback is not a valid HTTP GET");
    }
    let target = parts.next().context("reading callback request target")?;
    let query = target
        .strip_prefix("/callback?")
        .context("authentication callback used an unexpected path")?;
    let mut code = None;
    let mut state = None;
    for pair in query.split('&') {
        let (name, value) = pair
            .split_once('=')
            .context("authentication callback contains a malformed query")?;
        if value.is_empty() {
            bail!("authentication callback contains an empty value");
        }
        match name {
            "code" if code.is_none() => code = Some(value.to_owned()),
            "state" if state.is_none() => state = Some(value.to_owned()),
            _ => bail!("authentication callback contains an unexpected query value"),
        }
    }
    if state.as_deref() != Some(expected_state) {
        bail!("authentication callback state does not match");
    }
    Ok(LoopbackResult {
        code: code.context("authentication callback is missing its authorization code")?,
    })
}

fn opaque_value() -> Result<String> {
    let mut bytes = [0_u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut source| source.read_exact(&mut bytes))
        .context("generating a cryptographically random authentication value")?;
    Ok(base64url_no_pad(&bytes))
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

#[cfg(test)]
mod tests {
    use super::*;

    async fn callback_stream(
        request: &str,
    ) -> (TcpStream, SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let request = request.to_owned();
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
        });
        let (stream, peer) = listener.accept().await.unwrap();
        (stream, peer, client)
    }

    #[tokio::test]
    async fn callback_requires_a_loopback_peer_and_exact_returned_state() {
        let expected_state = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let request = format!(
            "GET /callback?code=BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB&state={expected_state} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
        );
        let (mut stream, _, client) = callback_stream(&request).await;
        let non_loopback_peer = "203.0.113.10:443".parse().unwrap();
        assert!(
            parse_callback(&mut stream, non_loopback_peer, expected_state)
                .await
                .is_err()
        );
        client.await.unwrap();

        let wrong_state_request = "GET /callback?code=BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB&state=CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
        let (mut stream, peer, client) = callback_stream(wrong_state_request).await;
        assert!(parse_callback(&mut stream, peer, expected_state)
            .await
            .is_err());
        client.await.unwrap();
    }
}
