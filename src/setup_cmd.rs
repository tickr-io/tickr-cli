use std::env;
use std::fs;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::Utc;
use clap::{ArgGroup, Args};
use reqwest::Url;
use serde::Deserialize;
use tickr_proto::installation::InstallationBootstrap;

use crate::installation_store::{Installation, InstallationStore, ResolvedInstallation};
use crate::terminal::{TerminalStyle, Tone};

#[derive(Args, Clone, Debug)]
#[command(group(
    ArgGroup::new("source")
        .required(true)
        .args(["from", "guest"])
))]
pub struct SetupArgs {
    /// Consume an Installation-bootstrap bundle. `invitation.json` is the historical filename.
    #[arg(long = "from", value_name = "BUNDLE")]
    from: Option<PathBuf>,
    /// Request a new anonymous Guest Installation from Frontend.
    #[arg(long, requires = "frontend")]
    guest: bool,
    /// Frontend HTTPS origin used for Guest bootstrap.
    #[arg(long, value_name = "URL", requires = "guest")]
    frontend: Option<String>,
}

pub async fn run(args: SetupArgs) -> Result<()> {
    let store = InstallationStore::from_environment()?;
    let (bootstrap, validation_context, completed_receipt) = match (
        args.from.as_deref(),
        args.guest,
        args.frontend.as_deref(),
    ) {
        (Some(path), false, None) => (
            load_bootstrap(path)?,
            format!(
                "validating Installation-bootstrap bundle {}",
                path.display()
            ),
            None,
        ),
        (None, true, Some(frontend)) => {
            let receipt = store.pending_guest_bootstrap_receipt()?;
            match request_guest_bootstrap(frontend, &receipt).await? {
                GuestBootstrapOutcome::Created(bootstrap) => (
                    bootstrap,
                    "validating Guest InstallationBootstrap response".to_owned(),
                    Some(receipt),
                ),
                GuestBootstrapOutcome::AtCapacity => {
                    eprintln!("{}", capacity_unavailable_message(false));
                    if let Some(email) = prompt_waitlist_email()? {
                        submit_guest_waitlist(frontend, &email).await?;
                        bail!("{}", capacity_unavailable_message(true));
                    }
                    bail!("{}", capacity_unavailable_message(false));
                }
                GuestBootstrapOutcome::RateLimited => {
                    bail!("Guest issuance rate limit reached for this source");
                }
                GuestBootstrapOutcome::CommittedCredentialUnavailable => {
                    bail!(
                            "Guest issuance committed but its one-time credential is unavailable; no local Installation was created"
                        );
                }
                GuestBootstrapOutcome::ReceiptBindingMismatch => {
                    bail!("Guest bootstrap receipt does not match this source");
                }
            }
        }
        _ => bail!("setup requires exactly one valid Installation source"),
    };

    let installation =
        Installation::from_bootstrap(bootstrap, Utc::now()).with_context(|| validation_context)?;

    let persisted = if installation.guest_lease_deadline().is_some() {
        store.create_and_select(&installation)?
    } else {
        store.create(&installation)?
    };
    if let Some(receipt) = completed_receipt.as_deref() {
        store.clear_pending_guest_bootstrap_receipt(receipt)?;
    }

    let style = TerminalStyle::stdout();
    let configuration = persisted.config_path().display().to_string();
    let data_directory = persisted.data_dir().display().to_string();
    println!(
        "{}\n  Configuration: {}\n  Data directory: {}\n  Selected Installation: {}",
        style.paint(Tone::Success, "Installation created"),
        style.paint(Tone::Accent, &configuration),
        style.paint(Tone::Accent, &data_directory),
        style.paint(Tone::Accent, installation.tenant_slug()),
    );
    if let Some(lease_deadline) = installation.guest_lease_deadline() {
        println!(
            "  Guest lease expires: {}",
            style.paint(Tone::Accent, lease_deadline)
        );
    }
    if let Some(drain_deadline) = installation.guest_drain_deadline() {
        println!(
            "  Guest drain deadline: {}",
            style.paint(Tone::Accent, drain_deadline)
        );
    }
    if let Some(expiry_operation_id) = installation.guest_expiry_operation_id() {
        println!(
            "  Expiry operation: {}",
            style.paint(Tone::Accent, expiry_operation_id)
        );
    }
    Ok(())
}

pub fn load_installation(invocation_override: Option<&str>) -> Result<ResolvedInstallation> {
    InstallationStore::from_environment()?.resolve(invocation_override)
}

pub fn load_optional_installation(
    invocation_override: Option<&str>,
) -> Result<Option<ResolvedInstallation>> {
    let store = InstallationStore::from_environment()?;
    match invocation_override {
        Some(tenant_slug) => store.resolve(Some(tenant_slug)).map(Some),
        None => store.resolve_default_if_present(),
    }
}

pub fn apply_installation(installation: &ResolvedInstallation) -> Result<()> {
    let release_home = resolve_release_home()?;
    installation.apply_to_environment(release_home.as_deref())
}

pub fn change_to_release_home() -> Result<Option<PathBuf>> {
    let Some(release_home) = resolve_release_home()? else {
        return Ok(None);
    };
    verify_release_resources(&release_home)?;
    env::set_current_dir(&release_home).with_context(|| {
        format!(
            "changing to Tickr Lite release directory {}",
            release_home.display()
        )
    })?;
    Ok(Some(release_home))
}

#[derive(Deserialize)]
struct GuestBootstrapError {
    code: String,
}

enum GuestBootstrapOutcome {
    Created(InstallationBootstrap),
    AtCapacity,
    RateLimited,
    CommittedCredentialUnavailable,
    ReceiptBindingMismatch,
}

fn capacity_unavailable_message(waitlist_accepted: bool) -> &'static str {
    if waitlist_accepted {
        "No Guest slot is available. Waitlist request accepted; notification reserves no slot and promises no order"
    } else {
        "No Guest slot is available. Waitlist notifications reserve no slot and promise no order"
    }
}
fn prompt_waitlist_email() -> Result<Option<String>> {
    eprint!("Temporary waitlist email (leave blank to skip): ");
    io::stderr()
        .flush()
        .context("writing Guest waitlist prompt")?;
    read_waitlist_email(&mut io::stdin().lock())
}

fn read_waitlist_email(reader: &mut impl BufRead) -> Result<Option<String>> {
    let mut email = String::new();
    if reader
        .read_line(&mut email)
        .context("reading Guest waitlist email")?
        == 0
    {
        return Ok(None);
    }
    let email = email.trim();
    Ok((!email.is_empty()).then(|| email.to_owned()))
}

fn guest_endpoint(frontend: &str, path: &str) -> Result<Url> {
    let mut endpoint = Url::parse(frontend).context("parsing Guest Frontend origin")?;
    if endpoint.scheme() != "https"
        || endpoint.host_str().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || endpoint.path() != "/"
    {
        bail!("Guest Frontend must be a credential-free HTTPS origin");
    }
    endpoint.set_path(path);
    Ok(endpoint)
}

fn guest_bootstrap_endpoint(frontend: &str) -> Result<Url> {
    guest_endpoint(frontend, "/api/installations/guest-bootstrap")
}

async fn request_guest_bootstrap(frontend: &str, receipt: &str) -> Result<GuestBootstrapOutcome> {
    let endpoint = guest_bootstrap_endpoint(frontend)?;
    let response = reqwest::Client::new()
        .post(endpoint)
        .header(reqwest::header::ACCEPT, "application/json")
        .header("idempotency-key", receipt)
        .body(Vec::new())
        .send()
        .await
        .context("requesting Guest InstallationBootstrap")?;
    let status = response.status();
    if status == reqwest::StatusCode::CREATED {
        return response
            .json::<InstallationBootstrap>()
            .await
            .context("decoding Guest InstallationBootstrap")
            .map(GuestBootstrapOutcome::Created);
    }

    let error = response.json::<GuestBootstrapError>().await.ok();
    match error.as_ref().map(|error| error.code.as_str()) {
        Some("guest_capacity_unavailable") => Ok(GuestBootstrapOutcome::AtCapacity),
        Some("guest_issuance_rate_limited") => Ok(GuestBootstrapOutcome::RateLimited),
        Some("committed_but_credential_unavailable") => {
            Ok(GuestBootstrapOutcome::CommittedCredentialUnavailable)
        }
        Some("guest_bootstrap_receipt_binding_mismatch") => {
            Ok(GuestBootstrapOutcome::ReceiptBindingMismatch)
        }
        Some(code)
            if !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')) =>
        {
            bail!("Guest bootstrap failed with HTTP {status} ({code})");
        }
        _ => bail!("Guest bootstrap failed with HTTP {status}"),
    }
}

async fn submit_guest_waitlist(frontend: &str, email: &str) -> Result<()> {
    let endpoint = guest_endpoint(frontend, "/api/installations/guest-waitlist")?;
    let response = reqwest::Client::new()
        .post(endpoint)
        .header(reqwest::header::ACCEPT, "application/json")
        .json(&serde_json::json!({ "email": email }))
        .send()
        .await
        .context("submitting Guest waitlist request")?;
    let status = response.status();
    let result = response.json::<GuestBootstrapError>().await.ok();
    if status == reqwest::StatusCode::ACCEPTED
        && result.as_ref().map(|result| result.code.as_str()) == Some("guest_waitlist_accepted")
    {
        return Ok(());
    }
    let safe_code = result
        .as_ref()
        .map(|result| result.code.as_str())
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        });
    if let Some(code) = safe_code {
        bail!("Guest waitlist submission failed with HTTP {status} ({code})");
    }
    bail!("Guest waitlist submission failed with HTTP {status}");
}

fn load_bootstrap(path: &Path) -> Result<InstallationBootstrap> {
    let contents = fs::read_to_string(path)
        .with_context(|| format!("reading Installation-bootstrap bundle {}", path.display()))?;
    serde_json::from_str(&contents)
        .with_context(|| format!("parsing Installation-bootstrap bundle {}", path.display()))
}

fn resolve_release_home() -> Result<Option<PathBuf>> {
    let candidates = [
        env::var_os("TICKR_HOME").map(PathBuf::from),
        env::current_exe()
            .ok()
            .and_then(|path| path.parent().map(Path::to_owned)),
        env::current_dir().ok(),
    ];
    for candidate in candidates.into_iter().flatten() {
        if candidate.join("dsl/lib.ncl").is_file()
            && candidate.join("examples/hello-world.ncl").is_file()
        {
            return candidate.canonicalize().map(Some).with_context(|| {
                format!(
                    "resolving Tickr Lite release directory {}",
                    candidate.display()
                )
            });
        }
    }
    Ok(None)
}

fn verify_release_resources(release_home: &Path) -> Result<()> {
    for relative in [
        "dsl/lib.ncl",
        "examples/hello-world.ncl",
        "examples/runtime-patch.ncl",
        "examples/polyglot.ncl",
        "examples/flake.nix",
    ] {
        let path = release_home.join(relative);
        if !path.is_file() {
            bail!("Tickr Lite release resource is missing: {}", path.display());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guest_bootstrap_accepts_only_credential_free_https_origins() {
        assert_eq!(
            guest_bootstrap_endpoint("https://ctrl.tickr.works")
                .unwrap()
                .as_str(),
            "https://ctrl.tickr.works/api/installations/guest-bootstrap"
        );
        for invalid in [
            "http://ctrl.tickr.works",
            "https://user@ctrl.tickr.works",
            "https://ctrl.tickr.works/path",
            "https://ctrl.tickr.works?tenant=caller-chosen",
        ] {
            assert!(guest_bootstrap_endpoint(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn capacity_notice_promises_neither_slot_nor_order() {
        for message in [
            capacity_unavailable_message(false),
            capacity_unavailable_message(true),
        ] {
            assert!(message.contains("No Guest slot"));
            assert!(message.contains("no slot"));
            assert!(message.contains("no order"));
        }
    }

    #[test]
    fn waitlist_input_is_optional_trimmed_and_never_rendered() {
        assert_eq!(
            read_waitlist_email(&mut io::Cursor::new(b"  person@example.test  \n")).unwrap(),
            Some("person@example.test".to_owned())
        );
        assert_eq!(
            read_waitlist_email(&mut io::Cursor::new(b"\n")).unwrap(),
            None
        );
        assert_eq!(
            read_waitlist_email(&mut io::Cursor::new(Vec::<u8>::new())).unwrap(),
            None
        );
    }
}
