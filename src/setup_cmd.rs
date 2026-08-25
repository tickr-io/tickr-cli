use std::env;
use std::fs;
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
    /// Fail instead of warning when Tickr Lite is outside declared compatibility.
    #[arg(long)]
    strict_compatibility: bool,
}

pub async fn run(args: SetupArgs) -> Result<()> {
    let (bootstrap, validation_context) =
        match (args.from.as_deref(), args.guest, args.frontend.as_deref()) {
            (Some(path), false, None) => (
                load_bootstrap(path)?,
                format!(
                    "validating Installation-bootstrap bundle {}",
                    path.display()
                ),
            ),
            (None, true, Some(frontend)) => (
                request_guest_bootstrap(frontend).await?,
                "validating Guest InstallationBootstrap response".to_owned(),
            ),
            _ => bail!("setup requires exactly one valid Installation source"),
        };
    let requirement = Installation::compatibility_requirement(&bootstrap)?.to_owned();
    let installation =
        Installation::from_bootstrap(bootstrap, Utc::now()).with_context(|| validation_context)?;

    if !version_requirement_matches(&requirement, env!("CARGO_PKG_VERSION")) {
        if args.strict_compatibility {
            bail!(
                "Installation-bootstrap bundle requires Tickr Lite `{requirement}`, but release `{}`",
                env!("CARGO_PKG_VERSION")
            );
        }
        eprintln!(
            "warning: Installation-bootstrap bundle declares Tickr Lite compatibility `{requirement}`, but release `{}`; continuing because compatibility is advisory",
            env!("CARGO_PKG_VERSION")
        );
    }

    let store = InstallationStore::from_environment()?;
    let persisted = store.create(&installation)?;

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

fn guest_bootstrap_endpoint(frontend: &str) -> Result<Url> {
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
    endpoint.set_path("/api/installations/guest-bootstrap");
    Ok(endpoint)
}

async fn request_guest_bootstrap(frontend: &str) -> Result<InstallationBootstrap> {
    let endpoint = guest_bootstrap_endpoint(frontend)?;
    let response = reqwest::Client::new()
        .post(endpoint)
        .header(reqwest::header::ACCEPT, "application/json")
        .body(Vec::new())
        .send()
        .await
        .context("requesting Guest InstallationBootstrap")?;
    let status = response.status();
    if status != reqwest::StatusCode::CREATED {
        let error = response.json::<GuestBootstrapError>().await.ok();
        let safe_code = error
            .as_ref()
            .map(|error| error.code.as_str())
            .filter(|code| {
                !code.is_empty()
                    && code.len() <= 64
                    && code
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            });
        if let Some(code) = safe_code {
            bail!("Guest bootstrap failed with HTTP {status} ({code})");
        }
        bail!("Guest bootstrap failed with HTTP {status}");
    }

    response
        .json::<InstallationBootstrap>()
        .await
        .context("decoding Guest InstallationBootstrap")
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

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Version([u64; 3]);

fn version_requirement_matches(requirement: &str, current: &str) -> bool {
    let Some(current) = Version::parse(current) else {
        return false;
    };
    requirement.split("||").any(|alternative| {
        let clauses = alternative
            .split(',')
            .map(str::trim)
            .filter(|clause| !clause.is_empty())
            .collect::<Vec<_>>();
        !clauses.is_empty()
            && clauses
                .into_iter()
                .all(|clause| version_clause_matches(clause, current))
    })
}

fn version_clause_matches(clause: &str, current: Version) -> bool {
    if clause == "*" {
        return true;
    }
    for operator in [">=", "<=", ">", "<", "="] {
        if let Some(value) = clause.strip_prefix(operator) {
            let Some(required) = Version::parse(value.trim()) else {
                return false;
            };
            return match operator {
                ">=" => current >= required,
                "<=" => current <= required,
                ">" => current > required,
                "<" => current < required,
                "=" => current == required,
                _ => unreachable!(),
            };
        }
    }
    if let Some(value) = clause.strip_prefix('^') {
        return Version::parse(value.trim()).is_some_and(|minimum| {
            let upper = if minimum.0[0] > 0 {
                Version([minimum.0[0] + 1, 0, 0])
            } else if minimum.0[1] > 0 {
                Version([0, minimum.0[1] + 1, 0])
            } else {
                Version([0, 0, minimum.0[2] + 1])
            };
            current >= minimum && current < upper
        });
    }
    if let Some(value) = clause.strip_prefix('~') {
        return Version::parse(value.trim()).is_some_and(|minimum| {
            current >= minimum && current < Version([minimum.0[0], minimum.0[1] + 1, 0])
        });
    }
    if clause.ends_with(".*") || clause.ends_with(".x") {
        let prefix = &clause[..clause.len() - 2];
        let parts = prefix
            .split('.')
            .map(str::parse::<u64>)
            .collect::<std::result::Result<Vec<_>, _>>();
        return match parts.as_deref() {
            Ok([major]) => current.0[0] == *major,
            Ok([major, minor]) => current.0[..2] == [*major, *minor],
            _ => false,
        };
    }
    Version::parse(clause).is_some_and(|required| current == required)
}

impl Version {
    fn parse(value: &str) -> Option<Self> {
        let core = value
            .trim()
            .strip_prefix('v')
            .unwrap_or(value.trim())
            .split(['-', '+'])
            .next()?;
        let mut parts = core.split('.');
        let version = Self([
            parts.next()?.parse().ok()?,
            parts.next()?.parse().ok()?,
            parts.next()?.parse().ok()?,
        ]);
        parts.next().is_none().then_some(version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatibility_requirements_cover_projected_ranges_and_strict_mismatches() {
        assert!(version_requirement_matches(">=0.1.5,<0.2.0", "0.1.5"));
        assert!(version_requirement_matches("^0.1.4", "0.1.5"));
        assert!(version_requirement_matches("0.1.*", "0.1.5"));
        assert!(!version_requirement_matches(">=0.2.0", "0.1.5"));
        assert!(!version_requirement_matches("not-a-version", "0.1.5"));
    }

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
}
