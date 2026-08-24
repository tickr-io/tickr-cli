use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::Utc;
use clap::Args;
use tickr_proto::installation::installation_bootstrap::Variant;
use tickr_proto::installation::InstallationBootstrap;

use crate::installation_store::{Installation, InstallationStore, ResolvedInstallation};
use crate::terminal::{TerminalStyle, Tone};

#[derive(Args, Clone, Debug)]
pub struct SetupArgs {
    /// Consume an Installation-bootstrap bundle. `invitation.json` is a historical filename.
    #[arg(long = "from", value_name = "BUNDLE", required = true)]
    from: PathBuf,
    /// Fail instead of warning when this Tickr Lite release is outside declared compatibility.
    #[arg(long)]
    strict_compatibility: bool,
}

pub async fn run(args: SetupArgs) -> Result<()> {
    let bootstrap = load_bootstrap(&args.from)?;
    if matches!(&bootstrap.variant, Some(Variant::Guest(_))) {
        bail!("setup does not yet support Guest InstallationBootstrap");
    }
    let requirement = Installation::compatibility_requirement(&bootstrap)?.to_owned();
    let installation = Installation::from_bootstrap(bootstrap, Utc::now()).with_context(|| {
        format!(
            "validating Installation-bootstrap bundle {}",
            args.from.display()
        )
    })?;

    if !version_requirement_matches(&requirement, env!("CARGO_PKG_VERSION")) {
        if args.strict_compatibility {
            bail!(
                "Installation-bootstrap bundle requires Tickr Lite `{requirement}`, but this release is `{}`",
                env!("CARGO_PKG_VERSION")
            );
        }
        eprintln!(
            "warning: Installation-bootstrap bundle declares Tickr Lite compatibility `{requirement}`, but this release is `{}`; continuing because compatibility is advisory",
            env!("CARGO_PKG_VERSION")
        );
    }

    // The store is opened only after bootstrap and strict compatibility validation.
    let store = InstallationStore::from_environment()?;
    let persisted = store.create(&installation)?;

    let style = TerminalStyle::stdout();
    println!(
        "{}",
        style.paint(Tone::Success, "Tickr Lite Installation setup complete.")
    );
    println!(
        "  {}: {}",
        style.paint(Tone::Accent, "configuration"),
        persisted.config_path().display()
    );
    println!(
        "  {}: {}",
        style.paint(Tone::Accent, "data"),
        persisted.data_dir().display()
    );
    println!(
        "  {}: {}",
        style.paint(Tone::Accent, "Tenant"),
        installation.tenant_slug()
    );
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
}
