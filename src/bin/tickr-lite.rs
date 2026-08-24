use std::io::{self, Write};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tickr::installation_store::InstallationAuthenticationMode;
use tickr::lite_supervisor::LiteSupervisor;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Parser)]
#[command(author, version, about = "Run the single-process Tickr Lite formation")]
struct Cli {
    /// Select one Installation by its exact Tenant slug for this invocation.
    #[arg(long, global = true, value_name = "TENANT_SLUG")]
    installation: Option<String>,
    #[command(subcommand)]
    command: Option<InternalCommand>,
}

#[derive(Debug, Subcommand)]
enum InternalCommand {
    /// Internal per-Task process-group guardian.
    #[command(name = "__task-guardian", hide = true)]
    TaskGuardian {
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
}

fn write_installation_authentication_startup(
    writer: &mut impl Write,
    mode: InstallationAuthenticationMode,
) -> io::Result<()> {
    writeln!(writer, "installation_authentication={}", mode.as_str())?;
    if let Some(warning) = mode.disabled_warning() {
        writeln!(writer, "{warning}")?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("Rustls crypto provider was already installed"))?;
    let cli = Cli::parse();
    if let Some(InternalCommand::TaskGuardian { command }) = cli.command {
        let code = tickr::lite_supervisor::run_task_guardian(command).await?;
        std::process::exit(code);
    }

    let installation = tickr::setup_cmd::load_installation(cli.installation.as_deref())?;
    let constrained =
        installation.constrain_formation(&tickr::formation::FormationSelection::lite_local())?;
    tickr::formation::resolve_formation(&constrained)
        .context("applying the selected Installation Formation profile")?;
    tickr::setup_cmd::apply_installation(&installation)?;

    let stdout = io::stdout();
    write_installation_authentication_startup(
        &mut stdout.lock(),
        installation.installation().authentication_mode(),
    )
    .context("writing installation authentication startup signal")?;
    tickr::setup_cmd::change_to_release_home()?;

    let shutdown = CancellationToken::new();
    let future = LiteSupervisor::new(shutdown.clone()).run();
    tokio::pin!(future);

    use tokio::signal::unix::{signal, SignalKind};
    let mut sigint = signal(SignalKind::interrupt()).context("installing SIGINT handler")?;
    let mut sigterm = signal(SignalKind::terminate()).context("installing SIGTERM handler")?;
    tokio::select! {
        result = &mut future => result?,
        _ = sigint.recv() => {
            shutdown.cancel();
            future.await?;
        }
        _ = sigterm.recv() => {
            shutdown.cancel();
            future.await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn captured_startup(mode: InstallationAuthenticationMode) -> String {
        let mut capture = Vec::new();
        write_installation_authentication_startup(&mut capture, mode).unwrap();
        String::from_utf8(capture).unwrap()
    }

    #[test]
    fn startup_signal_snapshots_both_modes_and_is_restart_stable_and_secret_free() {
        let required = captured_startup(InstallationAuthenticationMode::Required);
        assert_eq!(required, "installation_authentication=required\n");
        assert_eq!(
            required,
            captured_startup(InstallationAuthenticationMode::Required)
        );

        let disabled = captured_startup(InstallationAuthenticationMode::Disabled);
        assert_eq!(
            disabled,
            concat!(
                "installation_authentication=disabled\n",
                "WARNING: installation authentication is disabled; ",
                "authentication-disabled requests do not prove caller ownership.\n"
            )
        );
        assert_eq!(
            disabled,
            captured_startup(InstallationAuthenticationMode::Disabled)
        );

        let redaction_corpus = [
            ("Tenant slug", "secret-tenant"),
            ("TenantId", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
            ("credential identity", "cred_secret_identity"),
            ("installation credential", "secret-installation-credential"),
            ("credential digest", "secret-credential-digest"),
            ("provider token", "secret-provider-token"),
            ("provider subject", "secret-provider-subject"),
            ("provider email", "secret-provider-email@example.test"),
            ("browser session identity", "secret-browser-session-id"),
            ("browser session token", "secret-browser-session-token"),
            ("browser session digest", "secret-browser-session-digest"),
            ("browser binding", "secret-browser-binding"),
            ("browser binding digest", "secret-browser-binding-digest"),
            ("magic-link token", "secret-magic-link-token"),
            ("magic-link digest", "secret-magic-link-digest"),
            ("authorization code", "secret-authorization-code"),
            (
                "authorization-code digest",
                "secret-authorization-code-digest",
            ),
            ("PKCE verifier", "secret-pkce-verifier"),
            ("PKCE challenge", "secret-pkce-challenge"),
            ("OAuth state", "secret-oauth-state"),
            ("OAuth state digest", "secret-oauth-state-digest"),
            (
                "arbitrary configuration",
                "postgres://secret@database/tickr",
            ),
        ];
        for (kind, secret) in redaction_corpus {
            assert!(!required.contains(secret), "{kind} leaked in required mode");
            assert!(!disabled.contains(secret), "{kind} leaked in disabled mode");
        }
    }
}
