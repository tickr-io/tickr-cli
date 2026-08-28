mod compaction_cmd;
mod examples_cmd;
mod runs_cmd;
mod workflow_cmd;
use tickr::{auth_cmd, setup_cmd};

use std::{env, future::Future, pin::Pin, sync::Arc, time::Duration};

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use tickr_api::app::{open_api_repositories, run_api, run_api_with_runtime_readiness};
use tickr_conductor::app::{open_conductor_repositories, run_conductor, run_conductor_with_roles};
use tickr_conductor::relay::LivenessDeadlineSelection;
use tickr_executor::app::{run_executor, run_executor_with_formation_roles};
use tokio_util::sync::CancellationToken;

use tickr::all_redis_formation::AllRedisProcessAdmission;
use tickr::formation::{
    CoordinationRole, FormationProfile as RuntimeFormationProfile, FormationSelection,
    ResolvedFormationDescriptor, RoleImplementation,
};
use tickr::installation_store::{InstallationStore, ResolvedInstallation};
use tickr::migrate_cmd::{self, MigrationFormation};
use tickr::redis_acl_admission::{
    compose_and_reconstruct_all_redis, DistributedCoordinationBundle,
};
use tickr::tickr_ctx_endpoint::{DistributedTickrCtx, TickrCtxEndpoint, TickrCtxScopeWriter};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
enum DistributedFormation {
    #[default]
    AllNats,
    AllRedis,
}

impl DistributedFormation {
    fn selection(self) -> FormationSelection {
        match self {
            Self::AllNats => FormationSelection::all_nats(),
            Self::AllRedis => FormationSelection::all_redis(),
        }
    }
}

fn parse_runtime_formation(value: &str) -> Result<RuntimeFormationProfile> {
    match value {
        "lite-local" => Ok(RuntimeFormationProfile::LiteLocal),
        "all-nats" => Ok(RuntimeFormationProfile::AllNats),
        "all-redis" => Ok(RuntimeFormationProfile::AllRedis),
        _ => bail!(
            "{} must be `lite-local`, `all-nats`, or `all-redis`",
            tickr_proto::installation::FORMATION_PROFILE_ENV
        ),
    }
}

fn select_distributed_formation(
    command_selection: Option<DistributedFormation>,
    inherited_selection: Option<&str>,
    installation: Option<&ResolvedInstallation>,
) -> Result<(DistributedFormation, FormationSelection)> {
    let mut selection = command_selection
        .map(DistributedFormation::selection)
        .unwrap_or_default();
    if let Some(value) = inherited_selection {
        let inherited = parse_runtime_formation(value)?;
        if selection
            .profile
            .is_some_and(|selected| selected != inherited)
        {
            bail!(
                "Formation profile `{}` conflicts with command selection `{}`",
                inherited.name(),
                selection.profile.expect("checked command profile").name()
            );
        }
        selection.profile = Some(inherited);
    }
    if let Some(installation) = installation {
        selection = installation.constrain_formation(&selection)?;
    }
    let selected = selection
        .profile
        .unwrap_or(RuntimeFormationProfile::AllNats);
    selection.profile = Some(selected);
    let distributed = match selected {
        RuntimeFormationProfile::AllNats => DistributedFormation::AllNats,
        RuntimeFormationProfile::AllRedis => DistributedFormation::AllRedis,
        RuntimeFormationProfile::LiteLocal => {
            bail!("distributed API, Conductor, and Executor reject `lite-local` Installations")
        }
    };
    Ok((distributed, selection))
}

#[derive(Parser)]
#[command(author, version, about)]
struct Cli {
    /// Select complete distributed Data-plane formation.
    #[arg(long = "formation", value_enum)]
    distributed_formation: Option<DistributedFormation>,
    /// Select one Installation by its exact Tenant slug for this invocation.
    #[arg(long, global = true, value_name = "TENANT_SLUG")]
    installation: Option<String>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Conductor,
    Api,
    Executor,
    /// Operate the Data-plane Compaction lifecycle through its local API.
    Compaction {
        #[command(subcommand)]
        command: compaction_cmd::CompactionCommand,
    },
    /// Inspect terminal Workflow runs through the local Data-plane API.
    Runs {
        #[command(subcommand)]
        command: runs_cmd::RunsCommand,
    },
    /// Activate or deactivate a Workflow through application-settled Commands.
    Workflow {
        #[command(subcommand)]
        command: workflow_cmd::WorkflowCommand,
    },
    /// Authenticate an existing Account through browser loopback S256 PKCE.
    Auth(auth_cmd::AuthArgs),
    /// Select the Installation used by Tenant-scoped commands.
    Installation {
        #[command(subcommand)]
        command: InstallationCommand,
    },
    /// Configure a private Tickr Lite installation.
    Setup(setup_cmd::SetupArgs),
    /// Run bundled Tickr Lite examples in an interactive operational session.
    Examples(examples_cmd::ExamplesArgs),
    /// Serve the opt-in MCP facade over stdio.
    Mcp(tickr::tickr_mcp::McpArgs),
    /// Apply and verify the selected Data-plane SQL migrations.
    Migrate {
        /// Install or update Tickr Lite formation metadata after SQLite verification.
        #[arg(long, value_enum, default_value_t = MigrationFormation::Distributed)]
        formation: MigrationFormation,
    },
}

fn project_liveness_deadlines(
    formation: ResolvedFormationDescriptor,
) -> Result<LivenessDeadlineSelection> {
    match formation
        .roles
        .get(CoordinationRole::LivenessWatchdog)
        .implementation
    {
        RoleImplementation::NatsJetStream => Ok(LivenessDeadlineSelection::AllNatsPickupDeadlines),
        RoleImplementation::Redis | RoleImplementation::LocalSqlite => {
            Ok(LivenessDeadlineSelection::RoleOwned)
        }
        implementation => bail!(
            "formation admitted incompatible LivenessWatchdog implementation {implementation:?}"
        ),
    }
}

#[derive(Subcommand)]
enum InstallationCommand {
    /// Atomically change the selected Installation.
    Use {
        /// Exact Tenant slug of an existing Installation.
        tenant_slug: String,
    },
}

async fn run_installation_command(command: InstallationCommand) -> Result<()> {
    match command {
        InstallationCommand::Use { tenant_slug } => {
            let store = InstallationStore::from_environment()?;
            let installation = store.select_default(&tenant_slug)?;
            println!(
                "Selected Installation: {}",
                installation.installation().tenant_slug()
            );
            Ok(())
        }
    }
}

async fn admitted_all_redis_bundle(
    shutdown: CancellationToken,
    lifecycle_repositories: Option<Arc<tickr_migrations::backend::WriterRepositoryBundle>>,
) -> Result<DistributedCoordinationBundle> {
    let admitted = AllRedisProcessAdmission::from_environment()?
        .admit()
        .await?;
    compose_and_reconstruct_all_redis(
        admitted.formation,
        admitted.monitor,
        lifecycle_repositories,
        shutdown,
    )
    .await
    .context("composing and reconstructing the all-Redis role bundle")
}

async fn supervise_capability_monitor<F>(
    shutdown: CancellationToken,
    mut monitor: tokio::task::JoinHandle<anyhow::Result<()>>,
    component: F,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    tokio::pin!(component);
    tokio::select! {
        result = &mut component => {
            shutdown.cancel();
            monitor
                .await
                .context("joining the all-Redis capability monitor")??;
            result
        }
        monitored = &mut monitor => {
            shutdown.cancel();
            let monitor_result = monitored
                .context("joining the all-Redis capability monitor")?;
            let component_result = component.await;
            monitor_result?;
            component_result
        }
    }
}

async fn run_all_redis_api(shutdown: CancellationToken) -> Result<()> {
    // Admission must complete before Postgres, object storage, or HTTP exists.
    let admitted = AllRedisProcessAdmission::from_environment()?
        .admit()
        .await?;
    let repositories = open_api_repositories().await?;
    let mut bundle = compose_and_reconstruct_all_redis(
        admitted.formation,
        admitted.monitor,
        None,
        shutdown.clone(),
    )
    .await?;
    let command_bus = bundle
        .command_bus_client()
        .context("all-Redis API requires the CommandBus role")?;
    let log_streams = bundle
        .log_stream_provider()
        .context("all-Redis API requires the LogStaging role")?;
    let scope_reader = bundle
        .scope_reader()
        .context("all-Redis API requires the read-only ScopeReader role")?;
    let fleet_status = bundle
        .executor_fleet_status()
        .context("all-Redis API requires the ExecutorFleetStatus role")?;
    let readiness = bundle.readiness_probe();
    let diagnostics_probe = bundle.diagnostics_probe();
    let diagnostics: tickr_api::http::routes::FormationDiagnostics = Arc::new(move || {
        serde_json::to_value(diagnostics_probe()).expect("Redis diagnostics serialize")
    });
    let monitor = bundle.start_capability_monitor(Duration::from_secs(5), shutdown.clone());
    let result = supervise_capability_monitor(
        shutdown.clone(),
        monitor,
        run_api_with_runtime_readiness(
            shutdown,
            repositories,
            command_bus,
            log_streams,
            None,
            scope_reader,
            fleet_status,
            Some(readiness),
            Some(diagnostics),
        ),
    )
    .await;
    bundle
        .shutdown_critical_children()
        .await
        .context("joining all-Redis API role children")?;
    result
}

async fn run_all_redis_conductor(
    shutdown: CancellationToken,
    liveness_deadlines: LivenessDeadlineSelection,
) -> Result<()> {
    // The external Redis class is proved before the SQL writer is constructed.
    let admitted = AllRedisProcessAdmission::from_environment()?
        .admit()
        .await?;
    let repositories = open_conductor_repositories().await?;
    let mut bundle = compose_and_reconstruct_all_redis(
        admitted.formation,
        admitted.monitor,
        Some(Arc::clone(&repositories)),
        shutdown.clone(),
    )
    .await?;
    let command_bus = bundle
        .command_bus_consumer()
        .context("all-Redis Conductor requires the CommandBus role")?;
    let task_events = bundle
        .task_event_consumer()
        .context("all-Redis Conductor requires the TaskEvents consumer")?;
    let task_event_writer = bundle
        .task_event_writer()
        .context("all-Redis Conductor requires the TaskEvents writer")?;
    let task_dispatch = bundle
        .task_dispatch_publisher()
        .context("all-Redis Conductor requires the TaskDispatch role")?;
    let cancellation = bundle
        .task_cancellation_publisher()
        .context("all-Redis Conductor requires the TaskCancellation publisher")?;
    let cancellation_acks = bundle
        .task_cancellation_ack_consumer()
        .context("all-Redis Conductor requires TaskCancellation acknowledgements")?;
    let compaction = bundle
        .compaction_staging()
        .context("all-Redis Conductor requires the CompactionStaging role")?;
    let compaction_logs = bundle
        .compaction_log_staging()
        .context("all-Redis Conductor requires the LogStaging role")?;
    let scopes = bundle
        .scope_store()
        .context("all-Redis Conductor requires the ScopeStore role")?;
    let event_ingress = bundle
        .event_ingress()
        .context("all-Redis Conductor requires the EventIngress role")?;
    let ingress = bundle
        .ingress_coordinator()
        .context("all-Redis Conductor requires IngressIdempotencyStore")?;
    let signal_applied = bundle
        .signal_applied_roles()
        .context("all-Redis Conductor requires SignalAppliedNotifier")?;
    let replay_effect_admission = bundle.readiness_probe();
    let sweeper = bundle
        .conductor_liveness_sweeper()
        .context("all-Redis Conductor requires LivenessWatchdog")?;
    bundle
        .bind_command_bus_consumer()
        .await
        .context("binding the all-Redis Command-bus consumer")?;
    let readiness_marker = bundle
        .conductor_readiness_marker()
        .context("all-Redis Conductor readiness requires fourteen reconstructed roles and a bound Command bus")?;
    println!(
        "{}",
        serde_json::to_string(&readiness_marker)
            .context("serializing all-Redis Conductor readiness marker")?
    );
    let lifecycle_work = bundle
        .lifecycle_work()
        .context("all-Redis Conductor requires LifecycleWork")?;

    let monitor = bundle.start_capability_monitor(Duration::from_secs(5), shutdown.clone());
    let sweeper_shutdown = shutdown.clone();
    let sweeper_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = sweeper_shutdown.cancelled() => return,
                _ = interval.tick() => {
                    if let Err(error) = sweeper.sweep_one_due().await {
                        eprintln!("LivenessWatchdog sweep failed: {error}");
                    }
                }
            }
        }
    });
    let result = supervise_capability_monitor(
        shutdown.clone(),
        monitor,
        run_conductor_with_roles(
            shutdown.clone(),
            repositories,
            command_bus,
            task_events,
            task_event_writer,
            task_dispatch,
            cancellation,
            cancellation_acks,
            compaction,
            compaction_logs,
            scopes,
            event_ingress,
            ingress,
            signal_applied,
            lifecycle_work,
            replay_effect_admission,
            liveness_deadlines,
        ),
    )
    .await;
    shutdown.cancel();
    sweeper_handle
        .await
        .context("joining the all-Redis LivenessWatchdog sweeper")?;
    bundle
        .shutdown_critical_children()
        .await
        .context("joining all-Redis Conductor role children")?;
    result
}

async fn run_all_redis_executor(shutdown: CancellationToken) -> Result<()> {
    let mut bundle = admitted_all_redis_bundle(shutdown.clone(), None).await?;
    let handoff = bundle
        .executor_task_handoff()
        .context("all-Redis Executor requires TaskDispatch and LivenessWatchdog")?;
    let task_events = bundle
        .task_event_writer()
        .context("all-Redis Executor requires the TaskEvents role")?;
    let cancellation = bundle
        .executor_task_cancellation()
        .context("all-Redis Executor requires the TaskCancellation role")?;
    let log_streams = bundle
        .log_stream_provider()
        .context("all-Redis Executor requires the LogStaging role")?;
    let fleet_status = bundle
        .executor_fleet_status()
        .context("all-Redis Executor requires ExecutorFleetStatus")?;
    let scope_store = bundle
        .scope_store()
        .context("all-Redis Executor requires the ScopeStore role")?;
    let (scope_writer_client, scope_writer) = TickrCtxScopeWriter::new(Arc::clone(&scope_store));
    let (ctx_handle, ctx_endpoint) =
        TickrCtxEndpoint::bind_distributed_after_recovery(scope_writer_client)?;
    let writer_shutdown = shutdown.child_token();
    let writer_handle = tokio::spawn(scope_writer.run(writer_shutdown));
    let endpoint_shutdown = shutdown.child_token();
    let endpoint_handle = tokio::spawn(ctx_endpoint.run(endpoint_shutdown));
    ctx_handle.mark_ready();
    let task_context = Arc::new(DistributedTickrCtx::new(
        ctx_handle,
        scope_store,
        std::env::var("TICKR_NS").unwrap_or_else(|_| "default".to_owned()),
    ));
    let monitor = bundle.start_capability_monitor(Duration::from_secs(5), shutdown.clone());
    let children_shutdown = shutdown.clone();
    let children = async move {
        let executor = run_executor_with_formation_roles(
            handoff,
            task_events,
            cancellation,
            log_streams,
            fleet_status,
            task_context,
            children_shutdown.clone(),
        );
        tokio::pin!(executor);
        let mut endpoint_handle = endpoint_handle;
        let mut writer_handle = writer_handle;
        tokio::select! {
            result = &mut executor => {
                children_shutdown.cancel();
                endpoint_handle
                    .await
                    .context("joining the distributed tickr-ctx endpoint")??;
                writer_handle
                    .await
                    .context("joining the distributed tickr-ctx writer")??;
                result
            }
            endpoint = &mut endpoint_handle => {
                children_shutdown.cancel();
                let endpoint_result = endpoint
                    .context("joining the distributed tickr-ctx endpoint")?;
                let executor_result = executor.await;
                writer_handle
                    .await
                    .context("joining the distributed tickr-ctx writer")??;
                endpoint_result?;
                executor_result
            }
            writer = &mut writer_handle => {
                children_shutdown.cancel();
                let writer_result = writer
                    .context("joining the distributed tickr-ctx writer")?;
                let executor_result = executor.await;
                endpoint_handle
                    .await
                    .context("joining the distributed tickr-ctx endpoint")??;
                writer_result?;
                executor_result
            }
        }
    };
    let result = supervise_capability_monitor(shutdown, monitor, children).await;
    bundle
        .shutdown_critical_children()
        .await
        .context("joining all-Redis Executor role children")?;
    result
}

#[tokio::main]
async fn main() -> Result<()> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("Rustls crypto provider was already installed"))?;
    let cli = Cli::parse();
    let distributed_root = matches!(
        &cli.command,
        Commands::Conductor | Commands::Api | Commands::Executor
    );
    if !distributed_root && cli.distributed_formation.is_some() {
        bail!("--formation applies only to distributed API, Conductor, and Executor roots");
    }
    let auth_requires_installation =
        matches!(&cli.command, Commands::Auth(args) if args.requires_installation());
    let lite_installation_root = matches!(
        &cli.command,
        Commands::Examples(_)
            | Commands::Migrate {
                formation: MigrationFormation::TickrLite
            }
    );
    let resolved_installation = if lite_installation_root {
        Some(setup_cmd::load_installation(cli.installation.as_deref())?)
    } else if distributed_root {
        setup_cmd::load_optional_installation(cli.installation.as_deref())?
    } else {
        if cli.installation.is_some() && !auth_requires_installation {
            bail!("--installation does not apply to this command");
        }
        None
    };
    if lite_installation_root {
        let installation = resolved_installation
            .as_ref()
            .expect("Tickr Lite command resolved an Installation");
        let constrained = installation.constrain_formation(&FormationSelection::lite_local())?;
        tickr::formation::resolve_formation(&constrained)
            .context("applying the selected Installation Formation profile")?;
        setup_cmd::apply_installation(installation)?;
    }
    if matches!(&cli.command, Commands::Examples(_)) {
        setup_cmd::change_to_release_home()?;
    }

    let mut distributed_formation = cli.distributed_formation.unwrap_or_default();
    let resolved_formation = if distributed_root {
        let inherited_formation = env::var(tickr_proto::installation::FORMATION_PROFILE_ENV).ok();
        let (selected, selection) = select_distributed_formation(
            cli.distributed_formation,
            inherited_formation.as_deref(),
            resolved_installation.as_ref(),
        )?;
        distributed_formation = selected;
        let formation = tickr::formation::resolve_formation(&selection)
            .context("resolving the distributed Formation before component startup")?;
        if let Some(installation) = resolved_installation.as_ref() {
            installation.apply_to_distributed_environment()?;
        }
        env::set_var(
            tickr_proto::installation::FORMATION_PROFILE_ENV,
            match distributed_formation {
                DistributedFormation::AllNats => "all-nats",
                DistributedFormation::AllRedis => "all-redis",
            },
        );
        if matches!(&cli.command, Commands::Conductor | Commands::Api) {
            tickr_proto::config::data_plane_sql()
                .context("validating data-plane SQL configuration before substrate admission")?;
        }
        if distributed_formation == DistributedFormation::AllNats {
            tickr_conductor::all_nats_formation::connect_and_admit(
                &tickr_proto::config::nats_url(),
            )
            .await
            .context("admitting all-NATS formation before component startup")?;
        }
        Some(formation)
    } else {
        None
    };
    let liveness_deadlines = resolved_formation
        .map(project_liveness_deadlines)
        .transpose()?;

    let shutdown = CancellationToken::new();
    let installation_override = cli.installation.clone();
    let future: Pin<Box<dyn Future<Output = Result<()>>>> = match cli.command {
        Commands::Conductor if distributed_formation == DistributedFormation::AllRedis => {
            Box::pin(run_all_redis_conductor(
                shutdown.clone(),
                liveness_deadlines.expect("distributed Conductor resolved liveness role"),
            ))
        }
        Commands::Api if distributed_formation == DistributedFormation::AllRedis => {
            Box::pin(run_all_redis_api(shutdown.clone()))
        }
        Commands::Executor if distributed_formation == DistributedFormation::AllRedis => {
            Box::pin(run_all_redis_executor(shutdown.clone()))
        }
        Commands::Conductor => Box::pin(run_conductor(
            shutdown.clone(),
            liveness_deadlines.expect("distributed Conductor resolved liveness role"),
        )),
        Commands::Api => Box::pin(run_api(shutdown.clone())),
        Commands::Executor => Box::pin(run_executor()),
        Commands::Compaction { command } => Box::pin(compaction_cmd::run(command)),
        Commands::Runs { command } => Box::pin(runs_cmd::run(command)),
        Commands::Workflow { command } => Box::pin(workflow_cmd::run(command)),
        Commands::Auth(args) => Box::pin(auth_cmd::run(args, installation_override)),
        Commands::Installation { command } => Box::pin(run_installation_command(command)),
        Commands::Setup(args) => Box::pin(setup_cmd::run(args)),
        Commands::Examples(args) => Box::pin(examples_cmd::run(args, shutdown.clone())),
        Commands::Mcp(args) => Box::pin(tickr::tickr_mcp::run(args, shutdown.clone())),
        Commands::Migrate { formation } => Box::pin(migrate_cmd::run(formation)),
    };

    #[cfg(not(madsim))]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigint = signal(SignalKind::interrupt())?;
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::pin!(future);
        tokio::select! {
            result = &mut future => result?,
            _ = sigint.recv() => {
                shutdown.cancel();
                future.await?;
            },
            _ = sigterm.recv() => {
                shutdown.cancel();
                future.await?;
            },
        }
    }

    #[cfg(madsim)]
    future.await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        project_liveness_deadlines, select_distributed_formation, Cli, Commands,
        DistributedFormation,
    };
    use clap::error::ErrorKind;
    use clap::Parser as _;
    use tickr::formation::{resolve_formation, FormationSelection};
    use tickr_conductor::relay::LivenessDeadlineSelection;

    #[test]
    fn distributed_roots_accept_explicit_all_redis_selection() {
        for component in ["api", "conductor", "executor"] {
            let cli = Cli::try_parse_from(["tickr-cli", "--formation", "all-redis", component])
                .expect("all-Redis is a valid distributed formation");
            assert_eq!(
                cli.distributed_formation,
                Some(DistributedFormation::AllRedis)
            );
            assert!(matches!(
                cli.command,
                Commands::Api | Commands::Conductor | Commands::Executor
            ));
        }
    }

    #[test]
    fn omitted_distributed_selection_retains_all_nats_runtime_default() {
        let cli = Cli::try_parse_from(["tickr-cli", "api"]).expect("default API command");
        assert_eq!(cli.distributed_formation, None);
        assert_eq!(
            cli.distributed_formation.unwrap_or_default(),
            DistributedFormation::AllNats
        );
    }

    #[test]
    fn stale_tenant_command_is_rejected() {
        let error = Cli::try_parse_from(["tickr-cli", "tenant"])
            .err()
            .expect("tenant administration is not a public CLI command");
        assert_eq!(error.kind(), ErrorKind::InvalidSubcommand);
    }

    #[test]
    fn distributed_selection_resolves_environment_without_weakening_conflicts() {
        let (default, default_selection) = select_distributed_formation(None, None, None).unwrap();
        assert_eq!(default, DistributedFormation::AllNats);
        assert_eq!(
            default_selection.profile,
            Some(tickr::formation::FormationProfile::AllNats)
        );

        let (inherited, inherited_selection) =
            select_distributed_formation(None, Some("all-redis"), None).unwrap();
        assert_eq!(inherited, DistributedFormation::AllRedis);
        assert_eq!(
            inherited_selection.profile,
            Some(tickr::formation::FormationProfile::AllRedis)
        );

        assert!(select_distributed_formation(
            Some(DistributedFormation::AllNats),
            Some("all-redis"),
            None,
        )
        .is_err());
        assert!(select_distributed_formation(None, Some("lite-local"), None).is_err());
        assert!(select_distributed_formation(None, Some("mixed"), None).is_err());
    }

    #[test]
    fn admitted_liveness_role_projects_exactly_one_runtime_selection() {
        for (formation, expected) in [
            (
                FormationSelection::all_nats(),
                LivenessDeadlineSelection::AllNatsPickupDeadlines,
            ),
            (
                FormationSelection::all_redis(),
                LivenessDeadlineSelection::RoleOwned,
            ),
            (
                FormationSelection::lite_local(),
                LivenessDeadlineSelection::RoleOwned,
            ),
        ] {
            let admitted = resolve_formation(&formation).expect("formation admits");
            assert_eq!(
                project_liveness_deadlines(admitted).expect("liveness role projects"),
                expected
            );
        }
    }
}
