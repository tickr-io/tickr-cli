//! Conductor-side replay ingress + durable pipeline row.
//!
//! This module is the entry point everything else in the replay feature hangs
//! off. A replay request names a terminal source run; the conductor accepts it,
//! mints a self-contained replay seed **from the archive** (never from client
//! bytes — the run's trust boundary is the archive, not the caller), computes
//! the deterministic replay instance id `UUIDv5(source_instance_id, signal_id)`
//! **at ingress**, drives the server materialisation of a born-Stalled instance
//! under that id, re-hydrates its tickr-ctx scope, releases the born-Stall, and
//! records the whole lifecycle in a durable `workflow_replays` row.
//!
//! The row follows the patch-pipeline precedent ([`crate::patch_pipeline`]) but
//! is **new machinery**, not a reuse of it: persist-at-ingress, a re-drive loop
//! for unsettled rows, and a boot-time reconcile that re-drives a row an
//! interrupted process left behind.
//!
//! ## Lifecycle
//!
//! - `Materializing` → `Released` — the drive completed: the replay Trigger was
//!   relayed (server materialises the born-Stalled instance), the ctx scope was
//!   re-hydrated, and the born-Stall released via the idempotent
//!   `resume_instance`.
//! - `VersionUnresolvable` — terminal park: the source run's archived blob is
//!   absent (nothing to replay). Because the replay graph is **read from the
//!   archive** rather than rebuilt from the definition, a missing blob is the
//!   *only* unresolvable case — a live registry reset leaves the archive
//!   (and so the replay) intact.
//!
//! ## Idempotency
//!
//! `UNIQUE (source_instance_id, idempotency_key)`: a second POST carrying the
//! same key dedup-returns the existing `replay_instance_id`. An omitted key
//! mints a fresh replay every POST.
//!
//! ## Trust boundary
//!
//! No client bytes ever deserialise into a replay seed. The request body is
//! `{ source_instance_id, resume_from?, name?, idempotency_key? }` — a
//! constrained shape with no field able to carry seeded state; the seed is
//! constructed here, from archive rows. The no-smuggle tripwire tests on both
//! ingresses (HTTP trigger body, NATS trigger envelope) enforce that structural
//! absence.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::Client as NatsClient;
use chrono::Utc;
use tickr_migrations::backend::{RepositoryError, WriterRepositoryBundle};
use tickr_migrations::context_archive::{decode_context_archive, DecodedContextArchive};
use tickr_migrations::replay_repository::{
    ReplayDriveLoadOutcome, ReplayLifecycleInput, ReplayLifecycleInsertOutcome,
    ReplayLifecycleStatus, ReplayRedriveCandidate, ReplaySettlementOutcome, ReplaySource,
};
pub use tickr_migrations::replay_repository::{
    ReplayLifecycleRow as ReplayRow, STATUS_MATERIALIZING, STATUS_RELEASED,
    STATUS_VERSION_UNRESOLVABLE,
};
use tickr_migrations::scope_repository::{
    CreateTickrCtxScopeInput, ScopeCreationOutcome, ScopeStore, ScopeValueInput,
};
use tickr_proto::signal as sp;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use tickr_ctx::envelope::{Envelope, Producer, SignalSource};

use crate::canonical_json;
use crate::replay_rehydration::{
    apply_rehydration_via_nats, local_rehydration_values, parent_hydration_gate, plan_rehydration,
    release_signal, ArchivedCtxEntry, ArchivedRun, ArchivedTaskInstanceRow, CarriedKey,
    RehydrationPlan, RehydrationReject,
};
use crate::replay_seed::{default_resume_from, mint_replay_seed_with_loop_regions, ReplayReject};

pub mod local;

/// How often the re-drive loop scans for unsettled rows, and how long a row
/// must sit untouched before it is re-driven. `updated_at` is the backoff
/// anchor: every re-drive attempt bumps it, so a row is re-driven at most once
/// per `REDRIVE_MIN_AGE` until it settles.
pub const REDRIVE_INTERVAL: Duration = Duration::from_secs(5);
pub const REDRIVE_MIN_AGE: Duration = Duration::from_secs(10);

/// Cycle backstop for the replay-chain ancestor walk. Replay chains are shallow
/// in practice; this only bounds a corrupt self-referential provenance.
const MAX_CHAIN_DEPTH: usize = 4096;

/// The producer's intent, assembled by the transport-specific caller (the
/// command-bus adapter). `resume_from = None` means "resume from every
/// `Grounded(Failed)` HyperNode" — resolved conductor-side from the archive.
pub struct ReplayRequest {
    pub source_instance_id: Uuid,
    /// The operator's chosen resume-from frontier; `None`/empty → the default
    /// all-failed-nodes set.
    pub resume_from: Option<Vec<Uuid>>,
    /// Optional Run name for the materialised replay instance.
    pub name: Option<String>,
    /// Producer-supplied dedup key. `None` → every POST mints a fresh replay.
    pub idempotency_key: Option<String>,
    /// The inputs shadow: capture-name → fresh value. Shadows a declared
    /// trigger capture of the pinned version only — the shadow writes are the
    /// replay signal's genuine `Producer::Signal` inputs, written into the
    /// replay's fresh ctx scope. Undeclared or task-produced keys typed-reject.
    /// Empty → no shadow (the ordinary carry-forward-and-resume path).
    pub inputs: HashMap<String, serde_json::Value>,
}

/// Ingress verdict for one replay request.
#[derive(Debug, PartialEq, Eq)]
pub enum ReplayIngress {
    /// The replay materialised (or is being driven): the row is open, the
    /// Trigger relayed, re-hydration + release under way or queued for
    /// re-drive. `doomed` enumerates interior joins that can never fire (a
    /// fan-in whose sibling arm died) — surfaced to the operator, never a
    /// reject.
    Accepted {
        replay_instance_id: Uuid,
        doomed: Vec<Uuid>,
    },
    /// A collision on `(source_instance_id, idempotency_key)`: the existing
    /// replay's `replay_instance_id` is returned (dedup-return, 200) instead of
    /// minting a duplicate.
    Deduplicated { replay_instance_id: Uuid },
    /// The source run's archived blob is absent — nothing to replay. Parked
    /// terminally on its own row; the deterministic id is still returned so a
    /// keyed retry dedup-returns the same park.
    VersionUnresolvable { replay_instance_id: Uuid },
}

/// A replay request that cannot open a row — a validation reject surfaced
/// synchronously to the caller. (A blob-absent source is NOT here: it parks a
/// row and returns [`ReplayIngress::VersionUnresolvable`].)
#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    /// A resume-from **root** has no incident HyperEdge all of whose sources are
    /// `Grounded(Success)`: the resume frontier itself is unfireable.
    #[error("resume-from root {root} is unfireable: no incident edge has all-Success sources")]
    RootUnfireable { root: Uuid },
    /// The source run has **zero** `Grounded(Failed)` HyperNodes (a cancelled /
    /// timed-out run), so the default resume-from is empty — pass `resume_from`
    /// explicitly.
    #[error("source run has no Grounded(Failed) HyperNodes; pass `resume_from` explicitly")]
    NoFailedNodes,
    /// The run being replayed was itself a replay whose re-hydration never
    /// completed (a cancelled-never-released replay). Naming the nearest
    /// hydration-complete ancestor to replay instead.
    #[error(
        "the replayed run never completed re-hydration; replay {nearest_hydrated_ancestor} instead"
    )]
    ParentNeverHydrated { nearest_hydrated_ancestor: Uuid },
    /// An `inputs` shadow key names a value the pinned version never declared as
    /// a trigger capture. Only declared trigger captures are shadowable.
    #[error("inputs shadow key `{key}` is not a declared trigger capture of the pinned version")]
    ShadowUndeclared { key: String },
    /// An `inputs` shadow key names a task-produced value. History-editing of
    /// task outputs is out of scope — only trigger captures are shadowable.
    #[error(
        "inputs shadow key `{key}` names a task-produced value, which is never shadowable \
         (only declared trigger captures can be shadowed)"
    )]
    ShadowTaskProduced { key: String },
    /// The pinned version's declared-capture schema is not resolvable from the
    /// selected definition repository, so an `inputs` shadow cannot be
    /// validated against the version that actually ran.
    #[error(
        "the pinned version {version}'s declared-capture schema is not in the definition mirror; \
         cannot validate the inputs shadow"
    )]
    ShadowSchemaUnresolvable { version: i64 },
    /// A selected repository operation failed.
    #[error("replay pipeline persistence: {0}")]
    Persist(#[source] RepositoryError),
    /// Reading or decoding an archive blob failed.
    #[error("replay archive read: {0}")]
    Archive(#[source] anyhow::Error),
}

/// Deterministic replay Workflow-instance id. The UUIDv5 name binds the
/// Workflow, source run, and replay Signal; the Workflow id's first four bytes
/// replace the digest prefix so existing live lookup routing remains valid.
/// UUID version and RFC variant bits are outside that prefix and remain intact.
pub fn replay_instance_id(workflow_id: Uuid, source_instance_id: Uuid, signal_id: Uuid) -> Uuid {
    const REPLAY_NAMESPACE: Uuid = Uuid::from_bytes(*b"tickr_replay_id\0");
    let mut name = [0_u8; 48];
    name[..16].copy_from_slice(workflow_id.as_bytes());
    name[16..32].copy_from_slice(source_instance_id.as_bytes());
    name[32..].copy_from_slice(signal_id.as_bytes());
    let mut bytes = *Uuid::new_v5(&REPLAY_NAMESPACE, &name).as_bytes();
    bytes[..4].copy_from_slice(&workflow_id.as_bytes()[..4]);
    Uuid::from_bytes(bytes)
}

fn legacy_replay_instance_id(source_instance_id: Uuid, signal_id: Uuid) -> Uuid {
    const REPLAY_NAMESPACE: Uuid = Uuid::from_bytes(*b"tickr_replay_id\0");
    let mut name = [0_u8; 32];
    name[..16].copy_from_slice(source_instance_id.as_bytes());
    name[16..].copy_from_slice(signal_id.as_bytes());
    Uuid::new_v5(&REPLAY_NAMESPACE, &name)
}

/// Formation-neutral outbound seam for replay effects.
///
/// Implementations relay the wire `Signal` and rehydrate the replay's fresh
/// tickr-ctx scope without exposing their substrate client to the pipeline.
#[async_trait::async_trait]
pub trait ReplayRelaySender: Send + Sync {
    /// Relay one wire `Signal` toward the Server.
    async fn send(&self, signal: &sp::Signal) -> Result<()>;
    /// Commit the carried values and hydration sentinel before release.
    async fn rehydrate(&self, replay_run_id: Uuid, plan: &RehydrationPlan) -> Result<()>;
}

/// Fresh all-NATS replay effect adapter.
pub struct DefaultReplayRelaySender {
    pub nats: NatsClient,
}

#[async_trait::async_trait]
impl ReplayRelaySender for DefaultReplayRelaySender {
    async fn send(&self, signal: &sp::Signal) -> Result<()> {
        crate::relay::send_signal(signal).await
    }

    async fn rehydrate(&self, replay_run_id: Uuid, plan: &RehydrationPlan) -> Result<()> {
        apply_rehydration_via_nats(&self.nats, replay_run_id, plan).await
    }
}

/// Replay effect adapter backed only by the admitted ScopeStore role and a
/// backend-neutral capability admission fence.
pub struct ScopeStoreReplayRelaySender {
    scope_store: Arc<dyn ScopeStore>,
    effect_admission: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl ScopeStoreReplayRelaySender {
    pub fn new(scope_store: Arc<dyn ScopeStore>) -> Self {
        Self::with_admission(scope_store, Arc::new(|| true))
    }

    pub fn with_admission(
        scope_store: Arc<dyn ScopeStore>,
        effect_admission: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        Self {
            scope_store,
            effect_admission,
        }
    }

    fn admit_effect(&self) -> Result<()> {
        if (self.effect_admission)() {
            Ok(())
        } else {
            anyhow::bail!("replay effect admission is closed during capability reconstruction")
        }
    }
}

#[async_trait::async_trait]
impl ReplayRelaySender for ScopeStoreReplayRelaySender {
    async fn send(&self, signal: &sp::Signal) -> Result<()> {
        self.admit_effect()?;
        crate::relay::send_signal(signal).await
    }

    async fn rehydrate(&self, replay_run_id: Uuid, plan: &RehydrationPlan) -> Result<()> {
        self.admit_effect()?;
        let values = local_rehydration_values(plan)?;
        let inputs = values
            .iter()
            .map(|value| ScopeValueInput {
                key: &value.name,
                envelope: &value.bytes,
            })
            .collect::<Vec<_>>();
        let run_id = replay_run_id.to_string();
        let claim_id = Uuid::new_v5(&replay_run_id, b"tickr-replay-rehydration-v1");
        let outcome = self
            .scope_store
            .create_tickr_ctx_scope(CreateTickrCtxScopeInput {
                scope_id: replay_run_id,
                namespace: "replay",
                run_id: &run_id,
                claim_id,
                values: &inputs,
                now: Utc::now(),
            })
            .await
            .map_err(|error| anyhow::anyhow!("committing replay rehydration: {error}"))?;
        match outcome {
            ScopeCreationOutcome::Created | ScopeCreationOutcome::Idempotent => Ok(()),
            other => anyhow::bail!("replay rehydration ScopeStore rejected mutation: {other:?}"),
        }
    }
}

/// Everything the drive needs, rebuilt deterministically from the archive so
/// both the ingress and a re-drive produce identical work.
pub(super) struct DriveInputs {
    trigger: sp::Signal,
    plan: RehydrationPlan,
    replay_instance_id: Uuid,
    /// Whether the instance is born-Stalled (pre-grounded set non-empty). Only
    /// a born-Stalled instance is re-hydrated and released.
    born_stalled: bool,
}

/// Ingress one replay request.
///
/// Order: idempotency dedup → archive read (blob-absent parks) → seed mint
/// (fireability validation) → chained-replay hydration gate → inputs-shadow
/// validation (version-pinned definition read) → persist the row → drive (relay
/// Trigger, re-hydrate + shadow-write, release) → settle `Released`. A drive
/// failure leaves a durable `Materializing` row the re-drive loop finishes.
pub async fn process_replay(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
    req: ReplayRequest,
) -> Result<ReplayIngress, ReplayError> {
    let signal_id = Uuid::new_v4();

    if let Some(key) = req.idempotency_key.as_deref() {
        if let Some(row) = repositories
            .replay_by_idempotency(req.source_instance_id, key)
            .await
            .map_err(ReplayError::Persist)?
        {
            repair_existing_replay_activity(repositories, &row)
                .await
                .map_err(ReplayError::Persist)?;
            return Ok(ingress_for_existing(row));
        }
    }

    // The selected repository composes the terminal archive and its pinned
    // definition. Missing archive state preserves the typed terminal park.
    let archived = match repositories
        .replay_source(req.source_instance_id)
        .await
        .map_err(ReplayError::Persist)?
    {
        Some(source) => source,
        None => {
            let replay_id = legacy_replay_instance_id(req.source_instance_id, signal_id);
            let input = ReplayLifecycleInput {
                replay_instance_id: replay_id,
                source_instance_id: req.source_instance_id,
                signal_id,
                idempotency_key: req.idempotency_key.clone(),
                status: STATUS_VERSION_UNRESOLVABLE.to_string(),
                resume_from: Vec::new(),
                pre_grounded: Vec::new(),
                name: req.name.clone(),
                seed_sha256: None,
                outcome: Some(
                    "source run's archived blob is absent — nothing to replay".to_string(),
                ),
                shadowed_keys: Vec::new(),
            };
            return match repositories
                .insert_replay_lifecycle(&input)
                .await
                .map_err(ReplayError::Persist)?
            {
                ReplayLifecycleInsertOutcome::Inserted => Ok(ReplayIngress::VersionUnresolvable {
                    replay_instance_id: replay_id,
                }),
                ReplayLifecycleInsertOutcome::Existing(row) => Ok(ingress_for_existing(row)),
            };
        }
    };
    let workflow_id = archived.workflow_id;
    let source_run = source_run_from_repository(req.source_instance_id, &archived)
        .map_err(ReplayError::Archive)?;

    // Fireability is validated before the lifecycle insert. Invalid input
    // therefore cannot leave a partial replay row.
    let seed_graph = archived.projection.graph.as_ref().ok_or_else(|| {
        ReplayError::Archive(anyhow::anyhow!("archived projection carries no graph"))
    })?;
    let resolved_resume_from = match &req.resume_from {
        Some(resume_from) if !resume_from.is_empty() => resume_from.clone(),
        _ => default_resume_from(seed_graph),
    };
    let (seed, report) = mint_replay_seed_with_loop_regions(
        workflow_id,
        req.source_instance_id,
        seed_graph,
        archived.projection.tasks.clone(),
        archived.projection.loop_regions.clone(),
        archived.source_loop_history.clone(),
        archived.projection.workflow_version,
        Some(resolved_resume_from.clone()),
        signal_id,
    )
    .map_err(map_seed_reject)?;
    let replay_id = replay_instance_id(workflow_id, req.source_instance_id, signal_id);
    let seed_pre_grounded = seed_pre_grounded_ids(&seed);

    let ancestors = gather_ancestors(repositories, &source_run)
        .await
        .map_err(ReplayError::Archive)?;
    parent_hydration_gate(&source_run, &ancestors).map_err(map_rehydration_reject)?;

    let (shadow_writes, shadowed_names) = build_shadow_writes(
        archived.pinned_definition.as_ref(),
        archived.projection.workflow_version,
        &req.inputs,
        signal_id,
    )?;
    let seed_sha256 = seed_sha256(&seed);

    // The operation commits before returning `Inserted`; only then may relay,
    // ctx-scope hydration, or release effects begin.
    let input = ReplayLifecycleInput {
        replay_instance_id: replay_id,
        source_instance_id: req.source_instance_id,
        signal_id,
        idempotency_key: req.idempotency_key.clone(),
        status: STATUS_MATERIALIZING.to_string(),
        resume_from: resolved_resume_from.clone(),
        pre_grounded: seed_pre_grounded,
        name: req.name.clone(),
        seed_sha256: Some(seed_sha256),
        outcome: None,
        shadowed_keys: shadowed_names,
    };
    if let ReplayLifecycleInsertOutcome::Existing(row) = repositories
        .insert_replay_lifecycle(&input)
        .await
        .map_err(ReplayError::Persist)?
    {
        repair_existing_replay_activity(repositories, &row)
            .await
            .map_err(ReplayError::Persist)?;
        return Ok(ingress_for_existing(row));
    }

    record_replay_trigger_activity(repositories, signal_id, replay_id)
        .await
        .map_err(ReplayError::Persist)?;

    if let Err(error) = drive_replay(repositories, sender, replay_id, shadow_writes).await {
        eprintln!("replay drive failed for {replay_id} (will re-drive): {error}");
    }

    Ok(ReplayIngress::Accepted {
        replay_instance_id: replay_id,
        doomed: report.doomed,
    })
}

/// Execute the replay drive: relay the Trigger (server materialises the
/// born-Stalled instance under the deterministic id), re-hydrate the ctx scope,
/// release the born-Stall, and settle the row `Released`. Every step is
/// idempotent under redelivery, so a re-drive of a partially-driven row
/// converges.
pub(super) async fn perform_drive_effects(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
    inputs: &DriveInputs,
) -> Result<()> {
    let trigger_signal_id = Uuid::parse_str(&inputs.trigger.signal_id)
        .context("replay Trigger carries an invalid persisted signal_id")?;
    record_replay_trigger_activity(repositories, trigger_signal_id, inputs.replay_instance_id)
        .await?;
    let _ = repositories
        .mark_activity_signal_dispatching(trigger_signal_id)
        .await?;
    sender.send(&inputs.trigger).await?;

    let has_shadow = !inputs.plan.shadowed.is_empty();
    if inputs.born_stalled || has_shadow {
        sender
            .rehydrate(inputs.replay_instance_id, &inputs.plan)
            .await?;
    }
    if inputs.born_stalled {
        let release = release_signal(inputs.replay_instance_id);
        let release_signal_id = Uuid::parse_str(&release.signal_id)
            .context("replay Resume carries an invalid deterministic signal_id")?;
        record_replay_resume_activity(repositories, release_signal_id, inputs.replay_instance_id)
            .await?;
        let _ = repositories
            .mark_activity_signal_dispatching(release_signal_id)
            .await?;
        sender.send(&release).await?;
    }
    Ok(())
}

async fn record_replay_trigger_activity(
    repositories: &WriterRepositoryBundle,
    signal_id: Uuid,
    replay_instance_id: Uuid,
) -> Result<(), RepositoryError> {
    use tickr_migrations::activity_repository::{
        ActivityEffectKind, ActivityEffectTargetKind, PlannedActivityEffectInput,
        StandaloneActivitySignalInput,
    };

    repositories
        .record_standalone_activity_signal(
            &StandaloneActivitySignalInput {
                signal_id,
                minted_at: Utc::now(),
                variant: "Trigger",
                source_kind: "OperatorCommand",
            },
            &[PlannedActivityEffectInput {
                signal_id,
                kind: ActivityEffectKind::ReplayTrigger,
                target_kind: Some(ActivityEffectTargetKind::ReplayRun),
                target_id: Some(replay_instance_id),
                workflow_id: None,
                workflow_instance_id: Some(replay_instance_id),
                edge_id: None,
            }],
        )
        .await
}

async fn record_replay_resume_activity(
    repositories: &WriterRepositoryBundle,
    signal_id: Uuid,
    replay_instance_id: Uuid,
) -> Result<(), RepositoryError> {
    use tickr_migrations::activity_repository::{
        ActivityEffectKind, ActivityEffectTargetKind, PlannedActivityEffectInput,
        StandaloneActivitySignalInput,
    };

    repositories
        .record_standalone_activity_signal(
            &StandaloneActivitySignalInput {
                signal_id,
                minted_at: Utc::now(),
                variant: "Resume",
                source_kind: "Internal",
            },
            &[PlannedActivityEffectInput {
                signal_id,
                kind: ActivityEffectKind::ReplayResume,
                target_kind: Some(ActivityEffectTargetKind::WorkflowInstance),
                target_id: Some(replay_instance_id),
                workflow_id: None,
                workflow_instance_id: Some(replay_instance_id),
                edge_id: None,
            }],
        )
        .await
}

async fn repair_existing_replay_activity(
    repositories: &WriterRepositoryBundle,
    row: &ReplayRow,
) -> Result<(), RepositoryError> {
    if row.status == STATUS_VERSION_UNRESOLVABLE {
        return Ok(());
    }
    record_replay_trigger_activity(repositories, row.signal_id, row.replay_instance_id).await?;
    let _ = repositories
        .mark_activity_signal_dispatching(row.signal_id)
        .await?;
    if row.status == STATUS_RELEASED && !row.pre_grounded.is_empty() {
        let release_signal_id = Uuid::new_v5(&row.replay_instance_id, b"release");
        record_replay_resume_activity(repositories, release_signal_id, row.replay_instance_id)
            .await?;
        let _ = repositories
            .mark_activity_signal_dispatching(release_signal_id)
            .await?;
    }
    Ok(())
}

async fn drive(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
    inputs: &DriveInputs,
) -> Result<()> {
    perform_drive_effects(repositories, sender, inputs).await?;

    match repositories
        .settle_replay_released(inputs.replay_instance_id)
        .await?
    {
        ReplaySettlementOutcome::Released
        | ReplaySettlementOutcome::AlreadySettled(ReplayLifecycleStatus::Released) => Ok(()),
        ReplaySettlementOutcome::AlreadySettled(status) => {
            anyhow::bail!(
                "replay {} settled as {} during drive",
                inputs.replay_instance_id,
                status.as_str()
            )
        }
        ReplaySettlementOutcome::Absent => {
            anyhow::bail!(
                "replay {} disappeared before settlement",
                inputs.replay_instance_id
            )
        }
    }
}

/// Load the committed replay decisions and selected source, reconstruct the
/// drive deterministically, and execute it. Only the initial in-process attempt
/// may carry shadow values; durable identity, frontier, and seed decisions
/// always come back through the repository.
async fn drive_replay(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
    replay_instance_id: Uuid,
    shadow_writes: Vec<CarriedKey>,
) -> Result<()> {
    let replay = match repositories.load_replay_drive(replay_instance_id).await? {
        ReplayDriveLoadOutcome::Ready(replay) => replay,
        ReplayDriveLoadOutcome::SourceUnavailable(row) => {
            anyhow::bail!(
                "archive blob for source {} is unavailable while replay {} remains Materializing",
                row.source_instance_id,
                row.replay_instance_id
            )
        }
        ReplayDriveLoadOutcome::AlreadySettled(ReplayLifecycleStatus::Released) => return Ok(()),
        ReplayDriveLoadOutcome::AlreadySettled(status) => {
            anyhow::bail!(
                "replay {replay_instance_id} is already settled as {}",
                status.as_str()
            )
        }
        ReplayDriveLoadOutcome::Absent => {
            anyhow::bail!("replay {replay_instance_id} has no durable lifecycle row")
        }
    };
    let inputs = build_drive_inputs(
        repositories,
        &replay.lifecycle,
        &replay.source,
        shadow_writes,
    )
    .await?;
    drive(repositories, sender, &inputs).await
}

/// Re-drive one unsettled identity through the same committed-row load used by
/// the initial attempt.
async fn drive_row(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
    row: &ReplayRow,
) -> Result<()> {
    drive_replay(repositories, sender, row.replay_instance_id, Vec::new()).await
}

/// Rebuild drive inputs from committed lifecycle decisions and selected source.
/// Any identity, frontier-derived pre-grounding, or seed-witness mismatch fails
/// before relay, hydration, release, or settlement.
async fn build_drive_inputs(
    repositories: &WriterRepositoryBundle,
    row: &ReplayRow,
    archived: &ReplaySource,
    shadow_writes: Vec<CarriedKey>,
) -> Result<DriveInputs> {
    let workflow_id = archived.workflow_id;
    let source_run = source_run_from_repository(row.source_instance_id, archived)?;
    let expected_replay_id = replay_instance_id(workflow_id, row.source_instance_id, row.signal_id);
    let legacy_replay_id = legacy_replay_instance_id(row.source_instance_id, row.signal_id);
    if row.replay_instance_id != expected_replay_id && row.replay_instance_id != legacy_replay_id {
        anyhow::bail!(
            "replay identity mismatch: row {} but workflow/source/signal derive {}",
            row.replay_instance_id,
            expected_replay_id
        );
    }
    let seed_graph = archived
        .projection
        .graph
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("archived projection carries no graph"))?;
    let (seed, _report) = mint_replay_seed_with_loop_regions(
        workflow_id,
        row.source_instance_id,
        seed_graph,
        archived.projection.tasks.clone(),
        archived.projection.loop_regions.clone(),
        archived.source_loop_history.clone(),
        archived.projection.workflow_version,
        Some(row.resume_from.clone()),
        row.signal_id,
    )
    .map_err(|reject| {
        anyhow::anyhow!(
            "replay re-drive: seed re-mint rejected for {}: {reject:?}",
            row.replay_instance_id
        )
    })?;
    let reminted_pre_grounded = seed_pre_grounded_ids(&seed);
    if row.pre_grounded != reminted_pre_grounded {
        anyhow::bail!(
            "replay {} pre-grounded decision disagrees with its persisted frontier",
            row.replay_instance_id
        );
    }
    let witness = seed_sha256(&seed);
    if row.seed_sha256.as_deref() != Some(witness.as_str()) {
        anyhow::bail!(
            "replay {} seed integrity witness mismatch",
            row.replay_instance_id
        );
    }
    if !shadow_writes.is_empty() {
        let names = shadow_writes
            .iter()
            .map(|write| write.name.clone())
            .collect::<Vec<_>>();
        if names != row.shadowed_keys {
            anyhow::bail!(
                "replay {} shadow audit disagrees with the initial drive",
                row.replay_instance_id
            );
        }
    }
    let ancestors = gather_ancestors(repositories, &source_run).await?;
    let pre_grounded = reminted_pre_grounded.into_iter().collect();
    let mut plan = plan_rehydration(&source_run, &ancestors, &pre_grounded, row.signal_id);
    plan.shadowed = shadow_writes;
    Ok(DriveInputs {
        trigger: build_trigger_signal(
            &seed,
            archived.workflow_id,
            row.source_instance_id,
            row.signal_id,
            &row.resume_from,
            &row.name,
        ),
        plan,
        replay_instance_id: row.replay_instance_id,
        born_stalled: !row.pre_grounded.is_empty(),
    })
}

/// One re-drive pass: re-drive every `Materializing` row untouched for at least
/// `min_age`. Returns how many rows were re-driven.
pub async fn redrive_unsettled(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
    min_age: Duration,
) -> Result<usize, RepositoryError> {
    let age = chrono::Duration::from_std(min_age).unwrap_or(chrono::Duration::MAX);
    let rows = repositories
        .unsettled_replays_before(chrono::Utc::now() - age)
        .await?;
    let mut driven = 0usize;
    for candidate in rows {
        let row = match candidate {
            ReplayRedriveCandidate::Ready(row) => row,
            ReplayRedriveCandidate::Corrupt { identity, error } => {
                eprintln!(
                    "replay re-drive: stored lifecycle for {identity} is corrupt and was skipped: {error}"
                );
                continue;
            }
        };
        match drive_row(repositories, sender, &row).await {
            Ok(()) => driven += 1,
            Err(error) => eprintln!(
                "replay re-drive: drive failed for {} (will retry): {error}",
                row.replay_instance_id
            ),
        }
    }
    Ok(driven)
}

/// The steady-state re-drive loop: every `REDRIVE_INTERVAL`, re-drive unsettled
/// rows older than `REDRIVE_MIN_AGE` until shutdown.
pub async fn run_replay_redrive(
    repositories: Arc<WriterRepositoryBundle>,
    sender: Arc<dyn ReplayRelaySender>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                println!("replay re-drive: shutdown signal received");
                return;
            }
            _ = tokio::time::sleep(REDRIVE_INTERVAL) => {
                match redrive_unsettled(&repositories, sender.as_ref(), REDRIVE_MIN_AGE).await {
                    Ok(0) => {}
                    Ok(n) => println!("replay re-drive: re-drove {n} unsettled replay(s)"),
                    Err(e) => eprintln!("replay re-drive pass failed: {e}"),
                }
            }
        }
    }
}

/// Boot-time reconcile: re-drive every unsettled replay row once at startup,
/// regardless of age. A process that died mid-drive (Trigger relayed but the
/// ctx re-hydration / release never landed) leaves a durable `Materializing`
/// row; this finishes it before steady-state traffic resumes.
pub async fn reconcile_orphan_replay_rows(
    repositories: &WriterRepositoryBundle,
    sender: &dyn ReplayRelaySender,
) -> Result<usize, RepositoryError> {
    redrive_unsettled(repositories, sender, Duration::ZERO).await
}

/// Build the wire `Signal::Trigger` carrying the replay seed. The seed rides
/// only this localhost relay; `TriggerSource::Replay` records the origin, and
/// the server materialises the instance under `seed.replay_instance_id`.
fn build_trigger_signal(
    seed: &sp::ReplaySeed,
    workflow_id: Uuid,
    source_instance_id: Uuid,
    signal_id: Uuid,
    resume_from: &[Uuid],
    name: &Option<String>,
) -> sp::Signal {
    sp::Signal {
        signal_id: signal_id.to_string(),
        idempotency_key: None,
        variant: Some(sp::signal::Variant::Trigger(sp::Trigger {
            workflow_id: workflow_id.to_string(),
            // Replays are immediate — no scheduled_at; the born-Stall governs
            // the pre-release window.
            scheduled_at: None,
            source: Some(sp::TriggerSource {
                source: Some(sp::trigger_source::Source::Replay(
                    sp::trigger_source::Replay {
                        source_instance_id: source_instance_id.to_string(),
                        resume_from: resume_from.iter().map(Uuid::to_string).collect(),
                    },
                )),
            }),
            name: name.clone(),
            replay: Some(seed.clone()),
        })),
    }
}

/// The post-hoc integrity witness of a minted seed: a canonical sha256 over the
/// seed's JSON. Canonical so map ordering can't perturb the digest.
fn seed_sha256(seed: &sp::ReplaySeed) -> String {
    let value = serde_json::to_value(seed).unwrap_or(serde_json::Value::Null);
    hex::encode(canonical_json::hash(Some(&value)))
}

/// The seed's pre-grounded set as UUIDs. The seed carries them as wire strings;
/// they were minted conductor-side from UUIDs, so every entry parses.
fn seed_pre_grounded_ids(seed: &sp::ReplaySeed) -> Vec<Uuid> {
    seed.pre_grounded
        .iter()
        .filter_map(|s| Uuid::parse_str(s).ok())
        .collect()
}

/// Map a seed-mint reject onto the ingress error surface. `VersionUnresolvable`
/// cannot arise here (the blob is present by the time we mint), so it collapses
/// to an archive error rather than a phantom park.
fn map_seed_reject(reject: ReplayReject) -> ReplayError {
    match reject {
        ReplayReject::RootUnfireable { root } => ReplayError::RootUnfireable { root },
        ReplayReject::NoFailedNodes => ReplayError::NoFailedNodes,
        ReplayReject::VersionUnresolvable => ReplayError::Archive(anyhow::anyhow!(
            "archived graph unexpectedly absent at mint"
        )),
    }
}

fn map_rehydration_reject(reject: RehydrationReject) -> ReplayError {
    match reject {
        RehydrationReject::ParentNeverHydrated {
            nearest_hydrated_ancestor,
        } => ReplayError::ParentNeverHydrated {
            nearest_hydrated_ancestor,
        },
    }
}

fn ingress_for_existing(row: ReplayRow) -> ReplayIngress {
    if row.status == STATUS_VERSION_UNRESOLVABLE {
        ReplayIngress::VersionUnresolvable {
            replay_instance_id: row.replay_instance_id,
        }
    } else {
        ReplayIngress::Deduplicated {
            replay_instance_id: row.replay_instance_id,
        }
    }
}

fn replay_run_context(value: &serde_json::Value) -> Result<Vec<ArchivedCtxEntry>> {
    let entries =
        match decode_context_archive(value).map_err(|error| anyhow::anyhow!(error.to_string()))? {
            DecodedContextArchive::Bundle(bundle) => bundle.run.entries,
            DecodedContextArchive::LegacyRun(entries) => entries,
        };
    Ok(entries
        .into_iter()
        .map(|entry| ArchivedCtxEntry {
            key: entry.key,
            envelope: entry.envelope,
            envelope_bytes: entry.envelope_bytes,
        })
        .collect())
}

fn source_run_from_repository(
    source_instance_id: Uuid,
    source: &ReplaySource,
) -> Result<ArchivedRun> {
    let ctx_dump = replay_run_context(&source.ctx_envelope)?;
    Ok(ArchivedRun {
        instance_id: source_instance_id,
        replay_source: source.replay_source,
        task_instances: source
            .task_instances
            .iter()
            .map(|task| ArchivedTaskInstanceRow {
                id: task.id,
                node_id: task.node_id,
            })
            .collect(),
        ctx_dump,
    })
}

/// Gather chained replay ancestors through the same selected terminal-archive
/// operation. Missing ancestor state stops attribution without opening a row.
async fn gather_ancestors(
    repositories: &WriterRepositoryBundle,
    source: &ArchivedRun,
) -> Result<HashMap<Uuid, ArchivedRun>> {
    let mut ancestors = HashMap::new();
    let mut next = source.replay_source;
    let mut guard = 0usize;
    while let Some(parent_id) = next {
        if ancestors.contains_key(&parent_id) {
            break;
        }
        let Some(parent) = repositories.replay_source(parent_id).await? else {
            break;
        };
        let run = source_run_from_repository(parent_id, &parent)?;
        next = run.replay_source;
        ancestors.insert(parent_id, run);
        guard += 1;
        if guard > MAX_CHAIN_DEPTH {
            break;
        }
    }
    Ok(ancestors)
}

/// Validate and build names-only audited shadow writes from the source's
/// version-pinned definition selected by the repository.
fn build_shadow_writes(
    definition: Option<&tickr_proto::workflow::WorkflowDefinition>,
    workflow_version: i64,
    inputs: &HashMap<String, serde_json::Value>,
    signal_id: Uuid,
) -> Result<(Vec<CarriedKey>, Vec<String>), ReplayError> {
    if inputs.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let definition = definition.ok_or(ReplayError::ShadowSchemaUnresolvable {
        version: workflow_version,
    })?;
    let declared: HashSet<&str> = definition
        .captures
        .iter()
        .map(|capture| capture.name.as_str())
        .collect();
    let task_outputs: HashSet<String> = definition
        .tasks
        .iter()
        .flat_map(|task| task.outputs.iter().cloned())
        .collect();

    let mut writes = Vec::with_capacity(inputs.len());
    let mut names = Vec::with_capacity(inputs.len());
    for (key, value) in inputs {
        if declared.contains(key.as_str()) {
            let envelope = shadow_envelope(value, signal_id);
            let bytes = serde_json::to_vec(&envelope).map_err(|error| {
                ReplayError::Archive(anyhow::anyhow!(
                    "serialize shadow envelope `{key}`: {error}"
                ))
            })?;
            writes.push(CarriedKey {
                name: key.clone(),
                bytes,
            });
            names.push(key.clone());
        } else if task_outputs.contains(key) {
            return Err(ReplayError::ShadowTaskProduced { key: key.clone() });
        } else {
            return Err(ReplayError::ShadowUndeclared { key: key.clone() });
        }
    }
    writes.sort_by(|left, right| left.name.cmp(&right.name));
    names.sort();
    Ok((writes, names))
}

fn shadow_envelope(value: &serde_json::Value, signal_id: Uuid) -> Envelope {
    let producer = Producer::Signal {
        signal_id,
        source: SignalSource::Manual,
    };
    let kind = match value {
        serde_json::Value::String(_) => "string",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(number) if number.is_i64() || number.is_u64() => "int",
        serde_json::Value::Number(_) => "float",
        serde_json::Value::Null | serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
            "json"
        }
    };
    Envelope::new(kind, value.clone(), false, producer)
}

/// Read one lifecycle row through the selected writer repository.
pub async fn fetch_row(
    repositories: &WriterRepositoryBundle,
    replay_instance_id: Uuid,
) -> Result<Option<ReplayRow>, RepositoryError> {
    repositories.replay_lifecycle(replay_instance_id).await
}

#[cfg(test)]
mod identity_tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use tickr_migrations::backend::RepositoryFactory;
    use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
    use tickr_proto::config::DataPlaneSql;

    #[test]
    fn replay_identity_matches_cross_plane_known_vector_and_live_lookup_prefix() {
        let workflow_id = Uuid::parse_str("11223344-5566-4788-99aa-bbccddeeff00").unwrap();
        let source_instance_id = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").unwrap();
        let signal_id = Uuid::parse_str("01234567-89ab-4cde-8f01-23456789abcd").unwrap();
        let replay_id = replay_instance_id(workflow_id, source_instance_id, signal_id);

        assert_eq!(
            replay_id,
            Uuid::parse_str("11223344-65cf-5588-a187-8c623427b37e").unwrap()
        );
        assert_eq!(&replay_id.as_bytes()[..4], &workflow_id.as_bytes()[..4]);
        assert_eq!(replay_id.get_version_num(), 5);
        assert_eq!(replay_id.get_variant(), uuid::Variant::RFC4122);
    }

    #[test]
    fn replay_hydrates_only_the_archived_run_group() {
        use std::collections::BTreeMap;
        use tickr_migrations::context_archive::{
            encode_context_archive_bundle, ContextArchiveBundle, ContextArchiveEntry,
            ContextArchiveGroup,
        };
        use tickr_migrations::scope_repository::tickr_ctx_scope_snapshot_digest;

        fn group(identity: &str, name: &str) -> ContextArchiveGroup {
            let envelope = serde_json::json!({"v": 2, "value": name});
            let envelope_bytes = serde_json::to_vec(&envelope).unwrap();
            let key = format!("{identity}/{name}");
            let digest =
                tickr_ctx_scope_snapshot_digest([(key.as_str(), envelope_bytes.as_slice())]);
            ContextArchiveGroup::available(
                identity,
                digest,
                vec![ContextArchiveEntry {
                    key,
                    envelope,
                    envelope_bytes,
                }],
            )
        }

        let run_id = Uuid::new_v4().to_string();
        let trigger_id = Uuid::new_v4().to_string();
        let gate_id = Uuid::new_v4().to_string();
        let bundle = ContextArchiveBundle {
            run: group(&run_id, "run-owned"),
            trigger: Some(group(&trigger_id, "trigger-owned")),
            gates: BTreeMap::from([(gate_id.clone(), group(&gate_id, "gate-owned"))]),
        };
        let encoded = encode_context_archive_bundle(&bundle).unwrap();
        let hydrated = replay_run_context(&encoded).unwrap();

        assert_eq!(hydrated.len(), 1);
        assert_eq!(hydrated[0].key, format!("{run_id}/run-owned"));
        assert!(hydrated
            .iter()
            .all(|entry| !entry.key.starts_with(&trigger_id) && !entry.key.starts_with(&gate_id)));
    }

    #[tokio::test]
    async fn selected_replay_sender_emits_no_effect_while_reconstruction_is_closed() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("scope.db").display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        pool.close().await;
        let writer = Arc::new(
            RepositoryFactory::new(DataPlaneSql::Sqlite { url })
                .open_writer()
                .await
                .unwrap(),
        );
        let sender = ScopeStoreReplayRelaySender::with_admission(writer, Arc::new(|| false));

        let error = sender.send(&sp::Signal::default()).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("replay effect admission is closed"));
    }
}
