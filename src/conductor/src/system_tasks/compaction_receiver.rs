//! Archival persistence for compaction payloads — the conductor half of
//! compaction.
//!
//! `persist_compaction_projection` prepares the archive-grade projection,
//! Task-instance rows, and run enrichment, then delegates the linked
//! three-table transaction to the terminal-archive repository. Idempotent
//! redelivery replaces the same linked projection without changing its stable
//! archive time. The drain supplies one backend-neutral repository bundle for
//! both archive persistence and the terminal Patch audit.
//!
//! The relay path remains only stage + `COMPACTION_ACK`: it never performs an
//! archive repository write.

use std::collections::{BTreeMap, BTreeSet};

use crate::proto::{ConductorRelayMessage, EntityType};
use anyhow::{anyhow, Context, Result};
use async_nats::{jetstream, Client as NatsClient};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tickr_ctx::nats_scope::{
    snapshot_from_entries, NatsScopeEntry, NatsScopeError, NatsScopeSnapshot, NatsScopeStore,
};
use tickr_migrations::archive_repository::ArchiveTerminalWorkflowInput;
use tickr_migrations::backend::WriterRepositoryBundle;
use tickr_migrations::context_archive::{
    context_archive_bundle_digest, decode_context_archive, encode_context_archive_bundle,
    ContextArchiveBundle, ContextArchiveEntry, ContextArchiveGroup, DecodedContextArchive,
};
use tickr_migrations::scope_repository::{
    decode_tickr_ctx_scope_snapshot, ScopeReadOutcome, ScopeSnapshotOutcome, ScopeStore,
    TickrCtxScopeSnapshot,
};
use tickr_proto::{archive as ap, runnable as rp};
use uuid::Uuid;

/// MinIO bucket that `log_uploader` writes per-task gzip blobs to. Mirrors
/// `log_uploader::STORAGE_BUCKET` so URI derivation here matches the writer.
const LOG_STORAGE_BUCKET: &str = "tickr-logs";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompactionScopeEntry {
    pub key: String,
    pub envelope: Vec<u8>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompactionScopeSnapshot {
    pub scope_id: Option<Uuid>,
    pub owner: String,
    pub entries: Vec<CompactionScopeEntry>,
    pub bytes: Vec<u8>,
    pub digest: String,
    pub value_bytes: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompactionContextGroup {
    pub identity: String,
    pub snapshot: Option<CompactionScopeSnapshot>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompactionContextSnapshot {
    pub run: CompactionScopeSnapshot,
    pub trigger: Option<CompactionContextGroup>,
    pub gates: BTreeMap<String, CompactionContextGroup>,
    pub digest: String,
}

#[async_trait]
pub trait CompactionScopeSnapshotReader: Send + Sync {
    async fn snapshot(
        &self,
        repository: &WriterRepositoryBundle,
        projection: &ap::ArchiveProjection,
    ) -> Result<CompactionContextSnapshot>;
}

pub(crate) struct NatsCompactionScopeSnapshotReader {
    store: NatsScopeStore,
}

pub struct RoleCompactionScopeSnapshotReader {
    store: std::sync::Arc<dyn ScopeStore>,
}

impl RoleCompactionScopeSnapshotReader {
    pub fn new(store: std::sync::Arc<dyn ScopeStore>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl CompactionScopeSnapshotReader for NatsCompactionScopeSnapshotReader {
    async fn snapshot(
        &self,
        repository: &WriterRepositoryBundle,
        projection: &ap::ArchiveProjection,
    ) -> Result<CompactionContextSnapshot> {
        let identities = context_scope_identities(projection)?;
        let owner = tickr_ctx::scope::sanitize_segment(&projection.id);
        let run = match self.store.snapshot(&owner).await {
            Ok(snapshot) => nats_snapshot(snapshot),
            Err(NatsScopeError::Cleaned { digest, .. }) => {
                let run_info = repository
                    .archive_run_info(identities.run)
                    .await
                    .context("read committed Context archive for Compaction redelivery")?
                    .ok_or_else(|| {
                        anyhow!(
                            "cleaned tickr-ctx scope `{owner}` has no committed archive enrichment"
                        )
                    })?;
                return context_snapshot_from_archive(
                    projection,
                    None,
                    &digest,
                    &run_info.ctx_envelope,
                );
            }
            Err(error) => return Err(error).context("snapshot fresh all-NATS ScopeStore"),
        };
        let trigger = match identities.trigger {
            Some(identity) => Some(
                required_nats_signal_scope(&self.store, identity)
                    .await
                    .context("read originating-trigger tickr-ctx scope")?,
            ),
            None => None,
        };
        let mut gates = BTreeMap::new();
        for identity in identities.gates {
            gates.insert(
                identity.to_string(),
                required_nats_signal_scope(&self.store, identity)
                    .await
                    .with_context(|| format!("read satisfied-gate tickr-ctx scope `{identity}`"))?,
            );
        }
        build_context_snapshot(run, trigger, gates)
    }
}

#[async_trait]
impl CompactionScopeSnapshotReader for RoleCompactionScopeSnapshotReader {
    async fn snapshot(
        &self,
        repository: &WriterRepositoryBundle,
        projection: &ap::ArchiveProjection,
    ) -> Result<CompactionContextSnapshot> {
        let identities = context_scope_identities(projection)?;
        let outcome = self
            .store
            .snapshot_tickr_ctx_scope_for_run(&ctx_namespace(), &projection.id, Utc::now())
            .await
            .map_err(|error| anyhow!("snapshot selected ScopeStore: {error}"))?;
        let run = required_scope_snapshot(outcome, &projection.id)?;
        if let Some(run_info) = repository
            .archive_run_info(identities.run)
            .await
            .context("read committed Context archive for Compaction redelivery")?
        {
            return context_snapshot_from_archive(
                projection,
                run.scope_id,
                &run.digest,
                &run_info.ctx_envelope,
            );
        }

        let trigger = match identities.trigger {
            Some(identity) => Some(
                required_role_signal_scope(self.store.as_ref(), identity)
                    .await
                    .context("read originating-trigger tickr-ctx scope")?,
            ),
            None => None,
        };
        let mut gates = BTreeMap::new();
        for identity in identities.gates {
            gates.insert(
                identity.to_string(),
                required_role_signal_scope(self.store.as_ref(), identity)
                    .await
                    .with_context(|| format!("read satisfied-gate tickr-ctx scope `{identity}`"))?,
            );
        }
        build_context_snapshot(run, trigger, gates)
    }
}

/// Persist the compaction payload through the terminal-archive repository.
///
/// The selected repository owns the archive transaction and terminal audit
/// persistence. A distributed Compaction must first seal a readable tickr-ctx
/// scope; absence, corruption, or an unreadable role store fails the drain.
pub async fn persist_compaction_projection(
    repository: &WriterRepositoryBundle,
    projection: &ap::ArchiveProjection,
    shipped_at: Option<DateTime<Utc>>,
    nats: Option<&NatsClient>,
) -> Result<()> {
    let scope_snapshot = match nats {
        Some(client) => {
            let reader = open_nats_scope_reader(client)
                .await
                .context("seal tickr-ctx scope before Compaction archive")?;
            Some(
                seal_ctx_scope(repository, &reader, projection)
                    .await
                    .context("seal tickr-ctx scope before Compaction archive")?,
            )
        }
        None => None,
    };
    persist_compaction_projection_inner(
        repository,
        projection,
        shipped_at,
        nats,
        scope_snapshot.as_ref(),
    )
    .await
}

pub(crate) async fn persist_compaction_projection_with_scope(
    repository: &WriterRepositoryBundle,
    projection: &ap::ArchiveProjection,
    shipped_at: Option<DateTime<Utc>>,
    nats: &NatsClient,
    scope_snapshot: &CompactionContextSnapshot,
) -> Result<()> {
    persist_compaction_projection_inner(
        repository,
        projection,
        shipped_at,
        Some(nats),
        Some(scope_snapshot),
    )
    .await
}

/// Verify that the selected repository already contains the exact linked
/// archive represented by this payload and sealed scope, without writing.
pub(crate) async fn terminal_archive_matches_projection_with_scope(
    repository: &WriterRepositoryBundle,
    projection: &ap::ArchiveProjection,
    shipped_at: Option<DateTime<Utc>>,
    scope_snapshot: &CompactionContextSnapshot,
) -> Result<bool> {
    let workflow_instance_id = Uuid::parse_str(&projection.id).with_context(|| {
        format!(
            "archive projection carried an unparseable id `{}`",
            projection.id
        )
    })?;
    let workflow_id = Uuid::parse_str(&projection.workflow_id).with_context(|| {
        format!(
            "archive projection carried an unparseable workflow_id `{}`",
            projection.workflow_id
        )
    })?;
    let ctx_envelope = context_archive_payload(scope_snapshot)?;
    let log_uris = derive_log_uris(projection, workflow_id, workflow_instance_id);
    let runtime_params = derive_runtime_params(projection, shipped_at);
    repository
        .terminal_archive_matches(&ArchiveTerminalWorkflowInput {
            projection,
            ctx_envelope,
            runtime_params,
            log_uris,
            archived_at: shipped_at.unwrap_or_else(Utc::now),
        })
        .await
        .context("verify exact linked terminal archive")
}
/// Persist an archive enriched by an already sealed selected-role snapshot.
/// Redis archive evidence and cleanup remain owned by the role adapter.
pub async fn persist_compaction_projection_with_selected_scope(
    repository: &WriterRepositoryBundle,
    projection: &ap::ArchiveProjection,
    shipped_at: Option<DateTime<Utc>>,
    scope_snapshot: &CompactionContextSnapshot,
) -> Result<()> {
    persist_compaction_projection_inner(
        repository,
        projection,
        shipped_at,
        None,
        Some(scope_snapshot),
    )
    .await
}

async fn persist_compaction_projection_inner(
    repository: &WriterRepositoryBundle,
    projection: &ap::ArchiveProjection,
    shipped_at: Option<DateTime<Utc>>,
    nats: Option<&NatsClient>,
    scope_snapshot: Option<&CompactionContextSnapshot>,
) -> Result<()> {
    let wi_id = Uuid::parse_str(&projection.id).with_context(|| {
        format!(
            "archive projection carried an unparseable id `{}`",
            projection.id
        )
    })?;
    let workflow_id = Uuid::parse_str(&projection.workflow_id).with_context(|| {
        format!(
            "archive projection carried an unparseable workflow_id `{}`",
            projection.workflow_id
        )
    })?;
    let ctx_envelope_json = scope_snapshot
        .map(context_archive_payload)
        .transpose()?
        .unwrap_or(serde_json::Value::Null);
    let log_uris_json = derive_log_uris(projection, workflow_id, wi_id);
    let runtime_params_json = derive_runtime_params(projection, shipped_at);

    repository
        .archive_terminal_workflow(ArchiveTerminalWorkflowInput {
            projection,
            ctx_envelope: ctx_envelope_json,
            runtime_params: runtime_params_json,
            log_uris: log_uris_json,
            archived_at: shipped_at.unwrap_or_else(Utc::now),
        })
        .await
        .context("persist the linked terminal archive")?;
    if let (Some(client), Some(snapshot)) = (nats, scope_snapshot) {
        open_nats_scope_store(client)
            .await?
            .mark_archive_committed(&snapshot.run.owner, &snapshot.run.digest)
            .await
            .context("record committed run-owned tickr-ctx scope archive")?;
    }

    if let Some(nats_client) = nats {
        let cleaner =
            crate::signal_captures_cleanup::NatsSignalCaptureScopeCleaner::new(nats_client.clone());
        match crate::signal_captures_cleanup::on_workflow_terminal(repository, &cleaner, wi_id)
            .await
        {
            Ok(touched) if !touched.is_empty() => {
                println!(
                    "signal_captures cleanup: marked {} row(s) terminal for run {}",
                    touched.len(),
                    wi_id
                );
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!(
                    "signal_captures cleanup: failed for run {}: {} (sweep will retry)",
                    wi_id, error
                );
            }
        }
    }
    Ok(())
}

/// Seal the run-owned scope and copy the complete signal-owned Context evidence
/// through the formation-selected reader.
pub async fn seal_ctx_scope(
    repository: &WriterRepositoryBundle,
    reader: &dyn CompactionScopeSnapshotReader,
    projection: &ap::ArchiveProjection,
) -> Result<CompactionContextSnapshot> {
    reader.snapshot(repository, projection).await
}

#[derive(Debug)]
struct ContextScopeIdentities {
    run: Uuid,
    trigger: Option<Uuid>,
    gates: BTreeSet<Uuid>,
}

fn context_scope_identities(projection: &ap::ArchiveProjection) -> Result<ContextScopeIdentities> {
    let run = workflow_instance_id(projection)?;
    let trigger = projection
        .triggered_by
        .as_ref()
        .and_then(|provenance| provenance.signal_id.as_deref())
        .filter(|identity| !identity.is_empty())
        .map(|identity| {
            Uuid::parse_str(identity)
                .with_context(|| format!("originating trigger has invalid signal id `{identity}`"))
        })
        .transpose()?
        .filter(|identity| !identity.is_nil());
    let mut gates = BTreeSet::new();
    if let Some(graph) = projection
        .runnable
        .as_ref()
        .and_then(|runnable| runnable.graph.as_ref())
    {
        for gate in graph.edges.iter().flat_map(|edge| &edge.gates) {
            let Some(rp::gate_runtime_state::State::Satisfied(satisfied)) =
                gate.state.as_ref().and_then(|state| state.state.as_ref())
            else {
                continue;
            };
            let identity = Uuid::parse_str(&satisfied.signal_id).with_context(|| {
                format!(
                    "satisfied gate has invalid signal id `{}`",
                    satisfied.signal_id
                )
            })?;
            if !identity.is_nil() {
                gates.insert(identity);
            }
        }
    }
    Ok(ContextScopeIdentities {
        run,
        trigger,
        gates,
    })
}

fn required_scope_snapshot(
    outcome: ScopeSnapshotOutcome,
    identity: &str,
) -> Result<CompactionScopeSnapshot> {
    match outcome {
        ScopeSnapshotOutcome::Committed(snapshot) | ScopeSnapshotOutcome::Idempotent(snapshot) => {
            common_snapshot(snapshot, identity)
        }
        ScopeSnapshotOutcome::Missing => Err(anyhow!("tickr-ctx scope is missing: `{identity}`")),
        ScopeSnapshotOutcome::Bound(bound) => Err(anyhow!(
            "tickr-ctx scope `{identity}` exceeded a bound: {bound:?}"
        )),
        ScopeSnapshotOutcome::Quarantined { diagnostic, .. } => Err(anyhow!(
            "tickr-ctx scope `{identity}` is quarantined: {diagnostic}"
        )),
    }
}

async fn required_nats_signal_scope(
    store: &NatsScopeStore,
    identity: Uuid,
) -> Result<CompactionContextGroup> {
    let owner = tickr_ctx::scope::sanitize_segment(&identity.to_string());
    let entries = store
        .read(&owner)
        .await?
        .ok_or_else(|| anyhow!("signal-owned tickr-ctx scope is missing: `{identity}`"))?;
    let snapshot = nats_snapshot(snapshot_from_entries(&owner, entries)?);
    Ok(CompactionContextGroup {
        identity: identity.to_string(),
        snapshot: Some(snapshot),
    })
}

async fn required_role_signal_scope(
    store: &dyn ScopeStore,
    identity: Uuid,
) -> Result<CompactionContextGroup> {
    let snapshot = match store
        .read_tickr_ctx_scope(identity, Utc::now())
        .await
        .map_err(|error| anyhow!("read selected ScopeStore: {error}"))?
    {
        ScopeReadOutcome::Present(values) => {
            let owner = tickr_ctx::scope::sanitize_segment(&identity.to_string());
            let entries = values
                .into_iter()
                .map(|value| NatsScopeEntry {
                    key: value.key,
                    envelope: value.envelope,
                })
                .collect();
            let mut snapshot = nats_snapshot(snapshot_from_entries(&owner, entries)?);
            snapshot.scope_id = Some(identity);
            snapshot
        }
        ScopeReadOutcome::Archived(snapshot) => common_snapshot(snapshot, &identity.to_string())?,
        ScopeReadOutcome::Missing => {
            return Err(anyhow!(
                "signal-owned tickr-ctx scope is missing: `{identity}`"
            ));
        }
        ScopeReadOutcome::Bound(bound) => {
            return Err(anyhow!(
                "signal-owned tickr-ctx scope `{identity}` exceeded a bound: {bound:?}"
            ));
        }
        ScopeReadOutcome::Quarantined { diagnostic, .. } => {
            return Err(anyhow!(
                "signal-owned tickr-ctx scope `{identity}` is quarantined: {diagnostic}"
            ));
        }
    };
    Ok(CompactionContextGroup {
        identity: identity.to_string(),
        snapshot: Some(snapshot),
    })
}

fn build_context_snapshot(
    run: CompactionScopeSnapshot,
    trigger: Option<CompactionContextGroup>,
    gates: BTreeMap<String, CompactionContextGroup>,
) -> Result<CompactionContextSnapshot> {
    let mut snapshot = CompactionContextSnapshot {
        run,
        trigger,
        gates,
        digest: String::new(),
    };
    snapshot.digest = context_archive_bundle_digest(&context_archive_bundle(&snapshot)?)
        .context("digest complete Context archive bundle")?;
    Ok(snapshot)
}

fn context_snapshot_from_archive(
    projection: &ap::ArchiveProjection,
    run_scope_id: Option<Uuid>,
    expected_run_digest: &str,
    envelope: &serde_json::Value,
) -> Result<CompactionContextSnapshot> {
    let identities = context_scope_identities(projection)?;
    let DecodedContextArchive::Bundle(bundle) =
        decode_context_archive(envelope).context("decode committed Context archive bundle")?
    else {
        return Err(anyhow!(
            "committed Context archive is legacy and cannot prove complete signal evidence"
        ));
    };
    if bundle.run.identity != identities.run.to_string() {
        return Err(anyhow!("committed Context archive run identity changed"));
    }
    let mut run = archived_group_snapshot(&bundle.run, run_scope_id)?
        .ok_or_else(|| anyhow!("committed Context archive has no available run group"))?;
    if run.digest != expected_run_digest {
        return Err(anyhow!(
            "committed Context archive run digest does not match its cleaned snapshot"
        ));
    }
    run.scope_id = run_scope_id;

    let expected_trigger = identities.trigger.map(|identity| identity.to_string());
    if bundle.trigger.as_ref().map(|group| group.identity.as_str()) != expected_trigger.as_deref() {
        return Err(anyhow!(
            "committed Context archive trigger identity changed"
        ));
    }
    let trigger = bundle
        .trigger
        .as_ref()
        .map(|group| -> Result<CompactionContextGroup> {
            let snapshot = archived_group_snapshot(group, Uuid::parse_str(&group.identity).ok())?
                .ok_or_else(|| {
                anyhow!("committed Context archive trigger group is not retained")
            })?;
            Ok(CompactionContextGroup {
                identity: group.identity.clone(),
                snapshot: Some(snapshot),
            })
        })
        .transpose()?;
    let expected_gates = identities
        .gates
        .iter()
        .map(Uuid::to_string)
        .collect::<BTreeSet<_>>();
    if bundle.gates.keys().cloned().collect::<BTreeSet<_>>() != expected_gates {
        return Err(anyhow!("committed Context archive gate identities changed"));
    }
    let gates = bundle
        .gates
        .iter()
        .map(|(identity, group)| {
            let snapshot = archived_group_snapshot(group, Uuid::parse_str(identity).ok())?
                .ok_or_else(|| {
                    anyhow!("committed Context archive gate `{identity}` is not retained")
                })?;
            Ok((
                identity.clone(),
                CompactionContextGroup {
                    identity: identity.clone(),
                    snapshot: Some(snapshot),
                },
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    build_context_snapshot(run, trigger, gates)
}

fn archived_group_snapshot(
    group: &ContextArchiveGroup,
    scope_id: Option<Uuid>,
) -> Result<Option<CompactionScopeSnapshot>> {
    if group.availability == tickr_migrations::context_archive::ContextAvailability::NotRetained {
        return Ok(None);
    }
    let entries = group
        .entries
        .iter()
        .map(|entry| NatsScopeEntry {
            key: entry.key.clone(),
            envelope: entry.envelope_bytes.clone(),
        })
        .collect();
    let mut snapshot = nats_snapshot(snapshot_from_entries(&group.identity, entries)?);
    snapshot.scope_id = scope_id;
    Ok(Some(snapshot))
}

pub async fn cleanup_ctx_scope(nats: &NatsClient, run_id: &str) -> Result<()> {
    open_nats_scope_store(nats)
        .await?
        .cleanup_archived(&tickr_ctx::scope::sanitize_segment(run_id))
        .await
        .context("clean archived fresh all-NATS ScopeStore")
}

async fn open_nats_scope_store(nats: &NatsClient) -> Result<NatsScopeStore> {
    let namespace = ctx_namespace();
    let bucket = tickr_ctx::scope::bucket_for_namespace(&namespace);
    let kv = jetstream::new(nats.clone())
        .get_key_value(&bucket)
        .await
        .with_context(|| format!("open admitted ScopeStore bucket {bucket}"))?;
    NatsScopeStore::new(kv, &namespace).context("open fresh all-NATS ScopeStore")
}

pub(crate) async fn open_nats_scope_reader(
    nats: &NatsClient,
) -> Result<NatsCompactionScopeSnapshotReader> {
    Ok(NatsCompactionScopeSnapshotReader {
        store: open_nats_scope_store(nats).await?,
    })
}

/// Encode one already sealed complete Context snapshot for immutable archive storage.
pub fn context_archive_payload(snapshot: &CompactionContextSnapshot) -> Result<serde_json::Value> {
    let bundle = context_archive_bundle(snapshot)?;
    let digest =
        context_archive_bundle_digest(&bundle).context("digest complete Context archive bundle")?;
    if digest != snapshot.digest {
        return Err(anyhow!(
            "immutable Context archive bundle digest changed after sealing"
        ));
    }
    encode_context_archive_bundle(&bundle).context("encode complete Context archive bundle")
}

fn context_archive_bundle(snapshot: &CompactionContextSnapshot) -> Result<ContextArchiveBundle> {
    let run = archive_group(&snapshot.run.owner, Some(&snapshot.run))?;
    let trigger = snapshot
        .trigger
        .as_ref()
        .map(|group| archive_group(&group.identity, group.snapshot.as_ref()))
        .transpose()?;
    let gates = snapshot
        .gates
        .iter()
        .map(|(identity, group)| {
            archive_group(identity, group.snapshot.as_ref())
                .map(|archive| (identity.clone(), archive))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    Ok(ContextArchiveBundle {
        run,
        trigger,
        gates,
    })
}

fn archive_group(
    identity: &str,
    snapshot: Option<&CompactionScopeSnapshot>,
) -> Result<ContextArchiveGroup> {
    let Some(snapshot) = snapshot else {
        return Ok(ContextArchiveGroup::not_retained(identity));
    };
    let entries = snapshot
        .entries
        .iter()
        .map(|entry| {
            Ok(ContextArchiveEntry {
                key: entry.key.clone(),
                envelope: serde_json::from_slice(&entry.envelope)
                    .context("decode validated tickr-ctx envelope for archive response")?,
                envelope_bytes: entry.envelope.clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ContextArchiveGroup::available(
        identity,
        snapshot.digest.clone(),
        entries,
    ))
}

fn workflow_instance_id(projection: &ap::ArchiveProjection) -> Result<Uuid> {
    Uuid::parse_str(&projection.id).with_context(|| {
        format!(
            "archive projection carried an unparseable id `{}`",
            projection.id
        )
    })
}

fn nats_snapshot(snapshot: NatsScopeSnapshot) -> CompactionScopeSnapshot {
    CompactionScopeSnapshot {
        scope_id: None,
        owner: snapshot.owner,
        entries: snapshot
            .entries
            .into_iter()
            .map(|entry| CompactionScopeEntry {
                key: entry.key,
                envelope: entry.envelope,
            })
            .collect(),
        bytes: snapshot.bytes,
        digest: snapshot.digest,
        value_bytes: snapshot.value_bytes,
    }
}

fn common_snapshot(
    snapshot: TickrCtxScopeSnapshot,
    owner: &str,
) -> Result<CompactionScopeSnapshot> {
    let entries = decode_tickr_ctx_scope_snapshot(&snapshot)?
        .into_iter()
        .map(|(key, envelope)| CompactionScopeEntry { key, envelope })
        .collect();
    Ok(CompactionScopeSnapshot {
        scope_id: Some(snapshot.scope_id),
        owner: tickr_ctx::scope::sanitize_segment(owner),
        entries,
        bytes: snapshot.bytes,
        digest: snapshot.digest,
        value_bytes: snapshot.value_bytes,
    })
}

fn ctx_namespace() -> String {
    std::env::var("TICKR_NS").unwrap_or_else(|_| "default".to_owned())
}

/// Derive the S3-uri map `{task_instance_id -> s3://<bucket>/task_logs/...}`
/// for every archived task-instance row. The row carries the task-instance id;
/// the workflow/instance ids come from the projection itself (the rows nest
/// under the instance). Path scheme mirrors the `log_uploader`'s so consumers
/// can find the gzip blob it wrote.
fn derive_log_uris(
    projection: &ap::ArchiveProjection,
    workflow_id: Uuid,
    workflow_instance_id: Uuid,
) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for ti in &projection.task_instances {
        let uri = format!(
            "s3://{}/task_logs/{}/{}/{}.gz",
            LOG_STORAGE_BUCKET, workflow_id, workflow_instance_id, ti.id
        );
        map.insert(ti.id.clone(), serde_json::Value::String(uri));
    }
    serde_json::Value::Object(map)
}

/// Derive workflow-level runtime params from the projection.
///
/// Intentionally narrow — the workflow-update story is unsettled, so the set of
/// "trigger-derived" fields may grow. Captures what's stable today: workflow_id,
/// instance name, scheduled_at, and the published ship time.
fn derive_runtime_params(
    projection: &ap::ArchiveProjection,
    shipped_at: Option<DateTime<Utc>>,
) -> serde_json::Value {
    serde_json::json!({
        "workflow_id": projection.workflow_id,
        "workflow_instance_name": projection.name,
        "scheduled_at": projection.scheduled_at,
        "shipped_at": shipped_at.map(|t| t.to_rfc3339()),
    })
}

/// Build the `COMPACTION_ACK` reply for a durably staged payload. Echoes the
/// envelope's opaque correlation verbatim; the correlation is never persisted. The conductor sends
/// this back over the relay once the payload is in the NATS work queue; the
/// server's `CompactionManager` consumes it.
pub fn build_ack(workflow_instance_id: &str, correlation: &str) -> ConductorRelayMessage {
    let bytes = tickr_proto::codec::compaction::encode_ack(
        workflow_instance_id.to_string(),
        correlation.to_string(),
    );
    ConductorRelayMessage {
        entity_type: EntityType::CompactionAck as i32,
        payload: bytes,
        // Coordinator stamps the tenant from connection state (handshake), so an
        // individual outbound envelope carries no tenant of its own.
        tenant_id: None,
        tenant_slug: None,
    }
}
