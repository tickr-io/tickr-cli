//! Formation-selected, read-only tickr-ctx projection for the instance Context
//! tab. Live readers expose only scope lookup; archive decoding is strict and
//! preserves the distinction between available-empty and not-retained evidence.

use std::collections::BTreeSet;

use async_nats::jetstream;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tickr_ctx::envelope::{Envelope, Producer};
use tickr_ctx::nats_scope::{NatsScopeError, NatsScopeStore};
use tickr_ctx::scope::sanitize_segment;
use tickr_migrations::context_archive::{
    decode_context_archive, ContextArchiveEntry, ContextArchiveGroup, DecodedContextArchive,
};
use tickr_migrations::scope_repository::{
    decode_tickr_ctx_scope_snapshot, ScopeReadOutcome, ScopeReader, ScopeReaderError,
    ScopeReaderErrorKind, ScopeReaderFuture, StoredScopeValue,
};
use utoipa::ToSchema;
use uuid::Uuid;

pub fn ctx_namespace() -> String {
    std::env::var("TICKR_NS").unwrap_or_else(|_| "default".to_owned())
}

#[derive(Debug, Error)]
pub enum CtxReadError {
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("corrupt stored value: {0}")]
    CorruptStoredValue(String),
}

impl From<ScopeReaderError> for CtxReadError {
    fn from(error: ScopeReaderError) -> Self {
        match error.kind() {
            ScopeReaderErrorKind::Unavailable => Self::Unavailable(error.to_string()),
            ScopeReaderErrorKind::CorruptStoredValue => Self::CorruptStoredValue(error.to_string()),
        }
    }
}

#[derive(Clone)]
pub struct NatsScopeReader {
    client: async_nats::Client,
}

impl NatsScopeReader {
    pub fn new(client: async_nats::Client) -> Self {
        Self { client }
    }
}

impl ScopeReader for NatsScopeReader {
    fn read_tickr_ctx_scope(
        &self,
        scope_id: Uuid,
        _now: chrono::DateTime<Utc>,
    ) -> ScopeReaderFuture<'_> {
        Box::pin(async move {
            let bucket = tickr_ctx::scope::bucket_for_namespace(&ctx_namespace());
            let kv = jetstream::new(self.client.clone())
                .get_key_value(&bucket)
                .await
                .map_err(|error| ScopeReaderError::unavailable(error.to_string()))?;
            let store = NatsScopeStore::new(kv, &ctx_namespace())
                .map_err(|error| ScopeReaderError::unavailable(error.to_string()))?;
            let owner = sanitize_segment(&scope_id.to_string());
            let entries = store.read(&owner).await.map_err(map_nats_error)?;
            Ok(match entries {
                Some(entries) => ScopeReadOutcome::Present(
                    entries
                        .into_iter()
                        .map(|entry| StoredScopeValue {
                            key: entry.key,
                            value_identity: String::new(),
                            envelope: entry.envelope,
                            created_at: Utc::now(),
                            updated_at: Utc::now(),
                        })
                        .collect(),
                ),
                None => ScopeReadOutcome::Missing,
            })
        })
    }
}

fn map_nats_error(error: NatsScopeError) -> ScopeReaderError {
    match error {
        NatsScopeError::Corrupt(_) => ScopeReaderError::corrupt_stored_value(error.to_string()),
        _ => ScopeReaderError::unavailable(error.to_string()),
    }
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq)]
#[schema(as = CtxEntry)]
pub struct CtxEntryView {
    pub name: String,
    pub kind: String,
    pub value: Option<serde_json::Value>,
    pub secret: bool,
    pub present: bool,
    pub producer: String,
    pub created_at: String,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq)]
pub struct CtxScopeView {
    pub availability: String,
    pub complete: bool,
    pub entries: Vec<CtxEntryView>,
}

impl CtxScopeView {
    fn available(entries: Vec<CtxEntryView>) -> Self {
        Self {
            availability: "available".to_owned(),
            complete: true,
            entries,
        }
    }

    fn not_retained() -> Self {
        Self {
            availability: "not_retained".to_owned(),
            complete: false,
            entries: Vec::new(),
        }
    }
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq)]
pub struct CtxGateScopeView {
    pub signal_id: String,
    pub signal_code: String,
    pub availability: String,
    pub complete: bool,
    pub entries: Vec<CtxEntryView>,
}

impl CtxGateScopeView {
    fn from_scope(signal_id: String, scope: CtxScopeView) -> Self {
        Self {
            signal_code: super::dto::operator_code_for("SG", &signal_id),
            signal_id,
            availability: scope.availability,
            complete: scope.complete,
            entries: scope.entries,
        }
    }
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq)]
#[schema(as = InstanceContext)]
pub struct InstanceContextResponse {
    pub storage: String,
    pub run: CtxScopeView,
    pub trigger: CtxScopeView,
    pub gates: Vec<CtxGateScopeView>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InstanceContextGroups {
    pub run: CtxScopeView,
    pub trigger: CtxScopeView,
    pub gates: Vec<CtxGateScopeView>,
}

pub async fn read_live_context(
    reader: &dyn ScopeReader,
    run_id: Uuid,
    trigger_signal_id: Option<Uuid>,
    gate_signal_ids: &[Uuid],
) -> Result<InstanceContextGroups, CtxReadError> {
    let run = read_live_group(reader, run_id).await?;
    let trigger = match trigger_signal_id {
        Some(identity) => read_live_group(reader, identity).await?,
        None => CtxScopeView::not_retained(),
    };
    let mut gates = Vec::with_capacity(gate_signal_ids.len());
    for identity in gate_signal_ids {
        gates.push(CtxGateScopeView::from_scope(
            identity.to_string(),
            read_live_group(reader, *identity).await?,
        ));
    }
    Ok(InstanceContextGroups {
        run,
        trigger,
        gates,
    })
}

async fn read_live_group(
    reader: &dyn ScopeReader,
    identity: Uuid,
) -> Result<CtxScopeView, CtxReadError> {
    match reader.read_tickr_ctx_scope(identity, Utc::now()).await? {
        ScopeReadOutcome::Present(values) => {
            let entries = values
                .into_iter()
                .map(|value| (value.key, value.envelope))
                .collect::<Vec<_>>();
            Ok(CtxScopeView::available(entries_to_views(
                &identity.to_string(),
                entries,
            )?))
        }
        ScopeReadOutcome::Archived(snapshot) => {
            let entries = decode_tickr_ctx_scope_snapshot(&snapshot)
                .map_err(|error| CtxReadError::CorruptStoredValue(error.to_string()))?;
            Ok(CtxScopeView::available(entries_to_views(
                &identity.to_string(),
                entries,
            )?))
        }
        ScopeReadOutcome::Missing => Err(CtxReadError::Unavailable(format!(
            "required live scope `{identity}` is missing"
        ))),
        ScopeReadOutcome::Bound(bound) => Err(CtxReadError::CorruptStoredValue(format!(
            "scope `{identity}` exceeded a verified bound: {bound:?}"
        ))),
        ScopeReadOutcome::Quarantined { diagnostic, .. } => {
            Err(CtxReadError::CorruptStoredValue(diagnostic))
        }
    }
}

pub fn read_archived_context(
    enrichment: Option<&serde_json::Value>,
    run_id: &str,
    trigger_signal_id: Option<&str>,
    gate_signal_ids: &[String],
) -> Result<InstanceContextGroups, CtxReadError> {
    let not_retained = || InstanceContextGroups {
        run: CtxScopeView::not_retained(),
        trigger: CtxScopeView::not_retained(),
        gates: gate_signal_ids
            .iter()
            .cloned()
            .map(|identity| CtxGateScopeView::from_scope(identity, CtxScopeView::not_retained()))
            .collect(),
    };
    let Some(enrichment) = enrichment.filter(|value| !value.is_null()) else {
        return Ok(not_retained());
    };
    match decode_context_archive(enrichment)
        .map_err(|error| CtxReadError::CorruptStoredValue(error.to_string()))?
    {
        DecodedContextArchive::LegacyRun(entries) => Ok(InstanceContextGroups {
            run: archive_entries_to_scope(run_id, &entries)?,
            trigger: CtxScopeView::not_retained(),
            gates: gate_signal_ids
                .iter()
                .cloned()
                .map(|identity| {
                    CtxGateScopeView::from_scope(identity, CtxScopeView::not_retained())
                })
                .collect(),
        }),
        DecodedContextArchive::Bundle(bundle) => {
            if bundle.run.identity != run_id {
                return Err(CtxReadError::CorruptStoredValue(
                    "Context archive run identity disagrees with the Workflow instance".to_owned(),
                ));
            }
            if bundle.trigger.as_ref().map(|group| group.identity.as_str()) != trigger_signal_id {
                return Err(CtxReadError::CorruptStoredValue(
                    "Context archive trigger identity disagrees with the Workflow instance"
                        .to_owned(),
                ));
            }
            let expected_gates = gate_signal_ids.iter().cloned().collect::<BTreeSet<_>>();
            if bundle.gates.keys().cloned().collect::<BTreeSet<_>>() != expected_gates {
                return Err(CtxReadError::CorruptStoredValue(
                    "Context archive gate identities disagree with the Workflow instance"
                        .to_owned(),
                ));
            }
            let run = archive_group_to_scope(&bundle.run)?;
            let trigger = match bundle.trigger {
                Some(group) => archive_group_to_scope(&group)?,
                None => CtxScopeView::not_retained(),
            };
            let gates = gate_signal_ids
                .iter()
                .map(|identity| {
                    bundle
                        .gates
                        .get(identity)
                        .ok_or_else(|| {
                            CtxReadError::CorruptStoredValue(format!(
                                "Context archive omits gate `{identity}`"
                            ))
                        })
                        .and_then(archive_group_to_scope)
                        .map(|scope| CtxGateScopeView::from_scope(identity.clone(), scope))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(InstanceContextGroups {
                run,
                trigger,
                gates,
            })
        }
    }
}

fn archive_group_to_scope(group: &ContextArchiveGroup) -> Result<CtxScopeView, CtxReadError> {
    if group.availability == tickr_migrations::context_archive::ContextAvailability::NotRetained {
        return Ok(CtxScopeView::not_retained());
    }
    archive_entries_to_scope(&group.identity, &group.entries)
}

fn archive_entries_to_scope(
    identity: &str,
    entries: &[ContextArchiveEntry],
) -> Result<CtxScopeView, CtxReadError> {
    Ok(CtxScopeView::available(entries_to_views(
        identity,
        entries
            .iter()
            .map(|entry| (entry.key.clone(), entry.envelope_bytes.clone()))
            .collect(),
    )?))
}

fn entries_to_views(
    identity: &str,
    entries: Vec<(String, Vec<u8>)>,
) -> Result<Vec<CtxEntryView>, CtxReadError> {
    let prefix = format!("{}/", sanitize_segment(identity));
    let mut views = Vec::with_capacity(entries.len());
    for (key, bytes) in entries {
        let name = key.strip_prefix(&prefix).ok_or_else(|| {
            CtxReadError::CorruptStoredValue(format!(
                "scope `{identity}` contains foreign key `{key}`"
            ))
        })?;
        let envelope = serde_json::from_slice::<Envelope>(&bytes).map_err(|error| {
            CtxReadError::CorruptStoredValue(format!(
                "scope `{identity}` key `{key}` has invalid envelope: {error}"
            ))
        })?;
        views.push(entry_view(name, &envelope));
    }
    views.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(views)
}

fn producer_summary(producer: &Producer) -> String {
    match producer {
        Producer::Task { task_name, task_id } => {
            if task_name.is_empty() {
                format!("task {task_id}")
            } else {
                format!("task {task_name}")
            }
        }
        Producer::Signal { signal_id, source } => format!(
            "signal SG-{} ({signal_id}) ({source:?})",
            tickr_proto::operator_code(signal_id)
        ),
        Producer::System { component } => format!("system {component}"),
    }
}

fn entry_view(name: &str, envelope: &Envelope) -> CtxEntryView {
    CtxEntryView {
        name: name.to_owned(),
        kind: envelope.kind.clone(),
        value: if envelope.secret || !envelope.present {
            None
        } else {
            Some(envelope.value.clone())
        },
        secret: envelope.secret,
        present: envelope.present,
        producer: producer_summary(&envelope.producer),
        created_at: envelope.created_at.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tickr_migrations::context_archive::{encode_context_archive_bundle, ContextArchiveBundle};
    use tickr_migrations::scope_repository::tickr_ctx_scope_snapshot_digest;

    const RUN: &str = "11111111-2222-3333-4444-555555555555";
    const TRIGGER: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    const GATE: &str = "99999999-8888-7777-6666-555555555555";

    fn envelope(value: serde_json::Value, secret: bool) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "v": 2,
            "type": "string",
            "value": value,
            "secret": secret,
            "producer": { "kind": "task", "task_id": "t1", "task_name": "extract" },
            "created_at": "2026-06-12T10:00:00Z",
            "sha256": "deadbeef"
        }))
        .unwrap()
    }

    fn group(identity: &str, name: &str, value: &str) -> ContextArchiveGroup {
        let bytes = envelope(value.into(), false);
        let entry = ContextArchiveEntry {
            key: format!("{identity}/{name}"),
            envelope: serde_json::from_slice(&bytes).unwrap(),
            envelope_bytes: bytes,
        };
        let digest = tickr_ctx_scope_snapshot_digest([(
            entry.key.as_str(),
            entry.envelope_bytes.as_slice(),
        )]);
        ContextArchiveGroup::available(identity, digest, vec![entry])
    }

    #[test]
    fn strict_archive_read_preserves_all_groupings() {
        let mut gates = std::collections::BTreeMap::new();
        gates.insert(GATE.to_owned(), group(GATE, "approval", "yes"));
        let bundle = ContextArchiveBundle {
            run: group(RUN, "digest", "sha:1"),
            trigger: Some(group(TRIGGER, "user", "alice")),
            gates,
        };
        let encoded = encode_context_archive_bundle(&bundle).unwrap();
        let groups =
            read_archived_context(Some(&encoded), RUN, Some(TRIGGER), &[GATE.to_owned()]).unwrap();
        assert_eq!(groups.run.entries[0].name, "digest");
        assert_eq!(groups.trigger.entries[0].name, "user");
        assert_eq!(groups.gates[0].entries[0].name, "approval");
    }

    #[test]
    fn legacy_and_absent_enrichment_report_not_retained_without_fabricating_empty() {
        let legacy = serde_json::json!([]);
        let legacy =
            read_archived_context(Some(&legacy), RUN, Some(TRIGGER), &[GATE.to_owned()]).unwrap();
        assert_eq!(legacy.run.availability, "available");
        assert!(legacy.run.entries.is_empty());
        assert_eq!(legacy.trigger.availability, "not_retained");
        assert_eq!(legacy.gates[0].availability, "not_retained");

        let absent = read_archived_context(None, RUN, Some(TRIGGER), &[GATE.to_owned()]).unwrap();
        assert_eq!(absent.run.availability, "not_retained");
        assert_eq!(absent.trigger.availability, "not_retained");
    }

    #[test]
    fn invalid_envelope_is_corrupt_stored_value_and_secrets_are_masked() {
        let invalid = entries_to_views(RUN, vec![(format!("{RUN}/bad"), b"{}".to_vec())]);
        assert!(matches!(invalid, Err(CtxReadError::CorruptStoredValue(_))));

        let views = entries_to_views(
            RUN,
            vec![(format!("{RUN}/token"), envelope("secret".into(), true))],
        )
        .unwrap();
        assert!(views[0].secret);
        assert_eq!(views[0].value, None);
    }

    struct LiveReader {
        available: Uuid,
    }

    impl ScopeReader for LiveReader {
        fn read_tickr_ctx_scope(
            &self,
            scope_id: Uuid,
            _now: chrono::DateTime<Utc>,
        ) -> tickr_migrations::scope_repository::ScopeReaderFuture<'_> {
            let outcome = if scope_id == self.available {
                ScopeReadOutcome::Present(Vec::new())
            } else {
                ScopeReadOutcome::Missing
            };
            Box::pin(async move { Ok(outcome) })
        }
    }

    #[tokio::test]
    async fn live_empty_is_available_but_missing_projected_evidence_is_unavailable() {
        let run_id = Uuid::parse_str(RUN).unwrap();
        let trigger_id = Uuid::parse_str(TRIGGER).unwrap();
        let gate_id = Uuid::parse_str(GATE).unwrap();
        let reader = LiveReader { available: run_id };

        let empty = read_live_context(&reader, run_id, None, &[]).await.unwrap();
        assert_eq!(empty.run.availability, "available");
        assert!(empty.run.entries.is_empty());
        assert_eq!(empty.trigger.availability, "not_retained");

        assert!(matches!(
            read_live_context(&reader, run_id, Some(trigger_id), &[]).await,
            Err(CtxReadError::Unavailable(_))
        ));
        assert!(matches!(
            read_live_context(&reader, run_id, None, &[gate_id]).await,
            Err(CtxReadError::Unavailable(_))
        ));
    }
}
