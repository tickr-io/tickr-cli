//! Implementation of relay service for conductor

use crate::config::ControlPlaneRelayConfig;
use crate::lifecycle_work::{LifecyclePipeline, LifecycleWakeups};
use crate::proto::conductor_relay_service_client::ConductorRelayServiceClient;
use crate::proto::{
    relay_domain_result, ConductorRelayMessage, EntityType, GuestAdmission, RelayAccepted,
    RelayDelivery, RelayHandshake, RelaySettlement, RelaySettlementState,
};
use crate::relay::dispatch_gates::DispatchGatesClient;
use crate::signal_applied_notifier::SignalAppliedNotifier;
use crate::system_tasks::build_ack;
use crate::system_tasks::compaction_drain::{
    observe_compaction_boundary, AllNatsCompactionStaging, CompactionBoundary,
};
use anyhow::{Context, Result};
use async_nats::jetstream;
use async_nats::HeaderMap;
use async_stream;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{hash_map::Entry, BTreeMap, Bound, HashMap};
use std::error::Error as StdError;
use std::future::Future;
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::Duration;
use tickr_migrations::scope_repository::ScopeStore;
use tickr_proto::codec::compaction::decode_envelope;
use tickr_proto::coord::all_nats::{
    ElectionDecision, TaskPickupRecord, FORMATION_IDENTITY_BUCKET,
    TASK_PICKUP_ACTIVE_BOOTSTRAP_KEY, TASK_PICKUP_ACTIVE_BUCKET, TASK_PICKUP_BUCKET,
    TASK_PICKUP_CLOCK_KEY,
};
use tickr_proto::coord::{
    CompactionStaging, TaskCancellationAckConsumer, TaskCancellationAckDelivery,
    TaskCancellationFuture, TaskCancellationPublisher, TaskDispatchFuture, TaskDispatchPublisher,
    TaskEventConsumer, TaskEventDelivery, TaskEventFuture, TaskEventWriter, LIVENESS_BUCKET,
    LIVENESS_MARKER_CONSUMER, LIVENESS_MARKER_TTL, TASK_CANCEL_ACK_CONSUMER,
    TASK_CANCEL_ACK_STREAM, TASK_CANCEL_ACK_SUBJECT, TASK_CANCEL_STREAM, TASK_CANCEL_SUBJECT,
    TASK_DISPATCH_STREAM, TASK_DISPATCH_SUBJECT, TASK_EVENT_CONSUMER, TASK_EVENT_STREAM,
    TASK_EVENT_SUBJECT,
};
use tickr_proto::patch as pp;
use tickr_proto::signal as sp;
use tickr_proto::task as tc;
use tickr_proto::tickr_api as api;
use tickr_proto::workflow as wf;
use tickr_proto::TenantId;
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, ClientTlsConfig};
use tonic::{Code, Request, Status, Streaming};
use uuid::Uuid;

const RELAY_ADMITTED_METADATA: &str = "x-tickr-relay-admitted";

// Global channel for sending relay messages
static RELAY_TX: LazyLock<Arc<Mutex<Option<mpsc::Sender<ConductorRelayMessage>>>>> =
    LazyLock::new(|| Arc::new(Mutex::new(None)));
static LOOP_CONTROL_PENDING: LazyLock<
    StdMutex<HashMap<Uuid, oneshot::Sender<api::ApiCommandResponse>>>,
> = LazyLock::new(|| StdMutex::new(HashMap::new()));

/// Prevent a durable completion-enrichment fault from hot-looping its
/// TaskEvent while preserving fail-closed redelivery.
const LOOP_CONTROL_RESPONSE_TIMEOUT: Duration = Duration::from_secs(4);
const ENRICHMENT_RETRY_DELAY: Duration = Duration::from_secs(5);
pub const SIGNAL_SOURCE_ADAPTER: &str = "signal";
pub const TASK_EVENT_SOURCE_ADAPTER: &str = "task-event";
pub const GATE_OUTCOME_SOURCE_ADAPTER: &str = "gate-outcome";
pub const PATCH_REQUEST_SOURCE_ADAPTER: &str = "patch-request";
pub const COMPACTION_ACK_SOURCE_ADAPTER: &str = "compaction-ack";

const TASK_DISPATCH_SOURCE_ADAPTER: &str = "task-dispatch";
const TASK_CANCELLATION_SOURCE_ADAPTER: &str = "task-cancellation";
const GATE_PRECONDITION_SOURCE_ADAPTER: &str = "gate-precondition";
const PATCH_OUTCOME_SOURCE_ADAPTER: &str = "patch-outcome";
const COMPACTION_SOURCE_ADAPTER: &str = "compaction";
const SIGNAL_APPLIED_SOURCE_ADAPTER: &str = "signal-applied";

fn control_plane_effect_identity(
    effect_kind: EntityType,
    payload: &[u8],
) -> Result<(&'static str, String)> {
    match effect_kind {
        EntityType::TaskQueueItem => {
            let effect = tc::TaskDispatch::decode(payload)?;
            let task_instance_id = Uuid::parse_str(&effect.task_instance_id)
                .context("Task dispatch carries malformed Task-instance identity")?;
            let effect_id = match effect.loop_execution_context {
                Some(context) => {
                    let execution_id = Uuid::parse_str(&context.execution_id)
                        .context("Loop Task dispatch carries malformed execution identity")?;
                    format!("task-dispatch:{task_instance_id}:{execution_id}")
                }
                None => format!("task-dispatch:{task_instance_id}"),
            };
            Ok((TASK_DISPATCH_SOURCE_ADAPTER, effect_id))
        }
        EntityType::CancelTask => {
            let effect = tc::CancelTaskRequest::decode(payload)?;
            let id = Uuid::parse_str(&effect.task_instance_id)
                .context("Task cancellation carries malformed Task-instance identity")?;
            Ok((
                TASK_CANCELLATION_SOURCE_ADAPTER,
                format!("task-cancellation:{id}"),
            ))
        }
        EntityType::DispatchPrecondition => {
            let effect = tc::DispatchPrecondition::decode(payload)?;
            let instance_id = Uuid::parse_str(&effect.workflow_instance_id)
                .context("dispatch precondition carries malformed Workflow-instance identity")?;
            let edge_id = Uuid::parse_str(&effect.edge_id)
                .context("dispatch precondition carries malformed edge identity")?;
            let payload_id = Uuid::new_v5(&Uuid::NAMESPACE_OID, payload);
            Ok((
                GATE_PRECONDITION_SOURCE_ADAPTER,
                format!("gate-precondition:{instance_id}:{edge_id}:dispatch:{payload_id}"),
            ))
        }
        EntityType::CancelPrecondition => {
            let effect = tc::CancelPrecondition::decode(payload)?;
            let instance_id = Uuid::parse_str(&effect.workflow_instance_id)
                .context("cancelled precondition carries malformed Workflow-instance identity")?;
            let edge_id = Uuid::parse_str(&effect.edge_id)
                .context("cancelled precondition carries malformed edge identity")?;
            Ok((
                GATE_PRECONDITION_SOURCE_ADAPTER,
                format!("gate-precondition:{instance_id}:{edge_id}:cancel"),
            ))
        }
        EntityType::PatchOutcome => {
            let effect = pp::PatchOutcome::decode(payload)?;
            let patch_key = Uuid::parse_str(&effect.patch_key)
                .context("Patch outcome carries malformed Patch identity")?;
            Ok((
                PATCH_OUTCOME_SOURCE_ADAPTER,
                format!("patch-outcome:{patch_key}"),
            ))
        }
        EntityType::Compaction => {
            let effect = tickr_proto::archive::CompactionEnvelope::decode(payload)?;
            let projection = effect
                .projection
                .context("Compaction carries no archive projection")?;
            let instance_id = Uuid::parse_str(&projection.id)
                .context("Compaction carries malformed Workflow-instance identity")?;
            Ok((
                COMPACTION_SOURCE_ADAPTER,
                format!("compaction:{instance_id}"),
            ))
        }
        EntityType::SignalApplied => {
            let effect = sp::SignalApplied::decode(payload)?;
            let signal_id = Uuid::parse_str(&effect.signal_id)
                .context("Signal-applied result carries malformed Signal identity")?;
            Ok((
                SIGNAL_APPLIED_SOURCE_ADAPTER,
                format!("signal-applied:{signal_id}"),
            ))
        }
        _ => anyhow::bail!("entity kind has no Control-plane source adapter"),
    }
}

#[cfg(test)]
mod control_plane_effect_identity_tests {
    use super::*;

    #[test]
    fn task_dispatch_identity_matches_ordinary_and_loop_execution_effects() {
        let task_instance_id = Uuid::new_v4();
        let mut dispatch = tc::TaskDispatch {
            task_instance_id: task_instance_id.to_string(),
            ..Default::default()
        };
        assert_eq!(
            control_plane_effect_identity(EntityType::TaskQueueItem, &dispatch.encode_to_vec())
                .unwrap()
                .1,
            format!("task-dispatch:{task_instance_id}")
        );

        let execution_id = Uuid::new_v4();
        dispatch.loop_execution_context = Some(tc::LoopExecutionContext {
            loop_id: Uuid::new_v4().to_string(),
            activation_id: Uuid::new_v4().to_string(),
            iteration: 2,
            turn_id: Uuid::new_v4().to_string(),
            execution_id: execution_id.to_string(),
        });
        assert_eq!(
            control_plane_effect_identity(EntityType::TaskQueueItem, &dispatch.encode_to_vec())
                .unwrap()
                .1,
            format!("task-dispatch:{task_instance_id}:{execution_id}")
        );
    }
}

fn is_unsettled_control_plane_effect(entity_type: i32) -> bool {
    matches!(
        EntityType::try_from(entity_type),
        Ok(EntityType::TaskQueueItem
            | EntityType::CancelTask
            | EntityType::DispatchPrecondition
            | EntityType::CancelPrecondition
            | EntityType::PatchOutcome
            | EntityType::Compaction
            | EntityType::SignalApplied)
    )
}

async fn accept_control_plane_delivery(
    repositories: &tickr_migrations::backend::WriterRepositoryBundle,
    outbound: &mpsc::Sender<ConductorRelayMessage>,
    message: ConductorRelayMessage,
) -> Result<(Option<ConductorRelayMessage>, Option<RelayDelivery>)> {
    use tickr_migrations::definition_repository::RelayAcceptedEffectSettlement;

    if message.entity_type != EntityType::RelayDelivery as i32 {
        if is_unsettled_control_plane_effect(message.entity_type) {
            anyhow::bail!("unsettled Control-plane effect envelope is no longer admitted");
        }
        return Ok((Some(message), None));
    }

    let delivery = RelayDelivery::decode(&message.payload[..])
        .context("decode Control-plane relay delivery")?;
    let effect_kind = EntityType::try_from(delivery.effect_kind)
        .context("Control-plane relay delivery carries unknown effect kind")?;
    let (expected_adapter, expected_effect_id) =
        control_plane_effect_identity(effect_kind, &delivery.payload)?;
    if delivery.source_adapter != expected_adapter || delivery.effect_id != expected_effect_id {
        anyhow::bail!("Control-plane relay delivery carries inconsistent identity or route");
    }
    let payload_fingerprint = hex::encode(Sha256::digest(&delivery.payload));
    let acceptance = repositories
        .accept_control_plane_delivery(
            &delivery.effect_id,
            &delivery.source_adapter,
            delivery.effect_kind,
            &payload_fingerprint,
            Utc::now(),
        )
        .await
        .context("persist Control-plane delivery acceptance")?
        .context("Control-plane delivery arrived before recipient-fence installation")?;
    let accepted = RelayAccepted {
        effect_id: delivery.effect_id.clone(),
        source_adapter: delivery.source_adapter.clone(),
        effect_kind: delivery.effect_kind,
        tenant_slug: Some(acceptance.fence.tenant_slug),
        tenant_id: Some(acceptance.fence.tenant_id.to_string()),
        expiry_operation_id: Some(acceptance.fence.expiry_operation_id.to_string()),
        drain_deadline: Some(acceptance.fence.drain_deadline.to_rfc3339()),
        fence_generation: Some(acceptance.fence.generation),
    };
    outbound
        .send(ConductorRelayMessage {
            entity_type: EntityType::RelayAccepted as i32,
            payload: accepted.encode_to_vec(),
            tenant_id: None,
            tenant_slug: None,
        })
        .await
        .context("send durable Control-plane delivery acceptance")?;

    match acceptance.settlement {
        RelayAcceptedEffectSettlement::Pending => Ok((
            Some(ConductorRelayMessage {
                entity_type: delivery.effect_kind,
                payload: delivery.payload.clone(),
                tenant_id: message.tenant_id,
                tenant_slug: message.tenant_slug,
            }),
            Some(delivery),
        )),
        RelayAcceptedEffectSettlement::Applied => {
            send_control_plane_settlement(outbound, &delivery, RelaySettlementState::Applied)
                .await?;
            Ok((None, None))
        }
        RelayAcceptedEffectSettlement::TenantExpired => {
            send_control_plane_settlement(outbound, &delivery, RelaySettlementState::TenantExpired)
                .await?;
            Ok((None, None))
        }
    }
}

async fn send_control_plane_settlement(
    outbound: &mpsc::Sender<ConductorRelayMessage>,
    delivery: &RelayDelivery,
    state: RelaySettlementState,
) -> Result<()> {
    let settlement = RelaySettlement {
        effect_id: delivery.effect_id.clone(),
        source_adapter: delivery.source_adapter.clone(),
        effect_kind: delivery.effect_kind,
        state: state as i32,
        domain_result: None,
    };
    outbound
        .send(ConductorRelayMessage {
            entity_type: EntityType::RelaySettlement as i32,
            payload: settlement.encode_to_vec(),
            tenant_id: None,
            tenant_slug: None,
        })
        .await
        .context("send terminal Control-plane application settlement")
}

async fn settle_control_plane_delivery(
    repositories: &tickr_migrations::backend::WriterRepositoryBundle,
    outbound: &mpsc::Sender<ConductorRelayMessage>,
    delivery: &RelayDelivery,
) -> Result<()> {
    use tickr_migrations::definition_repository::RelayAcceptedEffectSettlement;

    let settlement = repositories
        .settle_control_plane_delivery(&delivery.effect_id)
        .await
        .context("persist terminal Control-plane application settlement")?;
    let state = match settlement {
        RelayAcceptedEffectSettlement::Applied => RelaySettlementState::Applied,
        RelayAcceptedEffectSettlement::TenantExpired => RelaySettlementState::TenantExpired,
        RelayAcceptedEffectSettlement::Pending => {
            anyhow::bail!("Control-plane application remained pending after durable settlement")
        }
    };
    send_control_plane_settlement(outbound, delivery, state).await
}

struct PendingRelaySettlement {
    source_adapter: String,
    effect_kind: i32,
    state: Option<RelaySettlementState>,
    reservations: usize,
    waiters: Vec<oneshot::Sender<RelaySettlementState>>,
}

static RELAY_SETTLEMENTS: LazyLock<StdMutex<BTreeMap<String, PendingRelaySettlement>>> =
    LazyLock::new(|| StdMutex::new(BTreeMap::new()));

fn reserve_relay_settlement(effect_id: &str, source_adapter: &str, effect_kind: i32) -> Result<()> {
    let mut settlements = RELAY_SETTLEMENTS
        .lock()
        .expect("relay settlement registry poisoned");
    if let Some(pending) = settlements.get_mut(effect_id) {
        if pending.source_adapter != source_adapter || pending.effect_kind != effect_kind {
            anyhow::bail!("relay effect identity is already reserved for a different route");
        }
        pending.reservations += 1;
        return Ok(());
    }
    settlements.insert(
        effect_id.to_owned(),
        PendingRelaySettlement {
            source_adapter: source_adapter.to_owned(),
            effect_kind,
            state: None,
            reservations: 1,
            waiters: Vec::new(),
        },
    );
    Ok(())
}

fn release_relay_settlement(effect_id: &str) {
    let mut settlements = RELAY_SETTLEMENTS
        .lock()
        .expect("relay settlement registry poisoned");
    let remove = settlements.get_mut(effect_id).is_some_and(|pending| {
        pending.reservations = pending.reservations.saturating_sub(1);
        pending.reservations == 0
    });
    if remove {
        settlements.remove(effect_id);
    }
}

pub fn cancel_relay_settlement(effect_id: &str) {
    release_relay_settlement(effect_id);
}

pub fn record_relay_settlement(settlement: &RelaySettlement) -> Result<()> {
    let state = RelaySettlementState::try_from(settlement.state)
        .context("relay settlement carries an unknown terminal state")?;
    if state == RelaySettlementState::Unspecified {
        anyhow::bail!("relay settlement carries an unspecified terminal state");
    }
    let mut settlements = RELAY_SETTLEMENTS
        .lock()
        .expect("relay settlement registry poisoned");
    let Some(pending) = settlements.get_mut(&settlement.effect_id) else {
        return Ok(());
    };
    if pending.source_adapter != settlement.source_adapter
        || pending.effect_kind != settlement.effect_kind
    {
        anyhow::bail!("relay settlement route conflicts with the reserved source");
    }
    pending.state = Some(state);
    let waiters = std::mem::take(&mut pending.waiters);
    for waiter in waiters {
        let _ = waiter.send(state);
    }
    if !pending.waiters.is_empty() {
        unreachable!("relay settlement waiters were drained");
    }
    Ok(())
}

pub async fn await_relay_settlement(effect_id: &str) -> Result<RelaySettlementState> {
    let receiver = {
        let mut settlements = RELAY_SETTLEMENTS
            .lock()
            .expect("relay settlement registry poisoned");
        let Some(pending) = settlements.get_mut(effect_id) else {
            anyhow::bail!("relay effect has no pending settlement reservation");
        };
        if let Some(state) = pending.state {
            drop(settlements);
            release_relay_settlement(effect_id);
            return Ok(state);
        }
        let (sender, receiver) = oneshot::channel();
        pending.waiters.push(sender);
        receiver
    };
    let state = receiver
        .await
        .context("relay cycle ended before source settlement")?;
    release_relay_settlement(effect_id);
    Ok(state)
}

fn clear_relay_settlements() {
    RELAY_SETTLEMENTS
        .lock()
        .expect("relay settlement registry poisoned")
        .clear();
}

struct RelaySettlementCycleGuard;

impl Drop for RelaySettlementCycleGuard {
    fn drop(&mut self) {
        clear_relay_settlements();
    }
}

fn relay_delivery_message(
    effect_id: String,
    source_adapter: &'static str,
    effect_kind: EntityType,
    payload: Vec<u8>,
) -> ConductorRelayMessage {
    ConductorRelayMessage {
        entity_type: EntityType::RelayDelivery as i32,
        payload: RelayDelivery {
            effect_id,
            source_adapter: source_adapter.to_owned(),
            effect_kind: effect_kind as i32,
            payload,
        }
        .encode_to_vec(),
        tenant_id: None,
        tenant_slug: None,
    }
}

fn tracked_relay_delivery_message(
    effect_id: String,
    source_adapter: &'static str,
    effect_kind: EntityType,
    payload: Vec<u8>,
) -> Result<ConductorRelayMessage> {
    reserve_relay_settlement(&effect_id, source_adapter, effect_kind as i32)?;
    Ok(relay_delivery_message(
        effect_id,
        source_adapter,
        effect_kind,
        payload,
    ))
}

pub fn signal_effect_id(signal: &sp::Signal) -> Result<String> {
    Uuid::parse_str(&signal.signal_id).context("Signal carries malformed identity")?;
    Ok(format!("{SIGNAL_SOURCE_ADAPTER}:{}", signal.signal_id))
}

pub fn gate_outcome_effect_id(outcome: &sp::GateOutcome) -> Result<String> {
    Uuid::parse_str(&outcome.workflow_instance_id)
        .context("GateOutcome carries malformed Workflow instance ID")?;
    Uuid::parse_str(&outcome.edge_id).context("GateOutcome carries malformed Edge ID")?;
    Uuid::parse_str(&outcome.signal_id).context("GateOutcome carries malformed Signal ID")?;
    Ok(format!(
        "{GATE_OUTCOME_SOURCE_ADAPTER}:{}:{}:{}",
        outcome.signal_id, outcome.workflow_instance_id, outcome.edge_id
    ))
}

fn task_event_effect_id(event: &tc::TaskEvent) -> Result<String> {
    Uuid::parse_str(&event.task_instance_id)
        .context("TaskEvent carries malformed Task instance ID")?;
    Uuid::parse_str(&event.task_id).context("TaskEvent carries malformed Task ID")?;
    Uuid::parse_str(&event.workflow_instance_id)
        .context("TaskEvent carries malformed Workflow instance ID")?;
    Uuid::parse_str(&event.workflow_id).context("TaskEvent carries malformed Workflow ID")?;
    if let Some(executor_id) = event.executor_id.as_deref() {
        Uuid::parse_str(executor_id).context("TaskEvent carries malformed Executor ID")?;
    }
    let kind = match event.kind.as_ref() {
        Some(tc::task_event::Kind::Delivered(_)) => "delivered",
        Some(tc::task_event::Kind::Assigned(_)) => "assigned",
        Some(tc::task_event::Kind::Started(_)) => "started",
        Some(tc::task_event::Kind::Completed(_)) => "completed",
        Some(tc::task_event::Kind::Failed(_)) => "failed",
        Some(tc::task_event::Kind::Unhealthy(_)) => "unhealthy",
        None => anyhow::bail!("TaskEvent carries no lifecycle kind"),
    };
    Ok(format!(
        "{TASK_EVENT_SOURCE_ADAPTER}:{}:{kind}:{}",
        event.task_instance_id,
        event.executor_id.as_deref().unwrap_or("conductor")
    ))
}

pub fn tracked_task_event_delivery_message(
    event: &tc::TaskEvent,
) -> Result<(String, ConductorRelayMessage)> {
    let effect_id = task_event_effect_id(event)?;
    let message = tracked_relay_delivery_message(
        effect_id.clone(),
        TASK_EVENT_SOURCE_ADAPTER,
        EntityType::TaskEvent,
        event.encode_to_vec(),
    )?;
    Ok((effect_id, message))
}

#[cfg(test)]
mod relay_settlement_tests {
    use super::*;

    static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn every_source_adapter_accepts_applied_and_tenant_expired_before_source_commit() {
        let _guard = TEST_LOCK.lock().await;
        clear_relay_settlements();
        let routes = [
            (
                tickr_migrations::definition_repository::WORKFLOW_DEFINITION_SOURCE_ADAPTER,
                EntityType::SubmitWorkflow,
            ),
            (SIGNAL_SOURCE_ADAPTER, EntityType::Signal),
            (TASK_EVENT_SOURCE_ADAPTER, EntityType::TaskEvent),
            (GATE_OUTCOME_SOURCE_ADAPTER, EntityType::GateOutcome),
            (
                PATCH_REQUEST_SOURCE_ADAPTER,
                EntityType::PatchWorkflowInstance,
            ),
            (COMPACTION_ACK_SOURCE_ADAPTER, EntityType::CompactionAck),
        ];
        for (index, (adapter, kind)) in routes.into_iter().enumerate() {
            let effect_id = format!("{adapter}:settlement-{index}");
            reserve_relay_settlement(&effect_id, adapter, kind as i32).unwrap();
            let state = if index % 2 == 0 {
                RelaySettlementState::Applied
            } else {
                RelaySettlementState::TenantExpired
            };
            record_relay_settlement(&RelaySettlement {
                effect_id: effect_id.clone(),
                source_adapter: adapter.to_owned(),
                effect_kind: kind as i32,
                state: state as i32,
                domain_result: None,
            })
            .unwrap();
            assert_eq!(await_relay_settlement(&effect_id).await.unwrap(), state);
        }
    }

    #[tokio::test]
    async fn cycle_loss_releases_waiter_and_restart_redrives_same_identity() {
        let _guard = TEST_LOCK.lock().await;
        clear_relay_settlements();
        let effect_id = "task-event:restart-stable".to_owned();
        reserve_relay_settlement(
            &effect_id,
            TASK_EVENT_SOURCE_ADAPTER,
            EntityType::TaskEvent as i32,
        )
        .unwrap();
        let waiting_effect = effect_id.clone();
        let waiter = tokio::spawn(async move { await_relay_settlement(&waiting_effect).await });
        tokio::task::yield_now().await;
        clear_relay_settlements();
        assert!(waiter.await.unwrap().is_err());

        reserve_relay_settlement(
            &effect_id,
            TASK_EVENT_SOURCE_ADAPTER,
            EntityType::TaskEvent as i32,
        )
        .unwrap();
        reserve_relay_settlement(
            &effect_id,
            TASK_EVENT_SOURCE_ADAPTER,
            EntityType::TaskEvent as i32,
        )
        .unwrap();
        let settlement = RelaySettlement {
            effect_id: effect_id.clone(),
            source_adapter: TASK_EVENT_SOURCE_ADAPTER.to_owned(),
            effect_kind: EntityType::TaskEvent as i32,
            state: RelaySettlementState::Applied as i32,
            domain_result: None,
        };
        record_relay_settlement(&settlement).unwrap();
        record_relay_settlement(&settlement).unwrap();
        assert_eq!(
            await_relay_settlement(&effect_id).await.unwrap(),
            RelaySettlementState::Applied
        );
        assert_eq!(
            await_relay_settlement(&effect_id).await.unwrap(),
            RelaySettlementState::Applied
        );
    }

    #[tokio::test]
    async fn control_plane_acceptance_precedes_terminal_application_settlement() {
        use sqlx::sqlite::SqlitePoolOptions;
        use tickr_migrations::backend::RepositoryFactory;
        use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
        use tickr_proto::config::DataPlaneSql;

        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("receipt.db").display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        pool.close().await;
        let repository = RepositoryFactory::new(DataPlaneSql::Sqlite { url })
            .open_writer()
            .await
            .unwrap();
        let tenant_id = Uuid::new_v4();
        repository
            .install_relay_recipient_fence(
                tenant_id,
                "accepted-order",
                Uuid::new_v4(),
                Utc::now() + chrono::Duration::minutes(5),
                Some(Utc::now()),
                Some(tickr_migrations::definition_repository::GuestMutationLifecycle::Active),
            )
            .await
            .unwrap();

        let task_instance_id = Uuid::new_v4();
        let cancellation = tc::CancelTaskRequest {
            task_instance_id: task_instance_id.to_string(),
            ..Default::default()
        };
        let delivery = RelayDelivery {
            effect_id: format!("task-cancellation:{task_instance_id}"),
            source_adapter: TASK_CANCELLATION_SOURCE_ADAPTER.to_owned(),
            effect_kind: EntityType::CancelTask as i32,
            payload: cancellation.encode_to_vec(),
        };
        let message = ConductorRelayMessage {
            entity_type: EntityType::RelayDelivery as i32,
            payload: delivery.encode_to_vec(),
            tenant_id: Some(tenant_id.to_string()),
            tenant_slug: None,
        };
        let (tx, mut rx) = mpsc::channel(2);
        let (_raw, accepted_delivery) = accept_control_plane_delivery(&repository, &tx, message)
            .await
            .unwrap();
        let accepted_delivery = accepted_delivery.unwrap();
        let accepted = rx.recv().await.unwrap();
        assert_eq!(accepted.entity_type, EntityType::RelayAccepted as i32);
        assert!(
            rx.try_recv().is_err(),
            "acceptance is not terminal settlement"
        );

        settle_control_plane_delivery(&repository, &tx, &accepted_delivery)
            .await
            .unwrap();
        let settled = rx.recv().await.unwrap();
        assert_eq!(settled.entity_type, EntityType::RelaySettlement as i32);
        let settlement = RelaySettlement::decode(&settled.payload[..]).unwrap();
        assert_eq!(settlement.state, RelaySettlementState::Applied as i32);
    }
}

/// Prevent a durable definition-lookup fault from hot-looping its JetStream
/// message and exhausting local log storage before an Operator can repair it.
const LOOKUP_INTEGRITY_RETRY_DELAY: Duration = Duration::from_secs(5);
const OUTCOME_SWEEP_BATCH: usize = 64;
const OUTCOME_ELECTION_RETRIES: usize = 8;
const MESSAGE_ID_HEADER: &str = "Nats-Msg-Id";
const RECONCILIATION_TIMEOUT_ENV: &str = "TICKR_NATS_RECONCILIATION_TIMEOUT_MS";
const DEFAULT_RECONCILIATION_TIMEOUT_MS: u64 = 5_000;
const RECONCILIATION_WAKE_INTERVAL: Duration = Duration::from_millis(50);
const RECONCILIATION_SAFETY_INTERVAL: Duration = Duration::from_secs(1);
const ACTIVE_INDEX_WATCHER_INACTIVE_THRESHOLD: Duration = Duration::from_secs(30);
const KV_OPERATION_HEADER: &str = "KV-Operation";

static RECONCILIATION_TIMEOUT: LazyLock<Duration> = LazyLock::new(|| {
    Duration::from_millis(
        std::env::var(RECONCILIATION_TIMEOUT_ENV)
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_RECONCILIATION_TIMEOUT_MS),
    )
});

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
enum RelayEstablishmentError {
    #[error("Control-plane relay authentication rejected")]
    Unauthenticated,
    #[error("Control-plane relay Tenant binding rejected")]
    Forbidden,
    #[error("Control-plane relay Tenant identity rejected")]
    InvalidTenant,
    #[error("Control-plane relay connection timed out")]
    Timeout,
    #[error("Control-plane relay TLS handshake failed")]
    TlsHandshake,
    #[error("Control-plane relay peer unavailable")]
    Unavailable,
    #[error("Control-plane relay protocol rejected the stream")]
    Protocol,
}

fn classify_transport_error(
    error: tonic::transport::Error,
    uses_tls: bool,
) -> RelayEstablishmentError {
    let mut source: Option<&(dyn StdError + 'static)> = Some(&error);
    while let Some(current) = source {
        if current.downcast_ref::<rustls::Error>().is_some() {
            return RelayEstablishmentError::TlsHandshake;
        }
        if current
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut)
        {
            return RelayEstablishmentError::Timeout;
        }
        if uses_tls {
            let diagnostic = current.to_string().to_ascii_lowercase();
            if diagnostic.contains("certificate")
                || diagnostic.contains("tls")
                || diagnostic.contains("handshake")
            {
                return RelayEstablishmentError::TlsHandshake;
            }
        }
        source = current.source();
    }
    RelayEstablishmentError::Unavailable
}

fn classify_relay_status(status: Status) -> RelayEstablishmentError {
    match status.code() {
        Code::Unauthenticated => RelayEstablishmentError::Unauthenticated,
        Code::PermissionDenied => RelayEstablishmentError::Forbidden,
        Code::InvalidArgument => RelayEstablishmentError::InvalidTenant,
        Code::DeadlineExceeded => RelayEstablishmentError::Timeout,
        Code::Unavailable => RelayEstablishmentError::Unavailable,
        _ => RelayEstablishmentError::Protocol,
    }
}

async fn connect_relay_client(
    config: &ControlPlaneRelayConfig,
) -> Result<ConductorRelayServiceClient<Channel>, RelayEstablishmentError> {
    let mut endpoint = Channel::from_shared(config.endpoint().to_owned())
        .map_err(|_| RelayEstablishmentError::Unavailable)?;
    let keepalive = config.keepalive();
    debug_assert_eq!(
        keepalive.maximum_half_open(),
        keepalive.interval() + keepalive.timeout()
    );
    endpoint = endpoint
        .http2_keep_alive_interval(keepalive.interval())
        .keep_alive_timeout(keepalive.timeout())
        .keep_alive_while_idle(true);
    if config.uses_tls() {
        endpoint = endpoint
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .map_err(|error| classify_transport_error(error, true))?;
    }
    let channel = endpoint
        .connect()
        .await
        .map_err(|error| classify_transport_error(error, config.uses_tls()))?;
    Ok(ConductorRelayServiceClient::new(channel))
}

#[cfg(test)]
async fn connect_relay_client_with_tls(
    config: &ControlPlaneRelayConfig,
    tls: ClientTlsConfig,
) -> Result<ConductorRelayServiceClient<Channel>, RelayEstablishmentError> {
    let keepalive = config.keepalive();
    let endpoint = Channel::from_shared(config.endpoint().to_owned())
        .map_err(|_| RelayEstablishmentError::Unavailable)?
        .http2_keep_alive_interval(keepalive.interval())
        .keep_alive_timeout(keepalive.timeout())
        .keep_alive_while_idle(true)
        .tls_config(tls)
        .map_err(|error| classify_transport_error(error, true))?;
    let channel = endpoint
        .connect()
        .await
        .map_err(|error| classify_transport_error(error, true))?;
    Ok(ConductorRelayServiceClient::new(channel))
}

async fn establish_relay_stream<S>(
    client: &mut ConductorRelayServiceClient<Channel>,
    outbound: S,
    config: &ControlPlaneRelayConfig,
) -> Result<Streaming<ConductorRelayMessage>, RelayEstablishmentError>
where
    S: Stream<Item = ConductorRelayMessage> + Send + 'static,
{
    let mut request = Request::new(outbound);
    if let Some(authorization) = config.authorization() {
        request
            .metadata_mut()
            .insert("authorization", authorization);
    }
    let response = client
        .stream_conductor_relay(request)
        .await
        .map_err(classify_relay_status)?;
    if !response
        .metadata()
        .get(RELAY_ADMITTED_METADATA)
        .is_some_and(|value| value.as_encoded_bytes() == b"true")
    {
        return Err(RelayEstablishmentError::Protocol);
    }
    Ok(response.into_inner())
}
pub fn authoritative_guest_admission() -> Result<Option<GuestAdmission>> {
    use tickr_proto::installation::{
        GUEST_ACTIVE_DEFINITION_LIMIT, GUEST_CONCURRENT_TENANT_INSTANCE_LIMIT,
        GUEST_CONCURRENT_WORKFLOW_INSTANCE_LIMIT, GUEST_DRAIN_DEADLINE_ENV,
        GUEST_EXPIRY_OPERATION_ID_ENV, GUEST_LEASE_DEADLINE_ENV,
    };

    let operation = std::env::var(GUEST_EXPIRY_OPERATION_ID_ENV).ok();
    let lease = std::env::var(GUEST_LEASE_DEADLINE_ENV).ok();
    let drain = std::env::var(GUEST_DRAIN_DEADLINE_ENV).ok();
    let (Some(expiry_operation_id), Some(lease_deadline), Some(drain_deadline)) =
        (operation, lease, drain)
    else {
        if std::env::var_os(GUEST_EXPIRY_OPERATION_ID_ENV).is_some()
            || std::env::var_os(GUEST_LEASE_DEADLINE_ENV).is_some()
            || std::env::var_os(GUEST_DRAIN_DEADLINE_ENV).is_some()
        {
            anyhow::bail!("Guest admission inputs are incomplete");
        }
        return Ok(None);
    };
    let operation = Uuid::parse_str(&expiry_operation_id)
        .context("Guest Expiry operation identity is malformed")?;
    if operation.is_nil() {
        anyhow::bail!("Guest Expiry operation identity must not be nil");
    }
    let lease = DateTime::parse_from_rfc3339(&lease_deadline)
        .context("Guest lease deadline is malformed")?
        .with_timezone(&Utc);
    let drain = DateTime::parse_from_rfc3339(&drain_deadline)
        .context("Guest drain deadline is malformed")?
        .with_timezone(&Utc);
    if drain - lease != chrono::Duration::minutes(5) {
        anyhow::bail!("Guest admission deadlines are inconsistent");
    }
    Ok(Some(GuestAdmission {
        expiry_operation_id,
        lease_deadline,
        drain_deadline,
        active_definition_limit: GUEST_ACTIVE_DEFINITION_LIMIT as u32,
        concurrent_workflow_instance_limit: GUEST_CONCURRENT_WORKFLOW_INSTANCE_LIMIT,
        concurrent_tenant_instance_limit: GUEST_CONCURRENT_TENANT_INSTANCE_LIMIT,
    }))
}

fn relay_handshake(config: &ControlPlaneRelayConfig) -> Result<ConductorRelayMessage> {
    let handshake = RelayHandshake {
        guest_admission: authoritative_guest_admission()?,
    };
    Ok(ConductorRelayMessage {
        entity_type: EntityType::RelayHandshake as i32,
        payload: handshake.encode_to_vec(),
        tenant_id: Some(config.tenant_id().to_owned()),
        tenant_slug: Some(config.tenant_slug().to_owned()),
    })
}

/// Establishes and immediately closes one relay stream so credential replacement
/// revalidates authoritative admission without starting a Conductor runtime.
pub async fn probe_relay_admission(config: ControlPlaneRelayConfig) -> Result<()> {
    let mut client = connect_relay_client(&config)
        .await
        .context("connecting to the Control-plane relay")?;
    let handshake = relay_handshake(&config).context("building authoritative relay handshake")?;
    let outbound = futures::stream::once(async move { handshake });
    let stream = establish_relay_stream(&mut client, outbound, &config)
        .await
        .context("revalidating Control-plane relay admission")?;
    drop(stream);
    Ok(())
}

/// Inject the relay-tx slot directly. Production sets it via `run_streaming`
/// once the gRPC stream is established; integration tests that don't want
/// to stand up a full streaming connection use this to point the global at
/// a test channel. Idempotent: a subsequent call replaces the slot.
pub async fn init_relay_tx(tx: mpsc::Sender<ConductorRelayMessage>) {
    let mut guard = RELAY_TX.lock().await;
    *guard = Some(tx);
}

struct PendingLoopControl(Uuid);

impl Drop for PendingLoopControl {
    fn drop(&mut self) {
        LOOP_CONTROL_PENDING
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

/// Relay one validated Loop-control command to the authoritative Server and
/// wait for its typed response. Correlation is transport-local; command
/// idempotency is enforced independently by the Server.
pub async fn request_loop_control(
    request: api::LoopControlRequest,
) -> Result<api::ApiCommandResponse> {
    let correlation_id = Uuid::new_v4();
    let (response_tx, response_rx) = oneshot::channel();
    {
        let mut pending = LOOP_CONTROL_PENDING
            .lock()
            .map_err(|_| anyhow::anyhow!("Loop-control pending map poisoned"))?;
        match pending.entry(correlation_id) {
            Entry::Vacant(entry) => {
                entry.insert(response_tx);
            }
            Entry::Occupied(_) => {
                anyhow::bail!("Loop-control relay correlation collision");
            }
        }
    }
    let _pending = PendingLoopControl(correlation_id);

    let relay_tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .context("Relay channel not initialized")?;
    let payload = api::LoopControlRelayRequest {
        correlation_id: correlation_id.to_string(),
        request: Some(request),
    }
    .encode_to_vec();
    relay_tx
        .send(ConductorRelayMessage {
            entity_type: EntityType::LoopControlRequest as i32,
            payload,
            tenant_id: None,
            tenant_slug: None,
        })
        .await
        .map_err(|error| anyhow::anyhow!("send LoopControlRequest: {error}"))?;

    match tokio::time::timeout(LOOP_CONTROL_RESPONSE_TIMEOUT, response_rx).await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(_)) => anyhow::bail!("Loop-control relay response channel closed"),
        Err(_) => anyhow::bail!("Loop-control relay response timed out"),
    }
}

fn settle_loop_control_response(payload: &[u8]) -> Result<bool> {
    let envelope = api::LoopControlRelayResponse::decode(payload)
        .context("decode LoopControlRelayResponse")?;
    let correlation_id =
        Uuid::parse_str(&envelope.correlation_id).context("invalid Loop-control correlation id")?;
    let response = envelope
        .response
        .context("LoopControlRelayResponse missing response")?;
    let Some(waiter) = LOOP_CONTROL_PENDING
        .lock()
        .map_err(|_| anyhow::anyhow!("Loop-control pending map poisoned"))?
        .remove(&correlation_id)
    else {
        return Ok(false);
    };
    Ok(waiter.send(response).is_ok())
}

#[cfg(test)]
pub(crate) async fn stage_compaction(
    nats: &async_nats::Client,
    payload: Vec<u8>,
) -> Result<(String, String)> {
    stage_compaction_through_role(&AllNatsCompactionStaging::new(nats.clone()), payload).await
}

async fn stage_compaction_through_role(
    staging: &dyn CompactionStaging,
    payload: Vec<u8>,
) -> Result<(String, String)> {
    let envelope = decode_envelope(&payload)?;
    let projection = envelope
        .projection
        .as_ref()
        .expect("decode_envelope guarantees a projection");
    let workflow_instance_id = projection.id.clone();
    let state = projection.state.clone();
    staging
        .stage(&payload)
        .await
        .map_err(|error| anyhow::anyhow!("stage Compaction through selected role: {error}"))?;
    Ok((workflow_instance_id, state))
}

/// Publish the archive acknowledgement encoded by one committed Compaction
/// delivery. Callers must invoke this only after exact archive read-back.
pub async fn send_compaction_ack(payload: &[u8]) -> Result<()> {
    let envelope = decode_envelope(payload)?;
    let projection = envelope
        .projection
        .as_ref()
        .expect("decode_envelope guarantees a projection");
    if envelope.correlation.is_empty() {
        anyhow::bail!("Compaction acknowledgement carries no correlation");
    }
    let acknowledgement = build_ack(&projection.id, &envelope.correlation);
    let effect_id = format!("{COMPACTION_ACK_SOURCE_ADAPTER}:{}", envelope.correlation);
    let message = tracked_relay_delivery_message(
        effect_id.clone(),
        COMPACTION_ACK_SOURCE_ADAPTER,
        EntityType::CompactionAck,
        acknowledgement.payload,
    )?;
    observe_compaction_boundary(CompactionBoundary::BeforeCrossPlaneAcknowledgement);
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    if let Err(error) = tx.send(message).await {
        cancel_relay_settlement(&effect_id);
        return Err(anyhow::anyhow!("send CompactionAck: {error}"));
    }
    await_relay_settlement(&effect_id)
        .await
        .context("await Compaction acknowledgement application")?;
    observe_compaction_boundary(CompactionBoundary::AfterCrossPlaneAcknowledgement);
    Ok(())
}

/// Register a protobuf workflow definition through the durable Conductor
/// delivery driver.
pub async fn send_workflow_registration(definition: wf::WorkflowDefinition) -> Result<()> {
    forward_workflow_registration_bytes(definition.encode_to_vec()).await
}

/// Forward one already-encoded workflow definition as a generic durable relay
/// delivery. The selected definition row remains authoritative until a
/// `RelaySettlement` atomically settles it on the inbound leg.
pub async fn forward_workflow_registration_bytes(payload: Vec<u8>) -> Result<()> {
    let definition = wf::WorkflowDefinition::decode(&payload[..])
        .context("decode workflow definition before durable relay delivery")?;
    let workflow_id = Uuid::parse_str(&definition.id)
        .context("workflow definition carries malformed identity")?;
    let effect_id = tickr_migrations::definition_repository::workflow_definition_effect_id(
        workflow_id,
        definition.version,
    );
    let message = relay_delivery_message(
        effect_id,
        tickr_migrations::definition_repository::WORKFLOW_DEFINITION_SOURCE_ADAPTER,
        EntityType::SubmitWorkflow,
        payload,
    );
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    tx.send(message)
        .await
        .map_err(|error| anyhow::anyhow!("forward durable workflow delivery: {error}"))
}

fn workflow_pointer_from_effect(effect_id: &str) -> Result<(Uuid, i64)> {
    let value = effect_id
        .strip_prefix(tickr_migrations::definition_repository::WORKFLOW_DEFINITION_SOURCE_ADAPTER)
        .and_then(|value| value.strip_prefix(':'))
        .ok_or_else(|| anyhow::anyhow!("workflow settlement carries an invalid effect identity"))?;
    let (workflow_id, version) = value
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("workflow settlement carries an invalid effect identity"))?;
    Ok((
        Uuid::parse_str(workflow_id)
            .context("workflow settlement carries malformed Workflow ID")?,
        version
            .parse::<i64>()
            .context("workflow settlement carries malformed version")?,
    ))
}

async fn apply_relay_settlement(
    repositories: &tickr_migrations::backend::WriterRepositoryBundle,
    outbound: &mpsc::Sender<ConductorRelayMessage>,
    payload: &[u8],
) -> Result<()> {
    use tickr_migrations::definition_repository::{
        DefinitionApplicationResult, WORKFLOW_DEFINITION_SOURCE_ADAPTER,
    };

    let settlement =
        RelaySettlement::decode(payload).context("decode terminal relay settlement")?;
    let state = RelaySettlementState::try_from(settlement.state)
        .context("relay settlement carries an unknown terminal state")?;
    if state == RelaySettlementState::Unspecified {
        anyhow::bail!("relay settlement carries an unspecified terminal state");
    }
    match (
        settlement.source_adapter.as_str(),
        EntityType::try_from(settlement.effect_kind),
    ) {
        (WORKFLOW_DEFINITION_SOURCE_ADAPTER, Ok(EntityType::SubmitWorkflow)) => {
            let (workflow_id, workflow_version) =
                workflow_pointer_from_effect(&settlement.effect_id)?;
            let result = match (
                state,
                settlement
                    .domain_result
                    .as_ref()
                    .and_then(|result| result.result.as_ref()),
            ) {
                (RelaySettlementState::Applied, None) => DefinitionApplicationResult::Applied,
                (
                    RelaySettlementState::Applied,
                    Some(relay_domain_result::Result::WorkflowSuperseded(result)),
                ) => DefinitionApplicationResult::Superseded {
                    current_version: result.current_version,
                },
                (RelaySettlementState::TenantExpired, None) => {
                    DefinitionApplicationResult::TenantExpired
                }
                _ => anyhow::bail!("workflow definition settlement carries an invalid result"),
            };
            repositories
                .settle_definition_application(
                    &settlement.effect_id,
                    workflow_id,
                    workflow_version,
                    result,
                )
                .await
                .context("settle workflow definition source")?;
        }
        (SIGNAL_SOURCE_ADAPTER, Ok(EntityType::Signal))
        | (TASK_EVENT_SOURCE_ADAPTER, Ok(EntityType::TaskEvent))
        | (GATE_OUTCOME_SOURCE_ADAPTER, Ok(EntityType::GateOutcome))
        | (PATCH_REQUEST_SOURCE_ADAPTER, Ok(EntityType::PatchWorkflowInstance))
        | (COMPACTION_ACK_SOURCE_ADAPTER, Ok(EntityType::CompactionAck)) => {
            if settlement.domain_result.is_some() {
                anyhow::bail!("relay transport settlement carries an unexpected domain result");
            }
            record_relay_settlement(&settlement)?;
        }
        _ => anyhow::bail!("relay settlement names an unknown source adapter"),
    }

    let Some(fence) = repositories
        .accept_server_delivery(
            &settlement.effect_id,
            &settlement.source_adapter,
            settlement.effect_kind,
        )
        .await
        .context("persist Server delivery acceptance")?
    else {
        anyhow::bail!("Server delivery arrived before recipient-fence installation");
    };
    let accepted = RelayAccepted {
        effect_id: settlement.effect_id,
        source_adapter: settlement.source_adapter,
        effect_kind: settlement.effect_kind,
        tenant_slug: Some(fence.tenant_slug),
        tenant_id: Some(fence.tenant_id.to_string()),
        expiry_operation_id: Some(fence.expiry_operation_id.to_string()),
        drain_deadline: Some(fence.drain_deadline.to_rfc3339()),
        fence_generation: Some(fence.generation),
    };
    outbound
        .send(ConductorRelayMessage {
            entity_type: EntityType::RelayAccepted as i32,
            payload: accepted.encode_to_vec(),
            tenant_id: None,
            tenant_slug: None,
        })
        .await
        .context("send durable Server delivery acceptance")
}

/// Outcome of a saturation-aware `try_send_signal`. `Sent` means the
/// outbound queue accepted the message and the relay client will deliver
/// it asynchronously; `Saturated` means the queue is full and the caller
/// should apply its own backpressure (e.g. NAK to NATS).
#[derive(Debug)]
pub enum TrySendOutcome {
    Sent,
    Saturated,
}

/// Non-blocking relay forward. Mirrors `send_signal` but uses `try_send`
/// instead of awaiting buffer capacity. Used by the NATS ingress
/// translator to distinguish "outbound queue full, redeliver later" from
/// "actual send failure" so it can NAK the NATS message correctly. The
/// HTTP-trigger path continues to use `send_signal` because synchronous
/// HTTP callers expect a 5xx on saturation rather than NAK semantics.
pub async fn try_send_signal(signal: &sp::Signal) -> Result<TrySendOutcome> {
    let effect_id = signal_effect_id(signal)?;
    let message = tracked_relay_delivery_message(
        effect_id.clone(),
        SIGNAL_SOURCE_ADAPTER,
        EntityType::Signal,
        signal.encode_to_vec(),
    )?;
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    match tx.try_send(message) {
        Ok(()) => Ok(TrySendOutcome::Sent),
        Err(mpsc::error::TrySendError::Full(_)) => {
            cancel_relay_settlement(&effect_id);
            Ok(TrySendOutcome::Saturated)
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            cancel_relay_settlement(&effect_id);
            Err(anyhow::anyhow!("Relay outbound channel closed"))
        }
    }
}

/// Saturation-aware GateOutcome forward used by durable Event-ingress relay
/// intents. A full or unavailable relay must preserve source redelivery.
pub async fn try_send_gate_outcome(outcome: &sp::GateOutcome) -> Result<TrySendOutcome> {
    let effect_id = gate_outcome_effect_id(outcome)?;
    let message = tracked_relay_delivery_message(
        effect_id.clone(),
        GATE_OUTCOME_SOURCE_ADAPTER,
        EntityType::GateOutcome,
        outcome.encode_to_vec(),
    )?;
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    match tx.try_send(message) {
        Ok(()) => Ok(TrySendOutcome::Sent),
        Err(mpsc::error::TrySendError::Full(_)) => {
            cancel_relay_settlement(&effect_id);
            Ok(TrySendOutcome::Saturated)
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            cancel_relay_settlement(&effect_id);
            Err(anyhow::anyhow!("Relay outbound channel closed"))
        }
    }
}

/// Emit a wire `Signal` envelope onto the relay. Proto-encoded with the
/// `EntityType::Signal` discriminator; the server's signal dispatcher reads the
/// payload and routes by its variant. Producer-side errors here are reported
/// synchronously to the HTTP caller so a relay-disconnect window surfaces as a
/// 5xx rather than a silently-dropped trigger.
pub async fn send_signal(signal: &sp::Signal) -> Result<()> {
    let message = relay_delivery_message(
        signal_effect_id(signal)?,
        SIGNAL_SOURCE_ADAPTER,
        EntityType::Signal,
        signal.encode_to_vec(),
    );
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    tx.send(message)
        .await
        .map_err(|error| anyhow::anyhow!("Failed to send Signal: {error}"))
}

/// Persist authoritative evidence that a relayed Signal was applied.
///
/// The legacy `signal_cancels` projection is updated first when its staged row
/// exists. Activity settlement does not depend on that update affecting a row,
/// so externally-originated ByTag Cancel roots cannot remain Dispatching when
/// the legacy projection is absent.
fn instance_admission_result(
    applied: &sp::SignalApplied,
) -> Result<Option<tickr_migrations::activity_repository::InstanceAdmissionResult>> {
    use tickr_migrations::activity_repository::{
        InstanceAdmissionRejectionRecord, InstanceAdmissionResult,
    };

    match (
        applied.workflow_instance_id.as_deref(),
        applied.instance_admission_rejection.as_ref(),
    ) {
        (None, None) => Ok(None),
        (Some(workflow_instance_id), None) => Ok(Some(InstanceAdmissionResult::Admitted {
            workflow_instance_id: Uuid::parse_str(workflow_instance_id)
                .context("SignalApplied carries malformed Workflow instance identity")?,
        })),
        (None, Some(rejection)) => {
            let reason = sp::InstanceAdmissionRejectionReason::try_from(rejection.reason)
                .context("SignalApplied carries unknown instance admission rejection")?;
            if reason == sp::InstanceAdmissionRejectionReason::Unspecified {
                anyhow::bail!("SignalApplied carries unspecified instance admission rejection");
            }
            Ok(Some(InstanceAdmissionResult::Rejected(
                InstanceAdmissionRejectionRecord {
                    code: reason.as_str_name().to_owned(),
                    lease_deadline: rejection.lease_deadline.clone(),
                    tenant_lifecycle: rejection.tenant_lifecycle.clone(),
                    workflow_version: rejection.workflow_version,
                    limit: rejection.limit,
                },
            )))
        }
        (Some(_), Some(_)) => {
            anyhow::bail!("SignalApplied carries both admission and rejection")
        }
    }
}

pub async fn persist_signal_applied_evidence(
    repository: &tickr_migrations::backend::WriterRepositoryBundle,
    applied: &sp::SignalApplied,
) -> Result<Uuid> {
    let signal_id = Uuid::parse_str(&applied.signal_id)?;
    if let Some(result) = instance_admission_result(applied)? {
        let _ = repository
            .settle_instance_admission(signal_id, &result)
            .await
            .with_context(|| format!("persist instance admission for {signal_id}"))?;
    }
    let _ = crate::signal_cancels::materialize(repository, signal_id, applied.matched_count)
        .await
        .with_context(|| format!("persist SignalApplied materialization for {signal_id}"))?;
    let _ = repository
        .settle_activity_signal_from_authoritative_count(
            signal_id,
            i64::from(applied.matched_count),
        )
        .await
        .with_context(|| format!("settle SignalApplied Activity for {signal_id}"))?;
    Ok(signal_id)
}

/// Emit a `GateOutcome` envelope onto the relay. The server's
/// `GateOutcome` handler transitions the matching dispatched gate
/// to `Satisfied { signal_id }` and runs `next_tasks` so downstream
/// edges fire. Proto-encoded with the `EntityType::GateOutcome`
/// discriminator. Producer-side errors here surface synchronously
/// to the wakeup translator so a relay-disconnect window degrades
/// the fan-out gracefully (the surviving gate stays dispatched
/// until a later wakeup retries).
pub async fn send_gate_outcome(outcome: &sp::GateOutcome) -> Result<()> {
    let message = relay_delivery_message(
        gate_outcome_effect_id(outcome)?,
        GATE_OUTCOME_SOURCE_ADAPTER,
        EntityType::GateOutcome,
        outcome.encode_to_vec(),
    );
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    tx.send(message)
        .await
        .map_err(|error| anyhow::anyhow!("Failed to send GateOutcome: {error}"))
}

/// Emit a `PatchWorkflowInstance` envelope onto the relay — the conductor→
/// server leg of the patch pipeline. Bincode-serialized with
/// `EntityType::PatchWorkflowInstance` discriminator; the server drives the
/// two-phase apply (Stall, re-validate, apply) and relays a `PatchOutcome`
/// back. Producer-side errors surface synchronously so the patch pipeline
/// can leave the lifecycle row `Validating` for its re-drive loop rather
/// than losing the send.
pub async fn send_patch_workflow_instance(envelope: &pp::PatchEnvelope) -> Result<()> {
    Uuid::parse_str(&envelope.patch_key).context("Patch envelope carries malformed Patch key")?;
    let message = relay_delivery_message(
        format!("{PATCH_REQUEST_SOURCE_ADAPTER}:{}", envelope.patch_key),
        PATCH_REQUEST_SOURCE_ADAPTER,
        EntityType::PatchWorkflowInstance,
        envelope.encode_to_vec(),
    );
    let tx = RELAY_TX
        .lock()
        .await
        .as_ref()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Relay channel not initialized"))?;
    tx.send(message)
        .await
        .map_err(|error| anyhow::anyhow!("Failed to send PatchWorkflowInstance: {error}"))
}

/// Get-or-create the durable task-event update stream and its shared pull
/// consumer. The stream is a JetStream **work queue** (a message is removed
/// once any conductor acks it) and the consumer binds a single durable name,
/// so multiple conductor instances binding it load-balance delivery — the
/// compaction-drain pattern. `get_or_create` is idempotent; the stream config
/// matches the executor's publish-side `ensure_task_event_stream` exactly.
pub async fn task_event_consumer(
    nats: &async_nats::Client,
) -> Result<jetstream::consumer::PullConsumer> {
    let js = jetstream::new(nats.clone());
    let stream = js
        .get_or_create_stream(jetstream::stream::Config {
            name: TASK_EVENT_STREAM.to_string(),
            subjects: vec![TASK_EVENT_SUBJECT.to_string()],
            retention: jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
        .map_err(|e| anyhow::anyhow!("get_or_create task-event stream: {}", e))?;
    let consumer = stream
        .get_or_create_consumer(
            TASK_EVENT_CONSUMER,
            jetstream::consumer::pull::Config {
                durable_name: Some(TASK_EVENT_CONSUMER.to_string()),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| anyhow::anyhow!("get_or_create task-event consumer: {}", e))?;
    Ok(consumer)
}

#[derive(Clone)]
pub struct NatsTaskEventConsumer {
    consumer: jetstream::consumer::PullConsumer,
}

impl NatsTaskEventConsumer {
    pub fn new(consumer: jetstream::consumer::PullConsumer) -> Self {
        Self { consumer }
    }
}

struct NatsTaskEventDelivery {
    message: jetstream::Message,
}

impl TaskEventDelivery for NatsTaskEventDelivery {
    fn payload(&self) -> &[u8] {
        &self.message.payload
    }

    fn complete(self: Box<Self>) -> TaskEventFuture<'static, Result<(), String>> {
        Box::pin(async move {
            self.message
                .ack()
                .await
                .map_err(|error| format!("task-event acknowledgement failed: {error}"))
        })
    }

    fn retry(
        self: Box<Self>,
        delay: Option<Duration>,
    ) -> TaskEventFuture<'static, Result<(), String>> {
        Box::pin(async move {
            self.message
                .ack_with(jetstream::AckKind::Nak(delay))
                .await
                .map_err(|error| format!("task-event retry failed: {error}"))
        })
    }
}

impl TaskEventConsumer for NatsTaskEventConsumer {
    fn next(&self) -> TaskEventFuture<'_, Result<Option<Box<dyn TaskEventDelivery>>, String>> {
        Box::pin(async move {
            let mut batch = self
                .consumer
                .batch()
                .max_messages(1)
                .expires(Duration::from_secs(1))
                .messages()
                .await
                .map_err(|error| format!("open task-event delivery batch: {error}"))?;
            match batch.next().await {
                Some(Ok(message)) => Ok(Some(
                    Box::new(NatsTaskEventDelivery { message }) as Box<dyn TaskEventDelivery>
                )),
                Some(Err(error)) => Err(format!("task-event pull failed: {error}")),
                None => Ok(None),
            }
        })
    }
}

#[derive(Clone)]
pub struct NatsTaskEventWriter {
    js: jetstream::Context,
}

impl NatsTaskEventWriter {
    pub fn new(nats: &async_nats::Client) -> Self {
        Self {
            js: jetstream::new(nats.clone()),
        }
    }
}

impl TaskEventWriter for NatsTaskEventWriter {
    fn prepare(&self) -> TaskEventFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.js
                .get_or_create_stream(jetstream::stream::Config {
                    name: TASK_EVENT_STREAM.to_owned(),
                    subjects: vec![TASK_EVENT_SUBJECT.to_owned()],
                    retention: jetstream::stream::RetentionPolicy::WorkQueue,
                    ..Default::default()
                })
                .await
                .map(|_| ())
                .map_err(|error| format!("get_or_create task-event stream: {error}"))
        })
    }

    fn stage<'a>(
        &'a self,
        identity: &'a str,
        encoded_task_event: &'a [u8],
    ) -> TaskEventFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let mut headers = HeaderMap::new();
            headers.insert(MESSAGE_ID_HEADER, identity);
            self.js
                .publish_with_headers(
                    TASK_EVENT_SUBJECT,
                    headers,
                    encoded_task_event.to_vec().into(),
                )
                .await
                .map_err(|error| format!("stage TaskEvent: {error}"))?
                .await
                .map_err(|error| format!("prove staged TaskEvent: {error}"))?;
            Ok(())
        })
    }
}
#[derive(Clone)]
pub struct NatsTaskDispatchPublisher {
    js: jetstream::Context,
}

impl NatsTaskDispatchPublisher {
    pub fn new(nats: &async_nats::Client) -> Self {
        Self {
            js: jetstream::new(nats.clone()),
        }
    }
}

impl TaskDispatchPublisher for NatsTaskDispatchPublisher {
    fn prepare(&self) -> TaskDispatchFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.js
                .get_or_create_stream(jetstream::stream::Config {
                    name: TASK_DISPATCH_STREAM.to_owned(),
                    subjects: vec![TASK_DISPATCH_SUBJECT.to_owned()],
                    retention: jetstream::stream::RetentionPolicy::WorkQueue,
                    ..Default::default()
                })
                .await
                .map(|_| ())
                .map_err(|error| format!("get_or_create task-dispatch stream: {error}"))
        })
    }

    fn stage<'a>(
        &'a self,
        identity: &'a str,
        encoded_dispatch: &'a [u8],
    ) -> TaskDispatchFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let mut headers = HeaderMap::new();
            headers.insert(MESSAGE_ID_HEADER, identity);
            self.js
                .publish_with_headers(
                    TASK_DISPATCH_SUBJECT,
                    headers,
                    encoded_dispatch.to_vec().into(),
                )
                .await
                .map_err(|error| format!("stage TaskDispatch: {error}"))?
                .await
                .map_err(|error| format!("prove staged TaskDispatch: {error}"))?;
            Ok(())
        })
    }
}

pub enum TaskEventProjection {
    Forward(Option<crate::patch_pipeline::ParsedPatch>),
    Retry(Duration),
}

pub trait TaskEventProjector: Send + Sync {
    fn project<'a>(
        &'a self,
        task_event: &'a mut tc::TaskEvent,
    ) -> TaskEventFuture<'a, TaskEventProjection>;

    fn after_forwarded(
        &self,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        patch: crate::patch_pipeline::ParsedPatch,
    ) -> TaskEventFuture<'static, ()>;
}

#[derive(Clone)]
enum TaskOutputRole {
    Nats(async_nats::Client),
    Selected(Arc<dyn ScopeStore>),
}

#[derive(Clone)]
enum PatchBuildWakeupRole {
    Nats(async_nats::Client),
    Selected(LifecycleWakeups),
}

#[derive(Clone)]
pub struct RoleTaskEventProjector {
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    outputs: TaskOutputRole,
    patch_build_wakeup: PatchBuildWakeupRole,
}

impl RoleTaskEventProjector {
    pub fn all_nats(
        definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
        nats: async_nats::Client,
    ) -> Self {
        Self {
            definition_repository,
            outputs: TaskOutputRole::Nats(nats.clone()),
            patch_build_wakeup: PatchBuildWakeupRole::Nats(nats),
        }
    }

    pub fn selected(
        definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
        scope_store: Arc<dyn ScopeStore>,
        lifecycle_wakeups: LifecycleWakeups,
    ) -> Self {
        Self {
            definition_repository,
            outputs: TaskOutputRole::Selected(scope_store),
            patch_build_wakeup: PatchBuildWakeupRole::Selected(lifecycle_wakeups),
        }
    }

    fn output_source(&self) -> crate::routing_enrichment::TaskOutputSource<'_> {
        match &self.outputs {
            TaskOutputRole::Nats(nats) => crate::routing_enrichment::TaskOutputSource::Nats(nats),
            TaskOutputRole::Selected(scope_store) => {
                crate::routing_enrichment::TaskOutputSource::ScopeStore(scope_store.as_ref())
            }
        }
    }
}

impl TaskEventProjector for RoleTaskEventProjector {
    fn project<'a>(
        &'a self,
        task_event: &'a mut tc::TaskEvent,
    ) -> TaskEventFuture<'a, TaskEventProjection> {
        Box::pin(async move {
            match crate::routing_enrichment::enrich_completed_task_event(
                self.definition_repository.as_ref(),
                self.output_source(),
                task_event,
            )
            .await
            {
                Ok(()) => {}
                Err(e @ crate::routing_enrichment::EnrichmentError::LookupIntegrity { .. }) => {
                    eprintln!(
                        "routing-variable enrichment failed for task {:?}: {} (fail closed: not forwarding; delayed redelivery)",
                        task_event.task_instance_id, e
                    );
                    return TaskEventProjection::Retry(ENRICHMENT_RETRY_DELAY);
                }
                Err(e @ crate::routing_enrichment::EnrichmentError::LoopControl { .. }) => {
                    tracing::error!(
                        "Loop control enrichment failed for task {:?}: {} \
                         (fail closed: not forwarding; delayed redelivery)",
                        task_event.task_instance_id,
                        e
                    );
                    return TaskEventProjection::Retry(ENRICHMENT_RETRY_DELAY);
                }
                Err(e @ crate::routing_enrichment::EnrichmentError::SplitStageDrop { .. }) => {
                    tracing::error!(
                        "routing-variable enrichment failed for task {:?}: {} (fail closed: \
                         escalating completion to a terminal task failure)",
                        task_event.task_instance_id,
                        e
                    );
                    task_event.kind = Some(tc::task_event::Kind::Failed(tc::task_event::Failed {}));
                }
                Err(crate::routing_enrichment::EnrichmentError::Forwardable(e)) => {
                    eprintln!(
                        "routing-variable enrichment failed for task {:?}: {:#} (forwarding un-enriched)",
                        task_event.task_instance_id, e
                    );
                }
            }

            let mut pending_self_patch = None;
            if matches!(task_event.kind, Some(tc::task_event::Kind::Completed(_))) {
                let workflow_instance_id =
                    Uuid::parse_str(&task_event.workflow_instance_id).expect("validated TaskEvent");
                let task_instance_id =
                    Uuid::parse_str(&task_event.task_instance_id).expect("validated TaskEvent");
                let task_id = Uuid::parse_str(&task_event.task_id).expect("validated TaskEvent");
                if let Some(doc) = crate::routing_enrichment::read_self_patch_output(
                    &self.output_source(),
                    workflow_instance_id,
                    task_instance_id,
                )
                .await
                {
                    match crate::patch_pipeline::parse_self_patch_document(&doc).await {
                        Ok(parsed) => {
                            let key =
                                crate::patch_pipeline::patch_key(workflow_instance_id, task_id);
                            if let Some(tc::task_event::Kind::Completed(completed)) =
                                &mut task_event.kind
                            {
                                completed.self_patch = Some(key.to_string());
                            }
                            pending_self_patch = Some(parsed);
                        }
                        Err(e) => {
                            eprintln!(
                                "self-patch document from task {:?} failed to parse: {} \
                                 (reshape lost; completion forwards unmarked)",
                                task_event.task_instance_id, e
                            );
                        }
                    }
                }
            }
            TaskEventProjection::Forward(pending_self_patch)
        })
    }

    fn after_forwarded(
        &self,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        patch: crate::patch_pipeline::ParsedPatch,
    ) -> TaskEventFuture<'static, ()> {
        let definition_repository = Arc::clone(&self.definition_repository);
        let patch_build_wakeup = self.patch_build_wakeup.clone();
        Box::pin(async move {
            fork_self_patch(
                definition_repository.as_ref(),
                &patch_build_wakeup,
                workflow_instance_id,
                task_id,
                patch,
            )
            .await;
        })
    }
}

/// Get-or-create the durable task-dispatch **work queue** the conductor
/// publishes dispatched tasks into. A JetStream work queue: an unpicked or
/// relay-blipped dispatch waits durably here instead of being lost on
/// fire-and-forget core NATS. `get_or_create` is idempotent and the config
/// matches the executor's consumer-init side (`dispatch_consumer`) exactly.
pub async fn ensure_task_dispatch_stream(nats: &async_nats::Client) -> Result<()> {
    let js = jetstream::new(nats.clone());
    js.get_or_create_stream(jetstream::stream::Config {
        name: TASK_DISPATCH_STREAM.to_string(),
        subjects: vec![TASK_DISPATCH_SUBJECT.to_string()],
        retention: jetstream::stream::RetentionPolicy::WorkQueue,
        ..Default::default()
    })
    .await
    .map_err(|e| anyhow::anyhow!("get_or_create task-dispatch stream: {}", e))?;
    Ok(())
}

/// Get-or-create the durable conductor→executor cancel-request **work queue**.
/// The conductor publishes cancel-requests here; the executor drains them. A
/// JetStream work queue so a cancel-request survives a relay blip rather than
/// being lost on fire-and-forget core NATS. `get_or_create` is idempotent and
/// the config matches the executor's consumer-init side exactly.
pub async fn ensure_task_cancel_stream(nats: &async_nats::Client) -> Result<()> {
    let js = jetstream::new(nats.clone());
    js.get_or_create_stream(jetstream::stream::Config {
        name: TASK_CANCEL_STREAM.to_string(),
        subjects: vec![TASK_CANCEL_SUBJECT.to_string()],
        retention: jetstream::stream::RetentionPolicy::WorkQueue,
        ..Default::default()
    })
    .await
    .map_err(|e| anyhow::anyhow!("get_or_create task-cancel stream: {}", e))?;
    Ok(())
}

/// Publish a cancel-request onto the durable task-cancel work queue for the
/// executor to drain, awaiting the publish ack so the request is durably staged
/// before the conductor moves on. Best-effort at the semantic level — the
/// server already grounded the task `Cancelled`; this only drives the kill.
pub async fn publish_task_cancel(nats: &async_nats::Client, payload: Vec<u8>) -> Result<()> {
    let js = jetstream::new(nats.clone());
    js.publish(TASK_CANCEL_SUBJECT, payload.into())
        .await
        .map_err(|e| anyhow::anyhow!("publish task cancel: {}", e))?
        .await
        .map_err(|e| anyhow::anyhow!("await task-cancel publish ack: {}", e))?;
    Ok(())
}

/// Get-or-create the durable executor→conductor cancel-ack **work queue** and
/// its shared pull consumer. Mirrors `task_event_consumer`: the executor
/// publishes acks here, and any conductor instance binding the shared durable
/// name load-balances the drain.
pub async fn cancel_ack_consumer(
    nats: &async_nats::Client,
) -> Result<jetstream::consumer::PullConsumer> {
    let js = jetstream::new(nats.clone());
    let stream = js
        .get_or_create_stream(jetstream::stream::Config {
            name: TASK_CANCEL_ACK_STREAM.to_string(),
            subjects: vec![TASK_CANCEL_ACK_SUBJECT.to_string()],
            retention: jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
        .map_err(|e| anyhow::anyhow!("get_or_create task-cancel-ack stream: {}", e))?;
    let consumer = stream
        .get_or_create_consumer(
            TASK_CANCEL_ACK_CONSUMER,
            jetstream::consumer::pull::Config {
                durable_name: Some(TASK_CANCEL_ACK_CONSUMER.to_string()),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| anyhow::anyhow!("get_or_create task-cancel-ack consumer: {}", e))?;
    Ok(consumer)
}

#[derive(Clone)]
pub struct NatsTaskCancellationPublisher {
    nats: async_nats::Client,
}

impl NatsTaskCancellationPublisher {
    pub fn new(nats: &async_nats::Client) -> Self {
        Self { nats: nats.clone() }
    }
}

impl TaskCancellationPublisher for NatsTaskCancellationPublisher {
    fn prepare(&self) -> TaskCancellationFuture<'_, Result<(), String>> {
        Box::pin(async move {
            ensure_task_cancel_stream(&self.nats)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn stage<'a>(
        &'a self,
        encoded_cancellation: &'a [u8],
    ) -> TaskCancellationFuture<'a, Result<(), String>> {
        Box::pin(async move {
            publish_task_cancel(&self.nats, encoded_cancellation.to_vec())
                .await
                .map_err(|error| error.to_string())
        })
    }
}

#[derive(Clone)]
pub struct NatsTaskCancellationAckConsumer {
    consumer: jetstream::consumer::PullConsumer,
}

impl NatsTaskCancellationAckConsumer {
    pub fn new(consumer: jetstream::consumer::PullConsumer) -> Self {
        Self { consumer }
    }
}

struct NatsTaskCancellationAckDelivery {
    message: jetstream::Message,
}

impl TaskCancellationAckDelivery for NatsTaskCancellationAckDelivery {
    fn payload(&self) -> &[u8] {
        &self.message.payload
    }

    fn complete(self: Box<Self>) -> TaskCancellationFuture<'static, Result<(), String>> {
        Box::pin(async move {
            self.message
                .ack()
                .await
                .map_err(|error| format!("cancellation acknowledgement failed: {error}"))
        })
    }

    fn retry(
        self: Box<Self>,
        delay: Option<Duration>,
    ) -> TaskCancellationFuture<'static, Result<(), String>> {
        Box::pin(async move {
            self.message
                .ack_with(jetstream::AckKind::Nak(delay))
                .await
                .map_err(|error| format!("cancellation acknowledgement retry failed: {error}"))
        })
    }
}

impl TaskCancellationAckConsumer for NatsTaskCancellationAckConsumer {
    fn next(
        &self,
    ) -> TaskCancellationFuture<'_, Result<Option<Box<dyn TaskCancellationAckDelivery>>, String>>
    {
        Box::pin(async move {
            let mut batch = self
                .consumer
                .batch()
                .max_messages(1)
                .expires(Duration::from_secs(1))
                .messages()
                .await
                .map_err(|error| format!("open cancellation acknowledgement batch: {error}"))?;
            match batch.next().await {
                Some(Ok(message)) => {
                    Ok(Some(Box::new(NatsTaskCancellationAckDelivery { message })
                        as Box<dyn TaskCancellationAckDelivery>))
                }
                Some(Err(error)) => {
                    Err(format!("cancellation acknowledgement pull failed: {error}"))
                }
                None => Ok(None),
            }
        })
    }
}

fn cancellation_ack_relay_message(payload: &[u8]) -> Option<ConductorRelayMessage> {
    tc::CancelTaskAck::decode(payload).ok()?;
    Some(ConductorRelayMessage {
        entity_type: EntityType::CancelTaskAck as i32,
        payload: payload.to_vec(),
        tenant_id: None,
        tenant_slug: None,
    })
}

/// Drain executor cancel-acks off the durable queue and forward each onto the
/// relay as a `CANCEL_TASK_ACK` envelope, **acking on forward** (the durability
/// boundary is the conductor, same as `drain_task_events`). A relay blip leaves
/// the ack un-acked so the work queue redelivers it; the server's confirmation
/// flip is idempotent, so a duplicate forward is harmless.
pub async fn drain_cancel_acks(
    consumer: jetstream::consumer::PullConsumer,
    relay_tx: mpsc::Sender<ConductorRelayMessage>,
    token: CancellationToken,
) {
    let mut messages = match consumer
        .stream()
        .max_messages_per_batch(16)
        .messages()
        .await
    {
        Ok(m) => m,
        Err(e) => {
            eprintln!("Failed to open cancel-ack consumer stream: {}", e);
            return;
        }
    };
    loop {
        let msg = tokio::select! {
            _ = token.cancelled() => break,
            next = messages.next() => match next {
                Some(Ok(m)) => m,
                Some(Err(e)) => {
                    eprintln!("cancel-ack pull error: {}", e);
                    continue;
                }
                None => break,
            },
        };
        // Validate before forwarding; poison messages are acknowledged and
        // dropped rather than redelivered forever.
        let Some(conductor_msg) = cancellation_ack_relay_message(&msg.payload) else {
            eprintln!("dropping undeserializable cancel-ack");
            let _ = msg.ack().await;
            continue;
        };
        match relay_tx.send(conductor_msg).await {
            Ok(()) => {
                if let Err(e) = msg.ack().await {
                    eprintln!("cancel-ack ack failed: {} (redelivery converges)", e);
                }
            }
            Err(e) => {
                // Relay outbound closed (cycle ending). NAK so the ack stays in
                // the durable queue and redelivers on the next cycle.
                eprintln!("Error forwarding cancel-ack: {} (no ack; redelivers)", e);
                let _ = msg.ack_with(jetstream::AckKind::Nak(None)).await;
                break;
            }
        }
    }
}

pub async fn drain_cancellation_ack_source(
    consumer: Arc<dyn TaskCancellationAckConsumer>,
    relay_tx: mpsc::Sender<ConductorRelayMessage>,
    token: CancellationToken,
) {
    loop {
        let delivery = tokio::select! {
            _ = token.cancelled() => break,
            delivery = consumer.next() => match delivery {
                Ok(Some(delivery)) => delivery,
                Ok(None) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(error) => {
                    eprintln!("cancellation acknowledgement pull failed: {error}");
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
            },
        };
        let Some(conductor_msg) = cancellation_ack_relay_message(delivery.payload()) else {
            eprintln!("dropping undeserializable cancellation acknowledgement");
            if let Err(error) = delivery.complete().await {
                eprintln!("failed to complete poison cancellation acknowledgement: {error}");
            }
            continue;
        };
        if let Err(error) = relay_tx.send(conductor_msg).await {
            eprintln!(
                "Error forwarding cancellation acknowledgement: {error} (pending; redelivers)"
            );
            let _ = delivery.retry(None).await;
            break;
        }
        if let Err(error) = delivery.complete().await {
            eprintln!(
                "cancellation acknowledgement completion failed: {error} (redelivery converges)"
            );
        }
    }
}

/// Publish a dispatched task into the durable task-dispatch work queue and,
/// **only after the publish ack**, emit the conductor's `Delivered` task event
/// onto the relay. Awaiting the ack is what sharpens `Delivered` from
/// "published to fire-and-forget core NATS" to "**durably staged** for an
/// executor": the `TaskDelivered` milestone the server publishes from this
/// event now means the work won't be lost even if no executor is up yet.
/// `delivered` carries no `executor_id` — no executor has picked it up.
fn validate_loop_dispatch_capability(
    loop_execution_context: Option<&tc::LoopExecutionContext>,
    capability: Option<&tc::LoopCapabilityDescriptor>,
) -> Result<()> {
    if loop_execution_context.is_none() {
        return Ok(());
    }
    tc::validate_loop_capability(capability).map_err(anyhow::Error::new)
}

/// **only after the publish acknowledgement**, stage the conductor's
/// `Delivered` TaskEvent in the selected durable TaskEvents role. The shared
/// TaskEvent source drain owns relay application settlement for this event just
/// like executor-authored lifecycle events.
pub async fn publish_dispatch_and_deliver(
    task_dispatch: &dyn TaskDispatchPublisher,
    task_events: &dyn TaskEventWriter,
    payload: Vec<u8>,
    task_instance_id: Uuid,
    task_id: Uuid,
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
    loop_execution_context: Option<tc::LoopExecutionContext>,
    loop_capability: Option<tc::LoopCapabilityDescriptor>,
) -> Result<()> {
    validate_loop_dispatch_capability(loop_execution_context.as_ref(), loop_capability.as_ref())?;
    let identity = format!("dispatch:{task_instance_id}");
    task_dispatch
        .stage(&identity, &payload)
        .await
        .map_err(anyhow::Error::msg)?;

    // Post-ack: emit `delivered` hand-off so the server publishes the
    // `TaskDelivered` milestone (durably-staged semantics). Authored directly on
    // the published task-coordination contract — no executor has picked the task
    // up yet, so `executor_id` is absent.
    let delivered = tc::TaskEvent {
        task_instance_id: task_instance_id.to_string(),
        task_id: task_id.to_string(),
        workflow_instance_id: workflow_instance_id.to_string(),
        workflow_id: workflow_id.to_string(),
        executor_id: None,
        loop_execution_context,
        kind: Some(tc::task_event::Kind::Delivered(
            tc::task_event::Delivered {},
        )),
    };
    let effect_id = task_event_effect_id(&delivered)?;
    let encoded = delivered.encode_to_vec();
    task_events
        .stage(&effect_id, &encoded)
        .await
        .map_err(anyhow::Error::msg)
}

/// Drain typed `TaskEvent`s from the selected durable source. Each exact
/// application identity remains pending until Server returns a terminal
/// `Applied | TenantExpired` settlement. Relay loss, Conductor restart, or a
/// crash after settlement but before source completion re-drives the same
/// identity and bytes; Server-side receipt deduplication prevents a second
/// lifecycle transition.
pub async fn drain_task_event_source(
    consumer: Arc<dyn TaskEventConsumer>,
    relay_tx: mpsc::Sender<ConductorRelayMessage>,
    projector: Arc<dyn TaskEventProjector>,
    token: CancellationToken,
) {
    loop {
        let delivery = tokio::select! {
            _ = token.cancelled() => break,
            next = consumer.next() => match next {
                Ok(Some(delivery)) => delivery,
                Ok(None) => continue,
                Err(error) => {
                    eprintln!("task-event pull error: {error}");
                    continue;
                }
            },
        };

        let mut task_event = match tc::TaskEvent::decode(delivery.payload()) {
            Ok(ev) => ev,
            Err(e) => {
                // Poison delivery is completed so it cannot redeliver forever.
                eprintln!("dropping undeserializable task event: {}", e);
                let _ = delivery.complete().await;
                continue;
            }
        };
        // Identity rides the wire as UUID strings. Parse the ids the drain acts
        // on once; a malformed id on an otherwise-decodable event is poison
        // (ack-drop) rather than an endless redelivery.
        let (event_wfi, event_tid) = match (
            Uuid::parse_str(&task_event.workflow_instance_id),
            Uuid::parse_str(&task_event.task_instance_id),
            Uuid::parse_str(&task_event.task_id),
        ) {
            (Ok(wfi), Ok(_), Ok(tid)) => (wfi, tid),
            _ => {
                eprintln!(
                    "dropping task event with malformed id(s): task_instance_id={:?}",
                    task_event.task_instance_id
                );
                let _ = delivery.complete().await;
                continue;
            }
        };
        println!(
            "Received TaskEvent from durable source: task_id={:?}, kind={:?}",
            task_event.task_instance_id, task_event.kind
        );

        let mut pending_self_patch = match projector.project(&mut task_event).await {
            TaskEventProjection::Forward(pending_self_patch) => pending_self_patch,
            TaskEventProjection::Retry(delay) => {
                let _ = delivery.retry(Some(delay)).await;
                continue;
            }
        };

        let (effect_id, conductor_msg) = match tracked_task_event_delivery_message(&task_event) {
            Ok(delivery) => delivery,
            Err(error) => {
                eprintln!("task-event settlement reservation failed: {error}");
                let _ = delivery.retry(None).await;
                continue;
            }
        };
        if let Err(error) = relay_tx.send(conductor_msg).await {
            cancel_relay_settlement(&effect_id);
            eprintln!("Error forwarding task event to conductor: {error} (pending; redelivers)");
            let _ = delivery.retry(None).await;
            break;
        }
        let settlement = tokio::select! {
            _ = token.cancelled() => {
                cancel_relay_settlement(&effect_id);
                Err(anyhow::anyhow!("relay cycle ended before TaskEvent settlement"))
            }
            settlement = await_relay_settlement(&effect_id) => settlement,
        };
        match settlement {
            Ok(RelaySettlementState::Applied | RelaySettlementState::TenantExpired) => {
                if let Err(error) = delivery.complete().await {
                    eprintln!("task-event completion failed: {error} (redelivery converges)");
                }
                if let Some(parsed) = pending_self_patch.take() {
                    projector
                        .after_forwarded(event_wfi, event_tid, parsed)
                        .await;
                }
            }
            Ok(RelaySettlementState::Unspecified) => {
                eprintln!("task-event received unspecified settlement; preserving source");
                let _ = delivery.retry(None).await;
            }
            Err(error) => {
                eprintln!("task-event settlement failed: {error} (pending; redelivers)");
                let _ = delivery.retry(None).await;
                break;
            }
        }
    }
}

/// Fresh all-NATS compatibility entry point used by existing focused laws.
pub async fn drain_task_events(
    consumer: jetstream::consumer::PullConsumer,
    relay_tx: mpsc::Sender<ConductorRelayMessage>,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    nats: async_nats::Client,
    token: CancellationToken,
) {
    let projector = Arc::new(RoleTaskEventProjector::all_nats(
        definition_repository,
        nats,
    ));
    drain_task_event_source(
        Arc::new(NatsTaskEventConsumer::new(consumer)),
        relay_tx,
        projector,
        token,
    )
    .await;
}

/// Ingress a self-patch parsed off a completion drain into the patch
/// pipeline: one row keyed `UUIDv5(instance, node_id)`, then relay (no new
/// tasks) or build (task-bearing `AddNode`s — jobs published onto the patch
/// build queue). Every outcome is logged; nothing here fails the completion,
/// which already forwarded and acked.
async fn fork_self_patch(
    repositories: &tickr_migrations::backend::WriterRepositoryBundle,
    patch_build_wakeup: &PatchBuildWakeupRole,
    workflow_instance_id: Uuid,
    task_id: Uuid,
    parsed: crate::patch_pipeline::ParsedPatch,
) {
    use crate::patch_pipeline::{process_patch, DefaultPatchRelaySender, PatchIngress};
    match process_patch(
        repositories,
        &DefaultPatchRelaySender,
        workflow_instance_id,
        // The emitting node's definition id is the author key — retried
        // completions re-run the same node, so they land on the same row.
        task_id,
        parsed,
        // Emitted from a task's reserved ctx patch output — a self-patch.
        crate::patch_pipeline::PatchProvenance::SelfEmitted,
    )
    .await
    {
        Ok(PatchIngress::Accepted {
            patch_key,
            build_jobs,
            ..
        }) => {
            println!(
                "self-patch {} ingressed for instance {} ({} build job(s))",
                patch_key,
                workflow_instance_id,
                build_jobs.len()
            );
            if !build_jobs.is_empty() {
                match patch_build_wakeup {
                    PatchBuildWakeupRole::Nats(nats) => {
                        if let Err(e) =
                            crate::patch_pipeline::publish_patch_build_jobs(nats, &build_jobs).await
                        {
                            eprintln!(
                                "self-patch {} build-job publish failed: {} \
                                 (row stays Building; stall-TTL backstop releases the instance)",
                                patch_key, e
                            );
                        }
                    }
                    PatchBuildWakeupRole::Selected(wakeups) => {
                        if !wakeups.notify(LifecyclePipeline::PatchBuild) {
                            eprintln!(
                                "self-patch {} Patch-build wakeup receiver closed \
                                 (SQL reconciler remains the durable backstop)",
                                patch_key
                            );
                        }
                    }
                }
            }
        }
        Ok(PatchIngress::RejectedInProgress {
            patch_key, reason, ..
        }) => {
            eprintln!(
                "self-patch {} rejected for instance {}: {}",
                patch_key, workflow_instance_id, reason
            );
        }
        Ok(PatchIngress::Replayed { row }) => {
            println!(
                "self-patch {} replayed (redelivered completion): status {}",
                row.patch_key, row.status
            );
        }
        Err(e) => {
            eprintln!(
                "self-patch ingress failed for instance {} node {}: {} \
                 (reshape lost; stall-TTL backstop releases the instance)",
                workflow_instance_id, task_id, e
            );
        }
    }
}

/// Get-or-create the dedicated liveness KV bucket with the spike-pinned config,
/// mirroring the executor's `ensure_liveness_bucket` exactly (the conductor may
/// boot before any executor has armed a key, so the consumer side ensures the
/// bucket — and thus its backing stream — exists before binding). `history: 1`
/// (`MaxMsgsPerSubject = 1`) and `limit_markers = Some(TTL)` flip on per-key TTL
/// and the subject-delete-marker emission; the marker TTL is the verdict-
/// durability window. Idempotent.
pub async fn ensure_liveness_bucket(nats: &async_nats::Client) -> Result<jetstream::kv::Store> {
    let js = jetstream::new(nats.clone());
    if let Ok(store) = js.get_key_value(LIVENESS_BUCKET).await {
        return Ok(store);
    }
    js.create_key_value(jetstream::kv::Config {
        bucket: LIVENESS_BUCKET.to_string(),
        history: 1,
        storage: jetstream::stream::StorageType::File,
        limit_markers: Some(LIVENESS_MARKER_TTL),
        ..Default::default()
    })
    .await
    .map_err(|e| anyhow::anyhow!("create liveness KV bucket: {}", e))
}

/// Bind the **single shared durable pull consumer** on the liveness bucket's
/// backing-stream wildcard (`$KV.<bucket>.>`). Bound once at startup, it holds
/// no per-task state — any conductor instance binding the same durable name
/// load-balances delivery, so the conductor stays stateless (the
/// `task_event_consumer` pattern). `get_or_create` is idempotent.
pub async fn liveness_marker_consumer(
    nats: &async_nats::Client,
) -> Result<jetstream::consumer::PullConsumer> {
    ensure_liveness_bucket(nats).await?;
    let js = jetstream::new(nats.clone());
    let stream = js
        .get_stream(format!("KV_{}", LIVENESS_BUCKET))
        .await
        .map_err(|e| anyhow::anyhow!("get liveness KV backing stream: {}", e))?;
    let consumer = stream
        .get_or_create_consumer(
            LIVENESS_MARKER_CONSUMER,
            jetstream::consumer::pull::Config {
                durable_name: Some(LIVENESS_MARKER_CONSUMER.to_string()),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                filter_subject: format!("$KV.{}.>", LIVENESS_BUCKET),
                // Bound redelivery so a marker whose handling was interrupted
                // (the conductor died mid-forward, or its NAK was lost as the
                // relay cycle tore the consumer down) is re-offered within
                // seconds rather than after the 30s JetStream default — a
                // liveness verdict should not wait half a minute to retry.
                // Safe to make short: forwarding is an in-memory relay send
                // acked immediately, so a successfully-handled marker is acked
                // well inside this window, and the server's idempotency guard
                // absorbs any rare duplicate forward.
                ack_wait: std::time::Duration::from_secs(5),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| anyhow::anyhow!("get_or_create liveness marker consumer: {}", e))?;
    Ok(consumer)
}

async fn reconciliation_nats<T, E, F>(operation: &str, future: F) -> Result<T>
where
    F: Future<Output = std::result::Result<T, E>>,
    E: std::fmt::Display,
{
    tokio::time::timeout(*RECONCILIATION_TIMEOUT, future)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "reconciliation timed out: {operation} after {:?}",
                *RECONCILIATION_TIMEOUT
            )
        })?
        .map_err(|error| anyhow::anyhow!("{operation}: {error}"))
}

async fn pickup_server_time(pickup: &jetstream::kv::Store) -> Result<i64> {
    reconciliation_nats(
        "write stable all-NATS pickup clock",
        pickup.put(TASK_PICKUP_CLOCK_KEY, Vec::new().into()),
    )
    .await?;
    let entry = reconciliation_nats(
        "read stable all-NATS pickup clock",
        pickup.entry(TASK_PICKUP_CLOCK_KEY),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("stable all-NATS pickup clock disappeared"))?;
    i64::try_from(entry.created.unix_timestamp_nanos() / 1_000_000)
        .map_err(|_| anyhow::anyhow!("NATS server time does not fit milliseconds"))
}

async fn load_pickup_record(
    pickup: &jetstream::kv::Store,
    key: &str,
) -> Result<Option<(TaskPickupRecord, u64)>> {
    let Some(entry) = reconciliation_nats("load all-NATS pickup record", pickup.entry(key)).await?
    else {
        return Ok(None);
    };
    let record = serde_json::from_slice(&entry.value)
        .map_err(|error| anyhow::anyhow!("decode pickup outcome `{key}`: {error}"))?;
    Ok(Some((record, entry.revision)))
}

async fn update_pickup_record(
    pickup: &jetstream::kv::Store,
    key: &str,
    record: &TaskPickupRecord,
    revision: u64,
) -> Result<()> {
    let bytes = serde_json::to_vec(record)
        .map_err(|error| anyhow::anyhow!("encode pickup outcome `{key}`: {error}"))?;
    reconciliation_nats(
        "conditionally update all-NATS pickup record",
        pickup.update(key, bytes.into(), revision),
    )
    .await
    .map(|_| ())
}

async fn put_active_generation(
    active: &jetstream::kv::Store,
    key: &str,
    generation: i64,
) -> Result<()> {
    reconciliation_nats(
        "put all-NATS active pickup generation",
        active.put(key, generation.to_string().into()),
    )
    .await
    .map(|_| ())
}

async fn delete_active_generation(
    active: &jetstream::kv::Store,
    key: &str,
    generation: i64,
) -> Result<()> {
    let Some(entry) = reconciliation_nats(
        "read all-NATS active pickup generation before cleanup",
        active.entry(key),
    )
    .await?
    else {
        return Ok(());
    };
    if std::str::from_utf8(&entry.value)
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        != Some(generation)
    {
        return Ok(());
    }
    reconciliation_nats(
        "delete settled all-NATS active pickup generation",
        active.delete(key),
    )
    .await
}

fn unhealthy_event(record: &TaskPickupRecord) -> Result<Vec<u8>> {
    let task = tc::TaskDispatch::decode(&record.payload[..])
        .map_err(|error| anyhow::anyhow!("decode due TaskDispatch: {error}"))?;
    Ok(tc::TaskEvent {
        task_instance_id: task.task_instance_id,
        task_id: task.task_id,
        workflow_instance_id: task.workflow_instance_id,
        workflow_id: task.workflow_id,
        executor_id: None,
        loop_execution_context: task.loop_execution_context,
        kind: Some(tc::task_event::Kind::Unhealthy(
            tc::task_event::Unhealthy {},
        )),
    }
    .encode_to_vec())
}

async fn reconcile_pickup_outcome(
    task_events: &dyn TaskEventWriter,
    pickup: &jetstream::kv::Store,
    active: &jetstream::kv::Store,
    key: &str,
    generation: i64,
    server_time_ms: i64,
) -> Result<bool> {
    let Some((mut record, revision)) = load_pickup_record(pickup, key).await? else {
        delete_active_generation(active, key, generation).await?;
        return Ok(false);
    };
    if record.pickup_generation != generation {
        delete_active_generation(active, key, generation).await?;
        return Ok(false);
    }
    if !record.needs_active_reconciliation() {
        delete_active_generation(active, key, generation).await?;
        return Ok(false);
    }
    if record.liveness_is_due(server_time_ms) {
        let event = unhealthy_event(&record)?;
        if record.elect_due_liveness(server_time_ms, &event) == ElectionDecision::Won
            && update_pickup_record(pickup, key, &record, revision)
                .await
                .is_err()
        {
            return Ok(true);
        }
    }

    for _ in 0..OUTCOME_ELECTION_RETRIES {
        let Some((mut record, revision)) = load_pickup_record(pickup, key).await? else {
            delete_active_generation(active, key, generation).await?;
            return Ok(false);
        };
        if record.pickup_generation != generation {
            delete_active_generation(active, key, generation).await?;
            return Ok(false);
        }
        if !record.needs_active_reconciliation() {
            delete_active_generation(active, key, generation).await?;
            return Ok(false);
        }
        let Some(elected) = record.terminal.as_mut() else {
            return Ok(true);
        };
        let event = elected.event.clone();
        let identity = format!("{}.terminal", record.dispatch_key);
        reconciliation_nats(
            "stage elected all-NATS terminal TaskEvent",
            task_events.stage(&identity, &event),
        )
        .await?;
        record
            .terminal
            .as_mut()
            .expect("elected outcome was checked above")
            .event_enqueued = true;
        if update_pickup_record(pickup, key, &record, revision)
            .await
            .is_ok()
        {
            delete_active_generation(active, key, generation).await?;
            return Ok(false);
        }
    }
    Err(anyhow::anyhow!(
        "terminal TaskEvent enqueue kept losing conditional updates for `{key}`"
    ))
}

async fn bootstrap_active_index(
    js: &jetstream::Context,
    active: &jetstream::kv::Store,
) -> Result<()> {
    let identity = reconciliation_nats(
        "open all-NATS formation identity bucket for active-index bootstrap",
        js.get_key_value(FORMATION_IDENTITY_BUCKET),
    )
    .await?;
    if reconciliation_nats(
        "read all-NATS active-index bootstrap marker",
        identity.get(TASK_PICKUP_ACTIVE_BOOTSTRAP_KEY),
    )
    .await?
    .is_some()
    {
        return Ok(());
    }

    let stream = reconciliation_nats(
        "open all-NATS pickup stream for filtered bootstrap",
        js.get_stream(format!("KV_{TASK_PICKUP_BUCKET}")),
    )
    .await?;
    let consumer = reconciliation_nats(
        "create filtered all-NATS active-index bootstrap consumer",
        stream.create_consumer(jetstream::consumer::push::OrderedConfig {
            deliver_subject: js.client().new_inbox(),
            description: Some("all-NATS active-index-v1 bootstrap".to_owned()),
            filter_subject: format!("$KV.{TASK_PICKUP_BUCKET}.dispatch.>"),
            deliver_policy: jetstream::consumer::DeliverPolicy::LastPerSubject,
            ..Default::default()
        }),
    )
    .await?;
    let pending = consumer.cached_info().num_pending;
    let consumer_name = consumer.cached_info().name.clone();
    let mut messages = reconciliation_nats(
        "open filtered active-index bootstrap delivery",
        consumer.messages(),
    )
    .await?;
    let scan_result = async {
        for _ in 0..pending {
            let message = tokio::time::timeout(*RECONCILIATION_TIMEOUT, messages.next())
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "read filtered active-index bootstrap snapshot exceeded {:?}",
                        *RECONCILIATION_TIMEOUT
                    )
                })?
                .ok_or_else(|| {
                    anyhow::anyhow!("filtered active-index bootstrap ended before snapshot barrier")
                })?
                .map_err(|error| anyhow::anyhow!("read active-index bootstrap: {error}"))?;
            if message
                .headers
                .as_ref()
                .and_then(|headers| headers.get(KV_OPERATION_HEADER))
                .is_some_and(|operation| matches!(operation.as_str(), "DEL" | "PURGE"))
            {
                continue;
            }
            let record: TaskPickupRecord = serde_json::from_slice(&message.payload)
                .map_err(|error| anyhow::anyhow!("decode bootstrap pickup record: {error}"))?;
            if record.needs_active_reconciliation() {
                put_active_generation(active, &record.dispatch_key, record.pickup_generation)
                    .await?;
            }
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    let delete_result = reconciliation_nats(
        "delete filtered all-NATS active-index bootstrap consumer",
        stream.delete_consumer(&consumer_name),
    )
    .await
    .map(|_| ());
    scan_result?;
    delete_result?;
    reconciliation_nats(
        "write all-NATS active-index bootstrap completion marker",
        identity.put(
            TASK_PICKUP_ACTIVE_BOOTSTRAP_KEY,
            b"complete".to_vec().into(),
        ),
    )
    .await?;
    Ok(())
}

#[derive(Debug)]
enum ActiveIndexUpdate {
    Put(String, i64),
    Delete(String),
}

struct ActiveIndexWatcher {
    stream: jetstream::stream::Stream,
    consumer_name: String,
    messages: jetstream::consumer::push::Ordered,
    prefix: String,
    initial_pending: u64,
}

impl ActiveIndexWatcher {
    async fn create(js: &jetstream::Context) -> Result<Self> {
        Self::create_with_inactive_threshold(js, ACTIVE_INDEX_WATCHER_INACTIVE_THRESHOLD).await
    }

    async fn create_with_inactive_threshold(
        js: &jetstream::Context,
        inactive_threshold: Duration,
    ) -> Result<Self> {
        let stream = reconciliation_nats(
            "open all-NATS active-index stream for watcher",
            js.get_stream(format!("KV_{TASK_PICKUP_ACTIVE_BUCKET}")),
        )
        .await?;
        let prefix = format!("$KV.{TASK_PICKUP_ACTIVE_BUCKET}.");
        let consumer = reconciliation_nats(
            "create all-NATS active-index watcher",
            stream.create_consumer(jetstream::consumer::push::OrderedConfig {
                deliver_subject: js.client().new_inbox(),
                description: Some("all-NATS active pickup deadline watcher".to_owned()),
                filter_subject: format!("{prefix}dispatch.>"),
                deliver_policy: jetstream::consumer::DeliverPolicy::LastPerSubject,
                ..Default::default()
            }),
        )
        .await?;
        if inactive_threshold != ACTIVE_INDEX_WATCHER_INACTIVE_THRESHOLD {
            let mut config = consumer.cached_info().config.clone();
            config.name = Some(consumer.cached_info().name.clone());
            config.inactive_threshold = inactive_threshold;
            reconciliation_nats(
                "configure all-NATS active-index watcher inactivity",
                stream.update_consumer(config),
            )
            .await?;
        }
        let initial_pending = consumer.cached_info().num_pending;
        let consumer_name = consumer.cached_info().name.clone();
        let messages = reconciliation_nats(
            "open all-NATS active-index watcher delivery",
            consumer.messages(),
        )
        .await?;
        Ok(Self {
            stream,
            consumer_name,
            messages,
            prefix,
            initial_pending,
        })
    }

    async fn next(&mut self) -> Result<Option<ActiveIndexUpdate>> {
        let Some(message) = self.messages.next().await else {
            return Ok(None);
        };
        let message = message
            .map_err(|error| anyhow::anyhow!("read all-NATS active-index watcher: {error}"))?;
        let key = message
            .subject
            .as_str()
            .strip_prefix(&self.prefix)
            .ok_or_else(|| anyhow::anyhow!("active-index watcher delivered an alien subject"))?
            .to_owned();
        let deleted = message
            .headers
            .as_ref()
            .and_then(|headers| headers.get(KV_OPERATION_HEADER))
            .is_some_and(|operation| matches!(operation.as_str(), "DEL" | "PURGE"));
        if deleted {
            return Ok(Some(ActiveIndexUpdate::Delete(key)));
        }
        let generation = std::str::from_utf8(&message.payload)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .ok_or_else(|| anyhow::anyhow!("active-index generation is not a signed integer"))?;
        Ok(Some(ActiveIndexUpdate::Put(key, generation)))
    }

    async fn delete(self) -> Result<()> {
        reconciliation_nats(
            "delete all-NATS active-index watcher",
            self.stream.delete_consumer(&self.consumer_name),
        )
        .await
        .map(|_| ())
    }
}

fn active_batch(active: &BTreeMap<String, i64>, cursor: &Option<String>) -> Vec<(String, i64)> {
    if active.is_empty() {
        return Vec::new();
    }
    let mut batch = Vec::with_capacity(OUTCOME_SWEEP_BATCH.min(active.len()));
    if let Some(cursor) = cursor {
        batch.extend(
            active
                .range((Bound::Excluded(cursor.clone()), Bound::Unbounded))
                .take(OUTCOME_SWEEP_BATCH)
                .map(|(key, generation)| (key.clone(), *generation)),
        );
    } else {
        batch.extend(
            active
                .iter()
                .take(OUTCOME_SWEEP_BATCH)
                .map(|(key, generation)| (key.clone(), *generation)),
        );
    }
    if batch.len() < OUTCOME_SWEEP_BATCH {
        let remaining = OUTCOME_SWEEP_BATCH - batch.len();
        let upper = cursor
            .as_ref()
            .map_or(Bound::Unbounded, |cursor| Bound::Included(cursor.clone()));
        batch.extend(
            active
                .range((Bound::Unbounded, upper))
                .take(remaining)
                .map(|(key, generation)| (key.clone(), *generation)),
        );
    }
    batch
}

#[cfg(test)]
mod active_reconciliation_tests {
    use super::{
        active_batch, bootstrap_active_index, pickup_server_time, ActiveIndexWatcher, BTreeMap,
        TaskPickupRecord, ACTIVE_INDEX_WATCHER_INACTIVE_THRESHOLD,
        DEFAULT_RECONCILIATION_TIMEOUT_MS, OUTCOME_SWEEP_BATCH, TASK_PICKUP_ACTIVE_BUCKET,
        TASK_PICKUP_BUCKET, TASK_PICKUP_CLOCK_KEY,
    };
    use async_nats::jetstream;
    use futures::{stream, StreamExt};
    use std::time::{Duration, Instant};
    use testcontainers_modules::nats::{Nats, NatsServerCmd};
    use testcontainers_modules::testcontainers::runners::AsyncRunner;
    use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
    use tickr_proto::coord::all_nats::{LivenessArmState, SourceAckState};

    async fn start_nats() -> Option<(ContainerAsync<Nats>, async_nats::Client)> {
        let cmd = NatsServerCmd::default().with_jetstream();
        let container = Nats::default()
            .with_cmd(&cmd)
            .with_tag("2.14.2")
            .start()
            .await
            .ok()?;
        let port = container.get_host_port_ipv4(4222).await.ok()?;
        let url = format!("nats://127.0.0.1:{port}");
        for _ in 0..50 {
            if let Ok(client) = async_nats::connect(&url).await {
                return Some((container, client));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        None
    }

    fn pickup_record(key: &str, arm: LivenessArmState) -> TaskPickupRecord {
        TaskPickupRecord {
            dispatch_key: key.to_owned(),
            payload: vec![1],
            pickup_generation: 7,
            owner: "executor".to_owned(),
            liveness_deadline_ms: i64::MAX,
            assigned_event: vec![2],
            assigned_staged: true,
            liveness_armed: arm,
            source_completed: SourceAckState::Completed,
            started_event: Some(vec![3]),
            terminal: None,
            rejected_reason: None,
        }
    }

    #[test]
    fn active_batches_are_bounded_and_advance_then_wrap() {
        let active = (0..(OUTCOME_SWEEP_BATCH + 2))
            .map(|index| (format!("dispatch.{index:03}"), 1))
            .collect::<BTreeMap<_, _>>();
        let first = active_batch(&active, &None);
        assert_eq!(first.len(), OUTCOME_SWEEP_BATCH);
        let cursor = first.last().map(|(key, _)| key.clone());
        let second = active_batch(&active, &cursor);
        assert_eq!(second[0].0, format!("dispatch.{OUTCOME_SWEEP_BATCH:03}"));
        assert_eq!(
            second[1].0,
            format!("dispatch.{:03}", OUTCOME_SWEEP_BATCH + 1)
        );
        assert_eq!(second.len(), OUTCOME_SWEEP_BATCH);
    }

    #[test]
    fn reconciliation_timeout_default_is_five_seconds() {
        assert_eq!(DEFAULT_RECONCILIATION_TIMEOUT_MS, 5_000);
    }

    #[tokio::test]
    async fn stable_server_clock_retains_one_bounded_subject() {
        let Some((_container, nats)) = start_nats().await else {
            return;
        };
        crate::all_nats_formation::admit_and_provision(&nats)
            .await
            .expect("all-NATS formation");
        let js = jetstream::new(nats);
        let pickup = js
            .get_key_value(TASK_PICKUP_BUCKET)
            .await
            .expect("pickup bucket");
        let mut stream = js
            .get_stream(format!("KV_{TASK_PICKUP_BUCKET}"))
            .await
            .expect("pickup stream");
        let baseline = stream
            .info()
            .await
            .expect("baseline stream info")
            .state
            .clone();

        let mut last = None;
        for _ in 0..10_000 {
            // NATS owns the timestamp, but its wall clock may be corrected
            // backwards. The contract is server authority and bounded storage,
            // not a client-inferred monotonic clock.
            last = Some(pickup_server_time(&pickup).await.expect("NATS clock"));
        }
        let last = last.expect("clock sample");

        let clock = pickup
            .entry(TASK_PICKUP_CLOCK_KEY)
            .await
            .expect("read clock")
            .expect("clock remains current");
        assert_eq!(
            last,
            i64::try_from(clock.created.unix_timestamp_nanos() / 1_000_000)
                .expect("clock timestamp fits")
        );
        let state = stream
            .info()
            .await
            .expect("final stream info")
            .state
            .clone();
        assert_eq!(state.messages, 1);
        assert_eq!(state.subjects_count, 1);
        assert!(state.bytes <= baseline.bytes + 4 * 1024);
    }

    #[tokio::test]
    async fn active_watchers_reap_stale_consumers_and_delete_cleanly() {
        let Some((_container, nats)) = start_nats().await else {
            return;
        };
        crate::all_nats_formation::admit_and_provision(&nats)
            .await
            .expect("all-NATS formation");
        let js = jetstream::new(nats);
        let mut stream = js
            .get_stream(format!("KV_{TASK_PICKUP_ACTIVE_BUCKET}"))
            .await
            .expect("active-index stream");

        let stale =
            ActiveIndexWatcher::create_with_inactive_threshold(&js, Duration::from_millis(100))
                .await
                .expect("short-lived active watcher");
        let stale_info = stream
            .consumer_info(&stale.consumer_name)
            .await
            .expect("short-lived watcher info");
        assert_eq!(
            stale_info.config.inactive_threshold,
            Duration::from_millis(100)
        );
        let replacement = ActiveIndexWatcher::create(&js)
            .await
            .expect("replacement active watcher");
        let replacement_info = stream
            .consumer_info(&replacement.consumer_name)
            .await
            .expect("replacement watcher info");
        assert_eq!(
            replacement_info.config.inactive_threshold,
            ACTIVE_INDEX_WATCHER_INACTIVE_THRESHOLD
        );
        assert_eq!(
            stream
                .info()
                .await
                .expect("two watcher state")
                .state
                .consumer_count,
            2
        );

        drop(stale);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if stream
                    .info()
                    .await
                    .expect("watcher reap state")
                    .state
                    .consumer_count
                    == 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("stale watcher is reaped");
        replacement.delete().await.expect("delete live watcher");
        assert_eq!(
            stream
                .info()
                .await
                .expect("deleted watcher state")
                .state
                .consumer_count,
            0
        );
    }

    #[tokio::test]
    async fn filtered_bootstrap_ignores_one_hundred_thousand_clock_subjects() {
        let Some((_container, nats)) = start_nats().await else {
            return;
        };
        crate::all_nats_formation::admit_and_provision(&nats)
            .await
            .expect("all-NATS formation");
        let js = jetstream::new(nats);
        stream::iter(0..100_000_u32)
            .for_each_concurrent(Some(512), |index| {
                let js = js.clone();
                async move {
                    js.publish(
                        format!("$KV.{TASK_PICKUP_BUCKET}.watchdog.clock.{index}"),
                        Vec::new().into(),
                    )
                    .await
                    .expect("publish historical clock debris")
                    .await
                    .expect("store historical clock debris");
                }
            })
            .await;
        let pickup = js
            .get_key_value(TASK_PICKUP_BUCKET)
            .await
            .expect("pickup bucket");
        for (key, arm) in [
            ("dispatch.preparing", LivenessArmState::Preparing),
            ("dispatch.armed", LivenessArmState::Armed),
        ] {
            pickup
                .put(
                    key,
                    serde_json::to_vec(&pickup_record(key, arm))
                        .expect("encode bootstrap pickup")
                        .into(),
                )
                .await
                .expect("seed bootstrap pickup");
        }
        let active = js
            .get_key_value(TASK_PICKUP_ACTIVE_BUCKET)
            .await
            .expect("active-index bucket");
        let started = Instant::now();
        bootstrap_active_index(&js, &active)
            .await
            .expect("filtered bootstrap");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "filtered bootstrap exceeded five seconds"
        );
        assert_eq!(
            active
                .get("dispatch.preparing")
                .await
                .expect("read preparing bootstrap"),
            Some(b"7".to_vec().into())
        );
        assert_eq!(
            active
                .get("dispatch.armed")
                .await
                .expect("read armed bootstrap"),
            Some(b"7".to_vec().into())
        );
        let mut pickup_stream = js
            .get_stream(format!("KV_{TASK_PICKUP_BUCKET}"))
            .await
            .expect("pickup stream");
        assert_eq!(
            pickup_stream
                .info()
                .await
                .expect("post-bootstrap pickup stream")
                .state
                .consumer_count,
            0
        );
    }
}

async fn run_all_nats_pickup_deadlines(
    nats: async_nats::Client,
    task_events: Arc<dyn TaskEventWriter>,
    token: CancellationToken,
) -> Result<()> {
    let js = jetstream::new(nats.clone());
    let pickup = reconciliation_nats(
        "open all-NATS pickup store for deadline reconciliation",
        js.get_key_value(TASK_PICKUP_BUCKET),
    )
    .await?;
    let active = reconciliation_nats(
        "open all-NATS active-index store for deadline reconciliation",
        js.get_key_value(TASK_PICKUP_ACTIVE_BUCKET),
    )
    .await?;
    bootstrap_active_index(&js, &active).await?;

    let mut watcher = ActiveIndexWatcher::create(&js).await?;
    let mut active_set = BTreeMap::new();
    for _ in 0..watcher.initial_pending {
        match tokio::time::timeout(*RECONCILIATION_TIMEOUT, watcher.next())
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "active-index watcher snapshot barrier exceeded {:?}",
                    *RECONCILIATION_TIMEOUT
                )
            })??
            .ok_or_else(|| anyhow::anyhow!("active-index watcher ended before snapshot barrier"))?
        {
            ActiveIndexUpdate::Put(key, generation) => {
                active_set.insert(key, generation);
            }
            ActiveIndexUpdate::Delete(key) => {
                active_set.remove(&key);
            }
        }
    }

    let marker_consumer = reconciliation_nats(
        "create all-NATS advisory liveness marker consumer",
        liveness_marker_consumer(&nats),
    )
    .await?;
    let mut markers = reconciliation_nats(
        "open all-NATS advisory liveness marker delivery",
        marker_consumer
            .stream()
            .max_messages_per_batch(OUTCOME_SWEEP_BATCH)
            .messages(),
    )
    .await?;
    let mut wake = tokio::time::interval(RECONCILIATION_WAKE_INTERVAL);
    let mut safety = tokio::time::interval(RECONCILIATION_SAFETY_INTERVAL);
    let mut reconciliation_pending = !active_set.is_empty();
    let mut cursor = None;

    let result = loop {
        tokio::select! {
            _ = token.cancelled() => break Ok(()),
            update = watcher.next() => {
                match update? {
                    Some(ActiveIndexUpdate::Put(key, generation)) => {
                        active_set.insert(key, generation);
                        reconciliation_pending = true;
                    }
                    Some(ActiveIndexUpdate::Delete(key)) => {
                        active_set.remove(&key);
                    }
                    None => break Err(anyhow::anyhow!("all-NATS active-index watcher ended")),
                }
            }
            marker = markers.next() => {
                match marker {
                    Some(Ok(marker)) => {
                        reconciliation_nats(
                            "acknowledge all-NATS advisory liveness marker",
                            marker.ack(),
                        )
                        .await?;
                        reconciliation_pending = true;
                    }
                    Some(Err(error)) => {
                        break Err(anyhow::anyhow!("read advisory liveness marker: {error}"));
                    }
                    None => break Err(anyhow::anyhow!("advisory liveness marker delivery ended")),
                }
            }
            _ = safety.tick(), if !active_set.is_empty() => {
                reconciliation_pending = true;
            }
            _ = wake.tick(), if reconciliation_pending => {
                reconciliation_pending = false;
                let batch = active_batch(&active_set, &cursor);
                if !batch.is_empty() {
                    let server_time_ms = pickup_server_time(&pickup).await?;
                    for (key, generation) in batch {
                        cursor = Some(key.clone());
                        if !reconcile_pickup_outcome(
                            task_events.as_ref(),
                            &pickup,
                            &active,
                            &key,
                            generation,
                            server_time_ms,
                        )
                        .await?
                        {
                            active_set.remove(&key);
                        }
                    }
                }
            }
        }
    };
    let delete_result = watcher.delete().await;
    result?;
    delete_result
}

pub async fn drain_attempt_outcomes(
    nats: async_nats::Client,
    _consumer: Option<jetstream::consumer::PullConsumer>,
    token: CancellationToken,
) {
    let task_events = Arc::new(NatsTaskEventWriter::new(&nats));
    if let Err(error) = task_events.prepare().await {
        eprintln!("prepare all-NATS TaskEvents writer: {error}");
        return;
    }
    if let Err(error) = run_all_nats_pickup_deadlines(nats, task_events, token).await {
        eprintln!("all-NATS pickup deadline reconciliation failed: {error}");
    }
}

pub async fn drain_attempt_outcomes_with_writer(
    nats: async_nats::Client,
    _consumer: Option<jetstream::consumer::PullConsumer>,
    task_events: Arc<dyn TaskEventWriter>,
    token: CancellationToken,
) {
    if let Err(error) = run_all_nats_pickup_deadlines(nats, task_events, token).await {
        eprintln!("all-NATS pickup deadline reconciliation failed: {error}");
    }
}

/// Sends a workflow build update through the relay system

/// Self-healing wrapper around the relay stream. Retries the connect+stream
/// loop on any error so that startup ordering against the Control-plane Conductor relay
/// (and transient mid-flight drops) doesn't leave the conductor wedged.
#[derive(Clone)]
enum TaskEventRoles {
    AllNats,
    Selected {
        consumer: Arc<dyn TaskEventConsumer>,
        writer: Arc<dyn TaskEventWriter>,
    },
}
#[derive(Clone)]
enum TaskDispatchRole {
    AllNats,
    Selected(Arc<dyn TaskDispatchPublisher>),
}
#[derive(Clone)]
enum TaskCancellationRoles {
    AllNats,
    Selected {
        publisher: Arc<dyn TaskCancellationPublisher>,
        acknowledgements: Arc<dyn TaskCancellationAckConsumer>,
    },
}
#[derive(Clone)]
enum CompactionStagingRole {
    AllNats,
    Selected(Arc<dyn CompactionStaging>),
}

async fn rebuild_gate_index_for_reconnect(
    client: &DispatchGatesClient,
    tenant: TenantId,
) -> Result<()> {
    let count = crate::gate_index_lifecycle::rebuild_from_server(client, tenant)
        .await
        .map_err(|error| anyhow::anyhow!("gate-index projection rebuild failed: {error}"))?;
    if count > 0 {
        println!("gate_index rebuild: repopulated {count} dispatched gate(s) from Server");
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LivenessDeadlineSelection {
    AllNatsPickupDeadlines,
    RoleOwned,
}

pub async fn run_streaming(
    shutdown_token: CancellationToken,
    relay_config: ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    signal_applied_notifier: Arc<dyn SignalAppliedNotifier>,
    gate_snapshot_client: DispatchGatesClient,
    tenant: TenantId,
    liveness_deadlines: LivenessDeadlineSelection,
) -> Result<()> {
    run_streaming_with_role_selection(
        shutdown_token,
        relay_config,
        definition_repository,
        signal_applied_notifier,
        gate_snapshot_client,
        tenant,
        liveness_deadlines,
        TaskEventRoles::AllNats,
        TaskDispatchRole::AllNats,
        TaskCancellationRoles::AllNats,
        CompactionStagingRole::AllNats,
        None,
        None,
    )
    .await
}

pub async fn run_streaming_with_task_events(
    shutdown_token: CancellationToken,
    relay_config: ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    task_event_consumer: Arc<dyn TaskEventConsumer>,
    task_event_writer: Arc<dyn TaskEventWriter>,
    signal_applied_notifier: Arc<dyn SignalAppliedNotifier>,
    gate_snapshot_client: DispatchGatesClient,
    tenant: TenantId,
    liveness_deadlines: LivenessDeadlineSelection,
) -> Result<()> {
    run_streaming_with_role_selection(
        shutdown_token,
        relay_config,
        definition_repository,
        signal_applied_notifier,
        gate_snapshot_client,
        tenant,
        liveness_deadlines,
        TaskEventRoles::Selected {
            consumer: task_event_consumer,
            writer: task_event_writer,
        },
        TaskDispatchRole::AllNats,
        TaskCancellationRoles::AllNats,
        CompactionStagingRole::AllNats,
        None,
        None,
    )
    .await
}
pub async fn run_streaming_with_roles(
    shutdown_token: CancellationToken,
    relay_config: ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    task_event_consumer: Arc<dyn TaskEventConsumer>,
    task_event_writer: Arc<dyn TaskEventWriter>,
    task_dispatch: Arc<dyn TaskDispatchPublisher>,
    task_cancellation: Arc<dyn TaskCancellationPublisher>,
    cancellation_acknowledgements: Arc<dyn TaskCancellationAckConsumer>,
    compaction_staging: Arc<dyn CompactionStaging>,
    scope_store: Arc<dyn ScopeStore>,
    lifecycle_wakeups: LifecycleWakeups,
    signal_applied_notifier: Arc<dyn SignalAppliedNotifier>,
    gate_snapshot_client: DispatchGatesClient,
    tenant: TenantId,
    liveness_deadlines: LivenessDeadlineSelection,
) -> Result<()> {
    run_streaming_with_role_selection(
        shutdown_token,
        relay_config,
        definition_repository,
        signal_applied_notifier,
        gate_snapshot_client,
        tenant,
        liveness_deadlines,
        TaskEventRoles::Selected {
            consumer: task_event_consumer,
            writer: task_event_writer,
        },
        TaskDispatchRole::Selected(task_dispatch),
        TaskCancellationRoles::Selected {
            publisher: task_cancellation,
            acknowledgements: cancellation_acknowledgements,
        },
        CompactionStagingRole::Selected(compaction_staging),
        Some(scope_store),
        Some(lifecycle_wakeups),
    )
    .await
}

async fn install_relay_recipient_fence(
    repositories: &tickr_migrations::backend::WriterRepositoryBundle,
    relay_config: &ControlPlaneRelayConfig,
) -> Result<tickr_migrations::definition_repository::RelayRecipientFence> {
    use tickr_migrations::definition_repository::GuestMutationLifecycle;

    let guest = authoritative_guest_admission()?;
    let (expiry_operation_id, drain_deadline, lease_deadline, lifecycle) = match guest {
        Some(guest) => {
            let lease_deadline = DateTime::parse_from_rfc3339(&guest.lease_deadline)
                .context("Guest lease deadline is malformed")?
                .with_timezone(&Utc);
            (
                Uuid::parse_str(&guest.expiry_operation_id)
                    .context("Guest Expiry operation identity is malformed")?,
                DateTime::parse_from_rfc3339(&guest.drain_deadline)
                    .context("Guest drain deadline is malformed")?
                    .with_timezone(&Utc),
                Some(lease_deadline),
                Some(if Utc::now() >= lease_deadline {
                    GuestMutationLifecycle::Draining
                } else {
                    GuestMutationLifecycle::Active
                }),
            )
        }
        None => (
            Uuid::nil(),
            DateTime::parse_from_rfc3339("9999-12-31T23:59:59Z")
                .expect("recipient-fence sentinel is valid RFC3339")
                .with_timezone(&Utc),
            None,
            None,
        ),
    };
    repositories
        .install_relay_recipient_fence(
            Uuid::parse_str(relay_config.tenant_id())
                .context("relay TenantId is malformed before recipient-fence installation")?,
            relay_config.tenant_slug(),
            expiry_operation_id,
            drain_deadline,
            lease_deadline,
            lifecycle,
        )
        .await
        .context("install durable relay recipient fence")
}
async fn run_streaming_with_role_selection(
    shutdown_token: CancellationToken,
    relay_config: ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    signal_applied_notifier: Arc<dyn SignalAppliedNotifier>,
    gate_snapshot_client: DispatchGatesClient,
    tenant: TenantId,
    liveness_deadlines: LivenessDeadlineSelection,
    task_events: TaskEventRoles,
    task_dispatch: TaskDispatchRole,
    task_cancellation: TaskCancellationRoles,
    compaction_staging: CompactionStagingRole,
    scope_store: Option<Arc<dyn ScopeStore>>,
    lifecycle_wakeups: Option<LifecycleWakeups>,
) -> Result<()> {
    use std::time::{Duration, Instant};

    const INITIAL_BACKOFF_MS: u64 = 250;
    const MAX_BACKOFF_MS: u64 = 5_000;
    const STABLE_THRESHOLD: Duration = Duration::from_secs(5);

    let mut backoff_ms = INITIAL_BACKOFF_MS;
    let _recipient_fence =
        install_relay_recipient_fence(definition_repository.as_ref(), &relay_config).await?;

    loop {
        if shutdown_token.is_cancelled() {
            return Ok(());
        }

        if let Err(error) = rebuild_gate_index_for_reconnect(&gate_snapshot_client, tenant).await {
            eprintln!(
                "Conductor relay projection rebuild failed: {error}; retrying in {backoff_ms}ms..."
            );
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                _ = shutdown_token.cancelled() => return Ok(()),
            }
            backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
            continue;
        }

        let started = Instant::now();
        match try_run_streaming(
            shutdown_token.clone(),
            &relay_config,
            Arc::clone(&definition_repository),
            Arc::clone(&signal_applied_notifier),
            liveness_deadlines,
            task_events.clone(),
            task_dispatch.clone(),
            task_cancellation.clone(),
            compaction_staging.clone(),
            scope_store.clone(),
            lifecycle_wakeups.clone(),
        )
        .await
        {
            Ok(()) => {
                if shutdown_token.is_cancelled() {
                    return Ok(());
                }
                eprintln!("Conductor relay stream ended; reconnecting...");
            }
            Err(e) => {
                eprintln!(
                    "Conductor relay error: {}; reconnecting in {}ms...",
                    e, backoff_ms
                );
            }
        }

        // Reset backoff if the previous attempt held the connection long enough
        // to count as "stable" — keeps recovery snappy after a one-off blip.
        if started.elapsed() >= STABLE_THRESHOLD {
            backoff_ms = INITIAL_BACKOFF_MS;
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            _ = shutdown_token.cancelled() => return Ok(()),
        }
        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
    }
}

/// One attempt at the bidirectional relay stream. Returns when the stream ends
/// or a transport error occurs. Caller (`run_streaming`) decides whether to retry.
async fn try_run_streaming(
    shutdown_token: CancellationToken,
    relay_config: &ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    signal_applied_notifier: Arc<dyn SignalAppliedNotifier>,
    liveness_deadlines: LivenessDeadlineSelection,
    task_events: TaskEventRoles,
    task_dispatch: TaskDispatchRole,
    task_cancellation: TaskCancellationRoles,
    compaction_staging: CompactionStagingRole,
    scope_store: Option<Arc<dyn ScopeStore>>,
    lifecycle_wakeups: Option<LifecycleWakeups>,
) -> Result<()> {
    clear_relay_settlements();
    let _settlement_cycle = RelaySettlementCycleGuard;
    let selected_roles = scope_store.is_some();
    if selected_roles != lifecycle_wakeups.is_some() {
        return Err(anyhow::anyhow!(
            "selected relay scope and lifecycle roles must be supplied together"
        ));
    }
    let nats = if selected_roles {
        None
    } else {
        Some(async_nats::connect(tickr_proto::config::nats_url()).await?)
    };
    let (task_event_consumer, task_event_writer): (
        Arc<dyn TaskEventConsumer>,
        Arc<dyn TaskEventWriter>,
    ) = match task_events {
        TaskEventRoles::AllNats => {
            let nats = nats
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("all-NATS TaskEvent roles require NATS"))?;
            (
                Arc::new(NatsTaskEventConsumer::new(task_event_consumer(nats).await?)),
                Arc::new(NatsTaskEventWriter::new(nats)),
            )
        }
        TaskEventRoles::Selected { consumer, writer } => (consumer, writer),
    };
    let task_dispatch: Arc<dyn TaskDispatchPublisher> = match task_dispatch {
        TaskDispatchRole::AllNats => Arc::new(NatsTaskDispatchPublisher::new(
            nats.as_ref()
                .ok_or_else(|| anyhow::anyhow!("all-NATS TaskDispatch role requires NATS"))?,
        )),
        TaskDispatchRole::Selected(publisher) => publisher,
    };
    let (task_cancellation, cancellation_acknowledgements): (
        Arc<dyn TaskCancellationPublisher>,
        Arc<dyn TaskCancellationAckConsumer>,
    ) = match task_cancellation {
        TaskCancellationRoles::AllNats => {
            let nats = nats
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("all-NATS cancellation roles require NATS"))?;
            (
                Arc::new(NatsTaskCancellationPublisher::new(nats)),
                Arc::new(NatsTaskCancellationAckConsumer::new(
                    cancel_ack_consumer(nats).await?,
                )),
            )
        }
        TaskCancellationRoles::Selected {
            publisher,
            acknowledgements,
        } => (publisher, acknowledgements),
    };
    let compaction_staging: Arc<dyn CompactionStaging> = match compaction_staging {
        CompactionStagingRole::AllNats => Arc::new(AllNatsCompactionStaging::new(
            nats.as_ref()
                .ok_or_else(|| anyhow::anyhow!("all-NATS Compaction role requires NATS"))?
                .clone(),
        )),
        CompactionStagingRole::Selected(staging) => staging,
    };
    compaction_staging
        .prepare()
        .await
        .map_err(anyhow::Error::msg)?;
    task_dispatch.prepare().await.map_err(anyhow::Error::msg)?;
    task_cancellation
        .prepare()
        .await
        .map_err(anyhow::Error::msg)?;
    task_event_writer
        .prepare()
        .await
        .map_err(anyhow::Error::msg)?;

    // The endpoint policy was admitted before the runtime started. HTTPS
    // activates standard Web-PKI roots and verifies the URI hostname.
    let mut client = connect_relay_client(relay_config).await?;

    // Create channel for bidirectional communication
    let (tx, rx) = mpsc::channel::<ConductorRelayMessage>(32);
    let tx_for_updates = tx.clone();

    // Store the sender in the global RELAY_TX for access from other components
    {
        let mut tx_guard = RELAY_TX.lock().await;
        *tx_guard = Some(tx.clone());
    }

    let tx_for_task_events = tx_for_updates.clone();
    let projector: Arc<dyn TaskEventProjector> = match (&scope_store, &lifecycle_wakeups, &nats) {
        (Some(scope_store), Some(lifecycle_wakeups), None) => {
            Arc::new(RoleTaskEventProjector::selected(
                Arc::clone(&definition_repository),
                Arc::clone(scope_store),
                lifecycle_wakeups.clone(),
            ))
        }
        (None, None, Some(nats)) => Arc::new(RoleTaskEventProjector::all_nats(
            Arc::clone(&definition_repository),
            nats.clone(),
        )),
        _ => {
            return Err(anyhow::anyhow!(
                "relay TaskEvent projection roles do not match formation selection"
            ));
        }
    };

    // Per-cycle token: cancelled when this attempt ends so the forwarder task
    // doesn't outlive its mpsc receiver across reconnects.
    let cycle_token = CancellationToken::new();
    let forwarder_token = cycle_token.clone();
    let _drop_guard = cycle_token.clone().drop_guard();

    let _forwarder_handle = tokio::spawn(drain_task_event_source(
        task_event_consumer,
        tx_for_task_events,
        projector,
        forwarder_token,
    ));

    let deadline_token = cycle_token.clone();
    let mut deadline_handle = match liveness_deadlines {
        LivenessDeadlineSelection::AllNatsPickupDeadlines => {
            let deadline_nats = nats
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("all-NATS pickup deadlines require NATS"))?
                .clone();
            let deadline_events = Arc::clone(&task_event_writer);
            Some(tokio::spawn(run_all_nats_pickup_deadlines(
                deadline_nats,
                deadline_events,
                deadline_token,
            )))
        }
        LivenessDeadlineSelection::RoleOwned => None,
    };

    // The selected acknowledgement source remains pending until the exact
    // retained bytes cross the Conductor relay forwarding boundary.
    let cancel_ack_tx = tx_for_updates.clone();
    let cancel_ack_token = cycle_token.clone();
    let _cancel_ack_handle = tokio::spawn(drain_cancellation_ack_source(
        cancellation_acknowledgements,
        cancel_ack_tx,
        cancel_ack_token,
    ));

    let initial_message =
        relay_handshake(relay_config).context("building authoritative relay handshake")?;
    // Create outbound stream that takes messages from the mpsc channel.
    let outbound = async_stream::stream! {
        let mut rx_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        yield initial_message;

        while let Some(msg) = rx_stream.next().await {
            yield msg;
        }
    };
    let mut inbound = establish_relay_stream(&mut client, outbound, relay_config).await?;

    let nats_clone = nats.clone();
    let task_dispatch_clone = task_dispatch.clone();
    let compaction_staging_clone = compaction_staging.clone();
    let task_cancellation_clone = task_cancellation.clone();

    tokio::select! {
        res = async {
            while let Some(message) = inbound.next().await {
                match message {
                    Ok(msg) => {
                        let (msg, control_plane_delivery) =
                            accept_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx_for_updates,
                                msg,
                            )
                            .await?;
                        let Some(msg) = msg else {
                            continue;
                        };
                        match EntityType::try_from(msg.entity_type) {
                            Ok(EntityType::TaskQueueItem) => {
                                // 1. Decode the published dispatch contract and print it
                                if let Ok(task_queue_item) = tc::TaskDispatch::decode(&msg.payload[..]) {
                                    println!("Received TaskQueueItem: task_id={}", task_queue_item.task_instance_id);

                                    // 1a. Reconcile trigger-to-run linkage before
                                    // forwarding. The all-NATS cache is rehydrated
                                    // from SQL after a crash; selected durable
                                    // ScopeStore roles retain their own values.
                                    if let Some(signal_id) = task_queue_item.originating_signal_id.as_deref()
                                        .and_then(|id| Uuid::parse_str(id).ok()) {
                                        if let Ok(wi_id) = Uuid::parse_str(&task_queue_item.workflow_instance_id) {
                                            let linkage = match &nats_clone {
                                                Some(nats) => crate::instance_creation_linkage::link_and_rehydrate(
                                                    definition_repository.as_ref(),
                                                    nats,
                                                    signal_id,
                                                    wi_id,
                                                ).await,
                                                None => crate::instance_creation_linkage::link_without_rehydrate(
                                                    definition_repository.as_ref(),
                                                    signal_id,
                                                    wi_id,
                                                ).await,
                                            };
                                            if let Err(e) = linkage {
                                                eprintln!(
                                                    "instance-creation linkage failed for signal {} / run {}: {} (forwarding the task anyway; linkage will retry on subsequent TaskQueueItems for this run)",
                                                    signal_id, wi_id, e
                                                );
                                            }
                                        }
                                    }

                                    // 1b. Mirror the run's live task graph into
                                    //     the run-scoped ctx KV under
                                    //     `tickr_graph` so a self-patching task
                                    //     reads the graph — identity code on
                                    //     every structure — straight from NATS,
                                    //     never the server. Written once at
                                    //     materialization (present-key guarded);
                                    //     covers cron- and trigger-fired runs
                                    //     alike. Best-effort: a failure only
                                    //     leaves the advisory mirror absent, it
                                    //     never blocks dispatch.
                                    if let Some(nats) = &nats_clone {
                                        let run_id = Uuid::parse_str(&task_queue_item.workflow_instance_id);
                                        let workflow_id = Uuid::parse_str(&task_queue_item.workflow_id);
                                        if let (Ok(run_id), Ok(workflow_id)) = (run_id, workflow_id) {
                                            if let Err(e) = crate::ctx_graph_mirror::mirror_ctx_graph(
                                                definition_repository.as_ref(),
                                                nats,
                                                run_id,
                                                workflow_id,
                                            )
                                            .await
                                            {
                                                eprintln!(
                                                    "ctx graph mirror failed for run {} (workflow {}): {} (dispatch continues; the mirror is advisory)",
                                                    run_id, workflow_id, e
                                                );
                                            }
                                        }
                                    }

                                    // 2. Publish the dispatch into the durable
                                    //    work queue and, only after its publish
                                    //    acknowledgement, stage `Delivered` in
                                    //    the selected durable TaskEvents role.
                                    if let Err(e) = publish_dispatch_and_deliver(
                                        task_dispatch_clone.as_ref(),
                                        task_event_writer.as_ref(),
                                        msg.payload.to_vec(),
                                        Uuid::parse_str(&task_queue_item.task_instance_id)?,
                                        Uuid::parse_str(&task_queue_item.task_id)?,
                                        Uuid::parse_str(&task_queue_item.workflow_instance_id)?,
                                        Uuid::parse_str(&task_queue_item.workflow_id)?,
                            task_queue_item.loop_execution_context,
                                        task_queue_item.loop_capability,
                                    ).await {
                                        eprintln!("Failed to dispatch task into work queue: {}", e);
                                        continue;
                                    }
                                } else {
                                    eprintln!("Failed to deserialize TaskQueueRepoItem");
                                }
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::CancelTask) => {
                                // The selected TaskCancellation adapter fsync-proves
                                // the exact request/generation/owner fence before
                                // owner notification. Failure leaves the request
                                // recoverable and crosses no source acknowledgement.
                                task_cancellation_clone
                                    .stage(&msg.payload)
                                    .await
                                    .map_err(anyhow::Error::msg)?;
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::Compaction) => {
                                // Application is the selected role's durable
                                // staging boundary. Archive completion remains
                                // the Compaction domain's separate acknowledgement.
                                let (workflow_instance_id, state) =
                                    stage_compaction_through_role(
                                        compaction_staging_clone.as_ref(),
                                        msg.payload.to_vec(),
                                    )
                                    .await?;
                                println!(
                                    "Staged compaction job for workflow {} (state={})",
                                    workflow_instance_id, state
                                );
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::CancelPrecondition) => {
                                let cancel = tc::CancelPrecondition::decode(&msg.payload[..])?;
                                let workflow_instance_id =
                                    Uuid::parse_str(&cancel.workflow_instance_id)?;
                                let edge_id = Uuid::parse_str(&cancel.edge_id)?;
                                crate::gate_index_lifecycle::gate_index()
                                    .unregister(workflow_instance_id, edge_id);
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::DispatchPrecondition) => {
                                let precondition =
                                    tc::DispatchPrecondition::decode(&msg.payload[..])?;
                                let workflow_instance_id =
                                    Uuid::parse_str(&precondition.workflow_instance_id)?;
                                let edge_id = Uuid::parse_str(&precondition.edge_id)?;
                                crate::gate_index_lifecycle::gate_index().register(
                                    workflow_instance_id,
                                    edge_id,
                                    &precondition.signal_name,
                                    precondition.predicate.as_deref(),
                                    precondition.captures_spec,
                                )?;
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::RelaySettlement) => {
                                apply_relay_settlement(
                                    definition_repository.as_ref(),
                                    &tx_for_updates,
                                    &msg.payload,
                                )
                                .await?;
                            },
                            Ok(EntityType::SignalApplied) => {
                                let applied = sp::SignalApplied::decode(&msg.payload[..])?;
                                let signal_id = persist_signal_applied_evidence(
                                    definition_repository.as_ref(),
                                    &applied,
                                )
                                .await?;
                                signal_applied_notifier
                                    .notify_bytag_cancel_materialized(signal_id);
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::PatchOutcome) => {
                                let outcome = pp::PatchOutcome::decode(&msg.payload[..])?;
                                match crate::patch_pipeline::correlate_outcome(
                                    &definition_repository,
                                    &outcome,
                                )
                                .await?
                                {
                                    crate::patch_pipeline::OutcomeCorrelation::Settled => {
                                        let applied = matches!(
                                            outcome
                                                .outcome
                                                .as_ref()
                                                .and_then(|outcome| outcome.kind.as_ref()),
                                            Some(pp::patch_outcome_kind::Kind::Applied(_))
                                        );
                                        if let (true, Some(graph_json), Ok(run_id), Some(nats)) = (
                                            applied,
                                            &outcome.reshaped_graph_json,
                                            Uuid::parse_str(&outcome.workflow_instance_id),
                                            nats_clone.as_ref(),
                                        ) {
                                            if let Err(error) =
                                                crate::ctx_graph_mirror::mirror_reshaped_ctx_graph(
                                                    nats,
                                                    run_id,
                                                    graph_json,
                                                )
                                                .await
                                            {
                                                eprintln!(
                                                    "ctx graph re-mirror on Patch apply failed for run {}: {}",
                                                    outcome.workflow_instance_id, error
                                                );
                                            }
                                        }
                                    }
                                    crate::patch_pipeline::OutcomeCorrelation::Absorbed => {}
                                }
                                if let Some(delivery) = control_plane_delivery.as_ref() {
                                    settle_control_plane_delivery(
                                        definition_repository.as_ref(),
                                        &tx_for_updates,
                                        delivery,
                                    )
                                    .await?;
                                }
                            },
                            Ok(EntityType::LoopControlResponse) => {
                                match settle_loop_control_response(&msg.payload) {
                                    Ok(true) => {}
                                    Ok(false) => {
                                        eprintln!("LoopControlResponse arrived after its waiter closed");
                                    }
                                    Err(error) => {
                                        eprintln!("Failed to settle LoopControlResponse: {error}");
                                    }
                                }
                            },
                            Ok(other) => {
                                println!("Received message with unexpected entity type: {:?}", other);
                            },
                            Err(e) => {
                                println!("Received message with invalid entity type: {}, error: {:?}", msg.entity_type, e);
                            }
                        }
                    },
                    Err(e) => {
                        eprintln!("Error receiving message: {}", e);
                        break;
                    }
                }
            }
            Ok::<(), anyhow::Error>(())
        } => {
            if let Err(e) = res {
                eprintln!("Stream error: {}", e);
            }
        }
        deadline = async {
            deadline_handle
                .as_mut()
                .expect("deadline branch is disabled without an all-NATS watcher")
                .await
        }, if deadline_handle.is_some() => {
            cycle_token.cancel();
            match deadline {
                Ok(Ok(())) => {
                    return Err(anyhow::anyhow!(
                        "all-NATS pickup deadline watcher ended before relay-cycle shutdown"
                    ));
                }
                Ok(Err(error)) => {
                    return Err(error.context(
                        "all-NATS pickup deadline watcher failed; restarting relay cycle"
                    ));
                }
                Err(error) => {
                    return Err(anyhow::anyhow!(
                        "all-NATS pickup deadline watcher task failed: {error}"
                    ));
                }
            }
        }
        _ = shutdown_token.cancelled() => {
            println!("Stream shutting down...");
        }
    }
    cycle_token.cancel();
    if let Some(handle) = deadline_handle {
        handle
            .await
            .context("joining all-NATS pickup deadline watcher")??;
    }

    println!("Streaming session completed.");
    Ok(())
}

/// Tickr Lite's local coordination boundary for messages arriving from the
/// Control plane. The relay keeps the published protobuf contracts while the
/// supervisor supplies durable local role implementations.
#[async_trait::async_trait]
pub trait LiteRelayRoles: Send + Sync {
    /// Bind this relay cycle's outbound channel and resume durable outbound
    /// drains. A reconnect replaces only the transport; staged work remains.
    async fn relay_connected(
        &self,
        relay_tx: mpsc::Sender<ConductorRelayMessage>,
        cycle: CancellationToken,
    );

    /// Durably stage one TaskDispatch before the relay reports Delivered.
    async fn stage_task_dispatch(&self, payload: &[u8]) -> Result<()>;

    /// Fence and forward one server-authored task cancellation locally.
    async fn stage_task_cancellation(&self, payload: &[u8]) -> Result<()>;

    /// Durably stage one Compaction; archival publishes its acknowledgement.
    async fn stage_compaction(&self, payload: &[u8]) -> Result<()>;

    /// Emit an advisory wake after durable ByTag materialization is recorded.
    fn signal_applied(&self, signal_id: Uuid);
}

/// Run the existing cross-plane relay with Tickr Lite's local Data-plane
/// coordination roles. Connection failures retain the distributed relay's
/// bounded retry behavior and never reinterpret local durable state.
pub async fn run_streaming_lite(
    shutdown_token: CancellationToken,
    relay_config: ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    roles: Arc<dyn LiteRelayRoles>,
    readiness: watch::Sender<bool>,
) -> Result<()> {
    let gate_snapshot_client =
        DispatchGatesClient::from_env(Some(tickr_proto::config::ctrl_http_url()))?
            .context("Tickr Lite requires the Control-plane gate snapshot client")?;
    run_streaming_lite_at(
        shutdown_token,
        relay_config,
        definition_repository,
        roles,
        readiness,
        Some(gate_snapshot_client),
    )
    .await
}

async fn run_streaming_lite_at(
    shutdown_token: CancellationToken,
    relay_config: ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    roles: Arc<dyn LiteRelayRoles>,
    readiness: watch::Sender<bool>,
    gate_snapshot_client: Option<DispatchGatesClient>,
) -> Result<()> {
    use std::time::{Duration, Instant};

    const INITIAL_BACKOFF_MS: u64 = 250;
    const MAX_BACKOFF_MS: u64 = 5_000;
    const STABLE_THRESHOLD: Duration = Duration::from_secs(5);

    let mut backoff_ms = INITIAL_BACKOFF_MS;
    readiness.send_replace(false);
    let _recipient_fence =
        install_relay_recipient_fence(definition_repository.as_ref(), &relay_config).await?;
    let tenant = relay_config
        .tenant_id()
        .parse::<TenantId>()
        .context("Tickr Lite relay TenantId is malformed")?;
    loop {
        if shutdown_token.is_cancelled() {
            return Ok(());
        }
        if let Some(gate_snapshot_client) = gate_snapshot_client.as_ref() {
            if let Err(error) = rebuild_gate_index_for_reconnect(gate_snapshot_client, tenant).await
            {
                eprintln!(
                "Tickr Lite relay projection rebuild failed: {error}; retrying in {backoff_ms}ms..."
            );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    _ = shutdown_token.cancelled() => return Ok(()),
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                continue;
            }
        }
        let started = Instant::now();
        match try_run_streaming_lite(
            shutdown_token.clone(),
            &relay_config,
            Arc::clone(&definition_repository),
            Arc::clone(&roles),
            readiness.clone(),
        )
        .await
        {
            Ok(()) if shutdown_token.is_cancelled() => return Ok(()),
            Ok(()) => eprintln!("Tickr Lite relay stream ended; reconnecting..."),
            Err(error) => {
                eprintln!("Tickr Lite relay error: {error:#}; reconnecting in {backoff_ms}ms...")
            }
        }
        if started.elapsed() >= STABLE_THRESHOLD {
            backoff_ms = INITIAL_BACKOFF_MS;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            _ = shutdown_token.cancelled() => return Ok(()),
        }
        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
    }
}

async fn try_run_streaming_lite(
    shutdown_token: CancellationToken,
    relay_config: &ControlPlaneRelayConfig,
    definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    roles: Arc<dyn LiteRelayRoles>,
    readiness: watch::Sender<bool>,
) -> Result<()> {
    clear_relay_settlements();
    let _settlement_cycle = RelaySettlementCycleGuard;
    let mut client = connect_relay_client(relay_config).await?;
    let (tx, rx) = mpsc::channel::<ConductorRelayMessage>(32);
    let handshake =
        relay_handshake(relay_config).context("building authoritative relay handshake")?;
    let outbound =
        tokio_stream::once(handshake).chain(tokio_stream::wrappers::ReceiverStream::new(rx));
    let mut inbound = establish_relay_stream(&mut client, outbound, relay_config).await?;

    init_relay_tx(tx.clone()).await;
    let cycle = CancellationToken::new();
    let _cycle_guard = cycle.clone().drop_guard();
    roles.relay_connected(tx.clone(), cycle.clone()).await;
    readiness.send_replace(true);

    let result = tokio::select! {
        result = async {
            while let Some(message) = inbound.next().await {
                let message = message?;
                let (message, control_plane_delivery) = accept_control_plane_delivery(
                    definition_repository.as_ref(),
                    &tx,
                    message,
                )
                .await?;
                let Some(message) = message else {
                    continue;
                };
                match EntityType::try_from(message.entity_type) {
                    Ok(EntityType::TaskQueueItem) => {
                        let dispatch = tc::TaskDispatch::decode(&message.payload[..])?;
                        if let Some(signal_id) = dispatch
                            .originating_signal_id
                            .as_deref()
                            .and_then(|id| Uuid::parse_str(id).ok())
                        {
                            if let Ok(workflow_instance_id) =
                                Uuid::parse_str(&dispatch.workflow_instance_id)
                            {
                                if let Err(error) = crate::signal_captures::mark_materialized(
                                    definition_repository.as_ref(),
                                    signal_id,
                                    workflow_instance_id,
                                )
                                .await
                                {
                                    eprintln!(
                                        "Lite instance-creation linkage failed for signal {signal_id} / run {workflow_instance_id}: {error} (forwarding the task anyway)"
                                    );
                                }
                            }
                        }
                        roles.stage_task_dispatch(&message.payload).await?;
                        let delivered = tc::TaskEvent {
                            task_instance_id: dispatch.task_instance_id,
                            task_id: dispatch.task_id,
                            workflow_instance_id: dispatch.workflow_instance_id,
                            workflow_id: dispatch.workflow_id,
                            executor_id: None,
                            loop_execution_context: dispatch.loop_execution_context,
                            kind: Some(tc::task_event::Kind::Delivered(
                                tc::task_event::Delivered {},
                            )),
                        };
                        tx.send(ConductorRelayMessage {
                            entity_type: EntityType::TaskEvent as i32,
                            payload: delivered.encode_to_vec(),
                            tenant_id: None,
                            tenant_slug: None,
                        }).await.map_err(|error| anyhow::anyhow!(
                            "send local Delivered event: {error}"
                        ))?;
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::CancelTask) => {
                        roles.stage_task_cancellation(&message.payload).await?;
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::Compaction) => {
                        roles.stage_compaction(&message.payload).await?;
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::CancelPrecondition) => {
                        let cancel = tc::CancelPrecondition::decode(&message.payload[..])?;
                        let workflow_instance_id =
                            Uuid::parse_str(&cancel.workflow_instance_id)?;
                        let edge_id = Uuid::parse_str(&cancel.edge_id)?;
                        crate::gate_index_lifecycle::gate_index()
                            .unregister(workflow_instance_id, edge_id);
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::DispatchPrecondition) => {
                        let precondition =
                            tc::DispatchPrecondition::decode(&message.payload[..])?;
                        let workflow_instance_id =
                            Uuid::parse_str(&precondition.workflow_instance_id)?;
                        let edge_id = Uuid::parse_str(&precondition.edge_id)?;
                        crate::gate_index_lifecycle::gate_index().register(
                            workflow_instance_id,
                            edge_id,
                            &precondition.signal_name,
                            precondition.predicate.as_deref(),
                            precondition.captures_spec,
                        )?;
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::RelaySettlement) => {
                        apply_relay_settlement(
                            definition_repository.as_ref(),
                            &tx,
                            &message.payload,
                        )
                        .await?;
                    }
                    Ok(EntityType::SignalApplied) => {
                        let applied = sp::SignalApplied::decode(&message.payload[..])?;
                        let signal_id = persist_signal_applied_evidence(
                            definition_repository.as_ref(),
                            &applied,
                        )
                        .await?;
                        roles.signal_applied(signal_id);
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::PatchOutcome) => {
                        let outcome = pp::PatchOutcome::decode(&message.payload[..])?;
                        crate::patch_pipeline::correlate_outcome(
                            definition_repository.as_ref(),
                            &outcome,
                        )
                        .await?;
                        if let Some(delivery) = control_plane_delivery.as_ref() {
                            settle_control_plane_delivery(
                                definition_repository.as_ref(),
                                &tx,
                                delivery,
                            )
                            .await?;
                        }
                    }
                    Ok(EntityType::LoopControlResponse) => {
                        match settle_loop_control_response(&message.payload) {
                            Ok(true) => {}
                            Ok(false) => {
                                eprintln!("LoopControlResponse arrived after its waiter closed");
                            }
                            Err(error) => {
                                eprintln!("Failed to settle LoopControlResponse: {error}");
                            }
                        }
                    }
                    Ok(other) => {
                        println!("Tickr Lite relay received unexpected entity type: {other:?}");
                    }
                    Err(error) => {
                        eprintln!(
                            "Tickr Lite relay received invalid entity type {}: {error:?}",
                            message.entity_type
                        );
                    }
                }
            }
            Ok::<(), anyhow::Error>(())
        } => result,
        _ = shutdown_token.cancelled() => Ok(()),
    };
    RELAY_TX.lock().await.take();
    readiness.send_replace(false);
    result
}

#[cfg(all(test, not(madsim)))]
mod relay_security_tests {
    use super::*;
    use crate::gate_index_lifecycle::{gate_index, rebuild_from_server};
    use crate::proto::conductor_relay_service_server::{
        ConductorRelayService, ConductorRelayServiceServer,
    };
    use crate::relay::dispatch_gates::{
        list_dispatched_gates, DispatchGatesClient, DispatchGatesError, DispatchedGate,
    };
    use crate::system_tasks::events_pull::{
        pull_once, EventsPullClient, EventsPullError, PullOutcome,
    };
    use axum::extract::{Path, Query, State};
    use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response as AxumResponse};
    use axum::{routing::get, Json, Router};
    use chrono::{DateTime, Utc};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::{ServerConfig, ServerConnection, StreamOwned};
    use serde::Deserialize;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread::JoinHandle;
    use tempfile::TempDir;
    use tickr_migrations::backend::{RepositoryFactory, WriterRepositoryBundle};
    use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
    use tickr_proto::config::DataPlaneSql;
    use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
    use tonic::{Response, Streaming};

    const TEST_BEARER_TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const TEST_AUTHORIZATION: &str = "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const TEST_CA_PEM: &str = include_str!("../system_tasks/testdata/control-plane-test-ca.pem");
    const TEST_SERVER_CERT_PEM: &str =
        include_str!("../system_tasks/testdata/control-plane-test-server.pem");
    const TEST_SERVER_KEY_PEM: &str =
        include_str!("../system_tasks/testdata/control-plane-test-server-key.pem");

    type RelayStream =
        Pin<Box<dyn Stream<Item = Result<ConductorRelayMessage, Status>> + Send + 'static>>;

    #[derive(Default)]
    struct RelayObservation {
        authorization_count: AtomicUsize,
        authorization_matches: AtomicBool,
        message_count: AtomicUsize,
        message_contains_token: AtomicBool,
        certificate_metadata_seen: AtomicBool,
    }

    #[derive(Clone)]
    struct OriginRelay {
        observation: Arc<RelayObservation>,
        expected_tenant: Option<TenantId>,
    }

    #[tonic::async_trait]
    impl ConductorRelayService for OriginRelay {
        type StreamConductorRelayStream = RelayStream;

        async fn stream_conductor_relay(
            &self,
            request: Request<Streaming<ConductorRelayMessage>>,
        ) -> Result<Response<Self::StreamConductorRelayStream>, Status> {
            let authorizations: Vec<_> =
                request.metadata().get_all("authorization").iter().collect();
            self.observation
                .authorization_count
                .store(authorizations.len(), Ordering::Release);
            let authorization_matches = authorizations.len() == 1
                && authorizations[0].as_encoded_bytes() == TEST_AUTHORIZATION.as_bytes();
            self.observation
                .authorization_matches
                .store(authorization_matches, Ordering::Release);
            self.observation.certificate_metadata_seen.store(
                [
                    "x-forwarded-client-cert",
                    "x-tls-client-cert",
                    "ssl-client-cert",
                ]
                .into_iter()
                .any(|name| request.metadata().contains_key(name)),
                Ordering::Release,
            );
            if !authorization_matches {
                return Err(Status::unauthenticated("relay credential was not admitted"));
            }

            let observation = Arc::clone(&self.observation);
            let expected_tenant = self.expected_tenant;
            let mut inbound = request.into_inner();
            let first = inbound
                .message()
                .await
                .map_err(|_| Status::invalid_argument("invalid relay handshake"))?;
            if let Some(message) = first {
                if expected_tenant.is_some_and(|tenant| {
                    message.tenant_id.as_deref() != Some(tenant.to_string().as_str())
                }) {
                    return Err(Status::permission_denied(
                        "relay Tenant binding was not admitted",
                    ));
                }
                observe_relay_message(&observation, &message);
            }

            let (response_tx, response_rx) = mpsc::channel(1);
            tokio::spawn(async move {
                while let Some(message) = inbound.next().await {
                    let Ok(message) = message else {
                        break;
                    };
                    observe_relay_message(&observation, &message);
                }
                drop(response_tx);
            });
            let stream: RelayStream =
                Box::pin(tokio_stream::wrappers::ReceiverStream::new(response_rx));
            let mut response = Response::new(stream);
            response.metadata_mut().insert(
                RELAY_ADMITTED_METADATA,
                "true".parse().expect("static test metadata is valid"),
            );
            Ok(response)
        }
    }

    fn observe_relay_message(observation: &RelayObservation, message: &ConductorRelayMessage) {
        observation.message_count.fetch_add(1, Ordering::AcqRel);
        let token = TEST_BEARER_TOKEN.as_bytes();
        if message
            .payload
            .windows(token.len())
            .any(|window| window == token)
            || message.tenant_id.as_deref().is_some_and(|tenant| {
                tenant
                    .as_bytes()
                    .windows(token.len())
                    .any(|window| window == token)
            })
        {
            observation
                .message_contains_token
                .store(true, Ordering::Release);
        }
    }

    #[derive(Clone)]
    struct TlsRelayProxy {
        upstream: String,
    }

    #[tonic::async_trait]
    impl ConductorRelayService for TlsRelayProxy {
        type StreamConductorRelayStream = RelayStream;

        async fn stream_conductor_relay(
            &self,
            request: Request<Streaming<ConductorRelayMessage>>,
        ) -> Result<Response<Self::StreamConductorRelayStream>, Status> {
            let metadata = request.metadata().clone();
            let inbound = request
                .into_inner()
                .filter_map(|message| futures::future::ready(message.ok()));
            let mut upstream_request = Request::new(inbound);
            *upstream_request.metadata_mut() = metadata;
            let mut client = ConductorRelayServiceClient::connect(self.upstream.clone())
                .await
                .map_err(|_| Status::unavailable("relay origin unavailable"))?;
            let response = client.stream_conductor_relay(upstream_request).await?;
            let metadata = response.metadata().clone();
            let stream: RelayStream = Box::pin(response.into_inner());
            let mut response = Response::new(stream);
            *response.metadata_mut() = metadata;
            Ok(response)
        }
    }

    async fn start_origin(
        observation: Arc<RelayObservation>,
        expected_tenant: Option<TenantId>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let incoming = async_stream::stream! {
            loop {
                yield listener.accept().await.map(|(stream, _)| stream);
            }
        };
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(ConductorRelayServiceServer::new(OriginRelay {
                    observation,
                    expected_tenant,
                }))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        (address, server)
    }

    async fn start_tls_proxy(
        upstream: String,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let incoming = async_stream::stream! {
            loop {
                yield listener.accept().await.map(|(stream, _)| stream);
            }
        };
        let identity = Identity::from_pem(TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM);
        let server = tokio::spawn(async move {
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(identity))
                .unwrap()
                .add_service(ConductorRelayServiceServer::new(TlsRelayProxy { upstream }))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        (address, server)
    }

    fn test_tls() -> ClientTlsConfig {
        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(TEST_CA_PEM))
    }

    #[derive(Default)]
    struct HttpOriginObservation {
        requests: AtomicUsize,
        api_live_state_queries: AtomicUsize,
        gate_snapshots: AtomicUsize,
        pull_cycles: AtomicUsize,
        pull_cursor_seen: AtomicBool,
        certificate_header_seen: AtomicBool,
    }

    #[derive(Clone, serde::Serialize)]
    struct StubEvent {
        id: Uuid,
        ts: DateTime<Utc>,
        event_type: String,
        payload: serde_json::Value,
        archived_at: DateTime<Utc>,
    }

    #[derive(Clone)]
    struct HttpOriginState {
        tenant: TenantId,
        visible_instance_id: Uuid,
        gate: DispatchedGate,
        event: StubEvent,
        observation: Arc<HttpOriginObservation>,
    }

    #[derive(Deserialize)]
    struct TenantQuery {
        tenant: Uuid,
    }

    #[derive(Deserialize)]
    struct PullQuery {
        tenant: Uuid,
        after_archived_at: Option<DateTime<Utc>>,
        after_id: Option<Uuid>,
        #[allow(dead_code)]
        limit: Option<u32>,
    }

    fn observe_plaintext_http(headers: &HeaderMap, observation: &HttpOriginObservation) {
        observation.requests.fetch_add(1, Ordering::AcqRel);
        let certificate_header_seen = headers.keys().any(|name| {
            matches!(
                name.as_str(),
                "x-forwarded-client-cert" | "x-tls-client-cert" | "ssl-client-cert"
            )
        });
        observation
            .certificate_header_seen
            .fetch_or(certificate_header_seen, Ordering::AcqRel);
    }

    fn admitted_http(headers: &HeaderMap) -> bool {
        headers
            .get(AUTHORIZATION)
            .is_some_and(|value| value.as_bytes() == TEST_AUTHORIZATION.as_bytes())
    }

    async fn api_live_state(
        Path(instance_id): Path<Uuid>,
        State(state): State<HttpOriginState>,
        headers: HeaderMap,
    ) -> AxumResponse {
        observe_plaintext_http(&headers, &state.observation);
        if !admitted_http(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        state
            .observation
            .api_live_state_queries
            .fetch_add(1, Ordering::AcqRel);
        if instance_id != state.visible_instance_id {
            return StatusCode::NOT_FOUND.into_response();
        }
        Json(serde_json::json!({
            "id": instance_id,
            "state": "Running",
        }))
        .into_response()
    }

    async fn dispatched_gates(
        Query(query): Query<TenantQuery>,
        State(state): State<HttpOriginState>,
        headers: HeaderMap,
    ) -> AxumResponse {
        observe_plaintext_http(&headers, &state.observation);
        if !admitted_http(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        if query.tenant != state.tenant.as_uuid() {
            return StatusCode::FORBIDDEN.into_response();
        }
        state
            .observation
            .gate_snapshots
            .fetch_add(1, Ordering::AcqRel);
        Json(vec![state.gate]).into_response()
    }

    async fn events_pull(
        Query(query): Query<PullQuery>,
        State(state): State<HttpOriginState>,
        headers: HeaderMap,
    ) -> AxumResponse {
        observe_plaintext_http(&headers, &state.observation);
        if !admitted_http(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        if query.tenant != state.tenant.as_uuid() {
            return StatusCode::FORBIDDEN.into_response();
        }
        state.observation.pull_cycles.fetch_add(1, Ordering::AcqRel);
        let cursor = query.after_archived_at.zip(query.after_id);
        if cursor.is_some() {
            state
                .observation
                .pull_cursor_seen
                .store(true, Ordering::Release);
        }
        let rows = if cursor.is_none_or(|cursor| (state.event.archived_at, state.event.id) > cursor)
        {
            vec![state.event]
        } else {
            Vec::new()
        };
        Json(rows).into_response()
    }

    async fn start_http_origin(
        state: HttpOriginState,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route("/api/workflows/instances/{id}", get(api_live_state))
            .route("/api/internal/dispatched-gates", get(dispatched_gates))
            .route("/api/internal/events", get(events_pull))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (address, server)
    }

    struct HttpTlsTerminator {
        endpoint: String,
        stop: Arc<AtomicBool>,
        worker: Option<JoinHandle<()>>,
    }

    impl HttpTlsTerminator {
        fn start(upstream: SocketAddr) -> Self {
            let certificates = vec![CertificateDer::from(pem_der(TEST_SERVER_CERT_PEM))];
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pem_der(TEST_SERVER_KEY_PEM)));
            let mut config = ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certificates, key)
                .unwrap();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            let config = Arc::new(config);
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            listener.set_nonblocking(true).unwrap();
            let port = listener.local_addr().unwrap().port();
            let stop = Arc::new(AtomicBool::new(false));
            let worker_stop = Arc::clone(&stop);
            let worker = std::thread::spawn(move || {
                while !worker_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => forward_decrypted_http(stream, upstream, &config),
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                endpoint: format!("https://localhost:{port}"),
                stop,
                worker: Some(worker),
            }
        }
    }

    impl Drop for HttpTlsTerminator {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            if let Some(worker) = self.worker.take() {
                worker.join().unwrap();
            }
        }
    }

    fn forward_decrypted_http(stream: TcpStream, upstream: SocketAddr, config: &Arc<ServerConfig>) {
        let _ = stream.set_nonblocking(false);
        let timeout = Some(Duration::from_secs(2));
        let _ = stream.set_read_timeout(timeout);
        let _ = stream.set_write_timeout(timeout);
        let Ok(connection) = ServerConnection::new(Arc::clone(config)) else {
            return;
        };
        let mut tls = StreamOwned::new(connection, stream);
        let request = read_http_request(&mut tls);
        let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") else {
            return;
        };
        let Ok(mut origin) = TcpStream::connect(upstream) else {
            return;
        };
        let _ = origin.set_read_timeout(timeout);
        let _ = origin.set_write_timeout(timeout);
        let mut forwarded = request[..header_end].to_vec();
        forwarded.extend_from_slice(b"\r\nconnection: close\r\n\r\n");
        if origin.write_all(&forwarded).is_err() {
            return;
        }
        let mut response = Vec::new();
        if origin.read_to_end(&mut response).is_err() {
            return;
        }
        let _ = tls.write_all(&response);
        let _ = tls.flush();
    }

    fn read_http_request(stream: &mut impl Read) -> Vec<u8> {
        let mut request = Vec::with_capacity(2048);
        let mut buffer = [0_u8; 1024];
        loop {
            let Ok(read) = stream.read(&mut buffer) else {
                return request;
            };
            if read == 0 {
                return request;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                return request;
            }
        }
    }

    fn pem_der(pem: &str) -> Vec<u8> {
        let mut output = Vec::new();
        let mut accumulator = 0_u32;
        let mut bits = 0_u8;
        for byte in pem
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .flat_map(str::bytes)
        {
            if byte == b'=' {
                break;
            }
            let value = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'a'..=b'z' => byte - b'a' + 26,
                b'0'..=b'9' => byte - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                _ => continue,
            };
            accumulator = (accumulator << 6) | u32::from(value);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                output.push((accumulator >> bits) as u8);
                accumulator &= (1_u32 << bits) - 1;
            }
        }
        output
    }

    struct LocalTlsProxy {
        http: HttpTlsTerminator,
        relay_address: SocketAddr,
        relay: tokio::task::JoinHandle<()>,
    }

    impl LocalTlsProxy {
        async fn start(http_upstream: SocketAddr, relay_upstream: String) -> Self {
            let http = HttpTlsTerminator::start(http_upstream);
            let (relay_address, relay) = start_tls_proxy(relay_upstream).await;
            Self {
                http,
                relay_address,
                relay,
            }
        }

        fn http_endpoint(&self) -> &str {
            &self.http.endpoint
        }

        fn relay_endpoint(&self) -> String {
            format!("https://localhost:{}", self.relay_address.port())
        }
    }

    impl Drop for LocalTlsProxy {
        fn drop(&mut self) {
            self.relay.abort();
        }
    }

    fn trusted_http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(TEST_CA_PEM.as_bytes()).unwrap())
            .build()
            .unwrap()
    }

    async fn event_repositories() -> (TempDir, Arc<WriterRepositoryBundle>) {
        let directory = TempDir::new().unwrap();
        let url = format!(
            "sqlite://{}",
            directory.path().join("secure-connection.db").display()
        );
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        pool.close().await;
        let writer = RepositoryFactory::new(DataPlaneSql::Sqlite { url })
            .open_writer()
            .await
            .unwrap();
        (directory, Arc::new(writer))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn secure_control_plane_connection_scenario_uses_one_tls_proxy_and_plaintext_origins() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let tenant = TenantId::from_slug("secure-connection-tenant");
        let foreign_tenant = TenantId::from_slug("foreign-secure-connection-tenant");
        let visible_instance_id = Uuid::new_v4();
        let event = StubEvent {
            id: Uuid::new_v4(),
            ts: "2026-08-14T00:00:00Z".parse().unwrap(),
            event_type: "WorkflowInstanceCreated".to_owned(),
            payload: serde_json::json!({"WorkflowInstanceCreated": {}}),
            archived_at: "2026-08-14T00:00:03Z".parse().unwrap(),
        };
        let observation = Arc::new(HttpOriginObservation::default());
        let state = HttpOriginState {
            tenant,
            visible_instance_id,
            gate: DispatchedGate {
                workflow_instance_id: visible_instance_id,
                edge_id: Uuid::new_v4(),
                signal_name: "release".to_owned(),
                predicate: None,
                captures_spec: Vec::new(),
            },
            event,
            observation: Arc::clone(&observation),
        };
        let (http_origin_address, http_origin) = start_http_origin(state).await;
        let relay_observation = Arc::new(RelayObservation::default());
        let (relay_origin_address, relay_origin) =
            start_origin(Arc::clone(&relay_observation), Some(tenant)).await;
        let proxy = LocalTlsProxy::start(
            http_origin_address,
            format!("http://{relay_origin_address}"),
        )
        .await;

        let api_response = trusted_http_client()
            .get(format!(
                "{}/api/workflows/instances/{visible_instance_id}",
                proxy.http_endpoint()
            ))
            .header(AUTHORIZATION, TEST_AUTHORIZATION)
            .send()
            .await
            .unwrap();
        assert_eq!(api_response.status(), StatusCode::OK);
        let foreign_instance = trusted_http_client()
            .get(format!(
                "{}/api/workflows/instances/{}",
                proxy.http_endpoint(),
                Uuid::new_v4()
            ))
            .header(AUTHORIZATION, TEST_AUTHORIZATION)
            .send()
            .await
            .unwrap();
        assert_eq!(foreign_instance.status(), StatusCode::NOT_FOUND);
        let missing_credential = trusted_http_client()
            .get(format!(
                "{}/api/workflows/instances/{visible_instance_id}",
                proxy.http_endpoint()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(missing_credential.status(), StatusCode::UNAUTHORIZED);

        let gate_client = DispatchGatesClient::with_client(
            trusted_http_client(),
            proxy.http_endpoint(),
            TEST_BEARER_TOKEN,
        )
        .unwrap();
        assert_eq!(rebuild_from_server(&gate_client, tenant).await.unwrap(), 1);
        assert_eq!(gate_index().len(), 1);
        assert_eq!(
            list_dispatched_gates(&gate_client, foreign_tenant)
                .await
                .unwrap_err(),
            DispatchGatesError::Forbidden
        );

        let (_event_directory, repositories) = event_repositories().await;
        let events_client = EventsPullClient::with_client(
            trusted_http_client(),
            proxy.http_endpoint(),
            TEST_BEARER_TOKEN,
        )
        .unwrap();
        assert_eq!(
            pull_once(&repositories, &events_client, tenant.as_uuid())
                .await
                .unwrap(),
            PullOutcome {
                fetched: 1,
                inserted: 1,
            }
        );
        assert_eq!(
            pull_once(&repositories, &events_client, tenant.as_uuid())
                .await
                .unwrap(),
            PullOutcome {
                fetched: 0,
                inserted: 0,
            }
        );
        assert!(matches!(
            pull_once(&repositories, &events_client, foreign_tenant.as_uuid()).await,
            Err(EventsPullError::Forbidden)
        ));

        let relay_config =
            ControlPlaneRelayConfig::new(&proxy.relay_endpoint(), TEST_BEARER_TOKEN, false)
                .unwrap();
        for payload in [b"initial-relay".as_slice(), b"reconnect".as_slice()] {
            let mut client = connect_relay_client_with_tls(&relay_config, test_tls())
                .await
                .unwrap();
            let outbound = tokio_stream::iter([ConductorRelayMessage {
                entity_type: EntityType::TaskEvent as i32,
                payload: payload.to_vec(),
                tenant_id: Some(tenant.to_string()),
                tenant_slug: None,
            }]);
            establish_relay_stream(&mut client, outbound, &relay_config)
                .await
                .unwrap();
        }
        let mut mismatched_relay = connect_relay_client_with_tls(&relay_config, test_tls())
            .await
            .unwrap();
        let mismatch = establish_relay_stream(
            &mut mismatched_relay,
            tokio_stream::iter([ConductorRelayMessage {
                entity_type: EntityType::TaskEvent as i32,
                payload: b"foreign-relay".to_vec(),
                tenant_id: Some(foreign_tenant.to_string()),
                tenant_slug: None,
            }]),
            &relay_config,
        )
        .await
        .unwrap_err();
        assert_eq!(mismatch, RelayEstablishmentError::Forbidden);

        let untrusted_gate =
            DispatchGatesClient::new(proxy.http_endpoint(), TEST_BEARER_TOKEN, false).unwrap();
        assert_eq!(
            list_dispatched_gates(&untrusted_gate, tenant)
                .await
                .unwrap_err(),
            DispatchGatesError::Unavailable
        );
        let mismatched_http_endpoint = proxy.http_endpoint().replace("localhost", "127.0.0.1");
        let mismatched_gate = DispatchGatesClient::with_client(
            trusted_http_client(),
            &mismatched_http_endpoint,
            TEST_BEARER_TOKEN,
        )
        .unwrap();
        assert_eq!(
            list_dispatched_gates(&mismatched_gate, tenant)
                .await
                .unwrap_err(),
            DispatchGatesError::Unavailable
        );

        tokio::time::timeout(Duration::from_secs(3), async {
            while relay_observation.message_count.load(Ordering::Acquire) != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(observation.requests.load(Ordering::Acquire) >= 8);
        assert_eq!(
            observation.api_live_state_queries.load(Ordering::Acquire),
            2
        );
        assert_eq!(observation.gate_snapshots.load(Ordering::Acquire), 1);
        assert_eq!(observation.pull_cycles.load(Ordering::Acquire), 2);
        assert!(observation.pull_cursor_seen.load(Ordering::Acquire));
        assert!(!observation.certificate_header_seen.load(Ordering::Acquire));
        assert!(!relay_observation
            .certificate_metadata_seen
            .load(Ordering::Acquire));
        assert!(!relay_observation
            .message_contains_token
            .load(Ordering::Acquire));

        http_origin.abort();
        relay_origin.abort();
    }

    #[test]
    fn relay_configuration_is_secret_safe_and_rejects_plaintext_except_loopback() {
        let secure =
            ControlPlaneRelayConfig::new("https://control-plane.example", TEST_BEARER_TOKEN, false)
                .unwrap();
        let rendered = format!("{secure:?}");
        assert!(!rendered.contains(TEST_BEARER_TOKEN));
        assert!(rendered.contains("[REDACTED]"));
        assert!(secure.authorization_is_sensitive());

        assert_eq!(
            ControlPlaneRelayConfig::new("http://127.0.0.1:50052", TEST_BEARER_TOKEN, false,)
                .unwrap_err(),
            crate::config::ControlPlaneConfigError::InsecureEndpoint
        );
        assert_eq!(
            ControlPlaneRelayConfig::new(
                "http://control-plane.example:50052",
                TEST_BEARER_TOKEN,
                true,
            )
            .unwrap_err(),
            crate::config::ControlPlaneConfigError::InsecureEndpoint
        );
        ControlPlaneRelayConfig::new("http://127.0.0.1:50052", TEST_BEARER_TOKEN, true).unwrap();
        assert_eq!(
            ControlPlaneRelayConfig::new(
                "https://embedded@control-plane.example",
                TEST_BEARER_TOKEN,
                false,
            )
            .unwrap_err(),
            crate::config::ControlPlaneConfigError::InvalidEndpoint
        );
    }

    #[tokio::test]
    async fn verified_tls_proxy_receives_one_authorization_and_rejects_bad_trust_or_hostname() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let observation = Arc::new(RelayObservation::default());
        let (origin_address, origin) = start_origin(Arc::clone(&observation), None).await;
        let (proxy_address, proxy) = start_tls_proxy(format!("http://{origin_address}")).await;

        let config = ControlPlaneRelayConfig::new(
            &format!("https://localhost:{}", proxy_address.port()),
            TEST_BEARER_TOKEN,
            false,
        )
        .unwrap();
        let mut client = connect_relay_client_with_tls(&config, test_tls())
            .await
            .unwrap();
        let outbound = tokio_stream::iter([ConductorRelayMessage {
            entity_type: 0,
            payload: b"relay-handshake".to_vec(),
            tenant_id: Some(Uuid::new_v4().to_string()),
            tenant_slug: None,
        }]);
        establish_relay_stream(&mut client, outbound, &config)
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(3), async {
            while observation.message_count.load(Ordering::Acquire) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(observation.authorization_count.load(Ordering::Acquire), 1);
        assert!(observation.authorization_matches.load(Ordering::Acquire));
        assert!(!observation.message_contains_token.load(Ordering::Acquire));
        assert!(!observation
            .certificate_metadata_seen
            .load(Ordering::Acquire));

        assert!(matches!(
            connect_relay_client(&config).await,
            Err(RelayEstablishmentError::TlsHandshake)
        ));
        let mismatched = ControlPlaneRelayConfig::new(
            &format!("https://127.0.0.1:{}", proxy_address.port()),
            TEST_BEARER_TOKEN,
            false,
        )
        .unwrap();
        assert!(matches!(
            connect_relay_client_with_tls(&mismatched, test_tls()).await,
            Err(RelayEstablishmentError::TlsHandshake)
        ));

        let unused = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let unused_port = unused.local_addr().unwrap().port();
        drop(unused);
        let unavailable = ControlPlaneRelayConfig::new(
            &format!("https://localhost:{unused_port}"),
            TEST_BEARER_TOKEN,
            false,
        )
        .unwrap();
        assert!(matches!(
            connect_relay_client_with_tls(&unavailable, test_tls()).await,
            Err(RelayEstablishmentError::Unavailable)
        ));

        origin.abort();
        proxy.abort();
    }

    #[test]
    fn relay_establishment_statuses_have_distinct_secret_safe_classifications() {
        let cases = [
            (
                Status::unauthenticated("sentinel credential"),
                RelayEstablishmentError::Unauthenticated,
            ),
            (
                Status::permission_denied("sentinel credential"),
                RelayEstablishmentError::Forbidden,
            ),
            (
                Status::invalid_argument("sentinel credential"),
                RelayEstablishmentError::InvalidTenant,
            ),
            (
                Status::deadline_exceeded("sentinel credential"),
                RelayEstablishmentError::Timeout,
            ),
            (
                Status::unavailable("sentinel credential"),
                RelayEstablishmentError::Unavailable,
            ),
        ];
        for (status, expected) in cases {
            let classified = classify_relay_status(status);
            assert_eq!(classified, expected);
            assert!(!classified.to_string().contains("sentinel"));
        }
    }
}

#[cfg(all(test, not(madsim)))]
mod lite_relay_tests {
    use super::*;
    use crate::proto::conductor_relay_service_server::{
        ConductorRelayService, ConductorRelayServiceServer,
    };
    use futures::Stream;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::ffi::OsString;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;
    use tempfile::TempDir;
    use tickr_migrations::backend::{RepositoryFactory, WriterRepositoryBundle};
    use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
    use tickr_proto::config::DataPlaneSql;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{Request, Response, Status, Streaming};

    const TEST_BEARER_TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    static ENVIRONMENT_LOCK: Mutex<()> = Mutex::new(());
    #[test]
    fn loop_capability_guard_rejects_absent_mixed_and_context_losing_dispatch() {
        let context = tc::LoopExecutionContext {
            loop_id: Uuid::new_v4().to_string(),
            activation_id: Uuid::new_v4().to_string(),
            iteration: 1,
            turn_id: Uuid::new_v4().to_string(),
            execution_id: Uuid::new_v4().to_string(),
        };

        let absent = validate_loop_dispatch_capability(Some(&context), None)
            .expect_err("Loop dispatch requires capability evidence");
        assert!(absent.to_string().contains("descriptor is absent"));

        let mut mixed = tc::canonical_loop_capability();
        mixed.server_protocol = "loop-regions-v0".to_owned();
        let mixed = validate_loop_dispatch_capability(Some(&context), Some(&mixed))
            .expect_err("mixed server support must fail before publication");
        assert!(mixed.to_string().contains("mixed Server version"));

        let mut context_losing = tc::canonical_loop_capability();
        context_losing.relay_preserves_execution_context = false;
        let context_losing =
            validate_loop_dispatch_capability(Some(&context), Some(&context_losing))
                .expect_err("context-losing relay must fail before publication");
        assert!(context_losing
            .to_string()
            .contains("relay execution-context"));

        let complete = tc::canonical_loop_capability();
        validate_loop_dispatch_capability(Some(&context), Some(&complete))
            .expect("complete evidence admits only the internal dispatch seam");
        validate_loop_dispatch_capability(None, None)
            .expect("ordinary dispatch remains capability-neutral");
    }

    struct RelayEnvironment {
        previous: [(&'static str, Option<OsString>); 9],
    }

    impl RelayEnvironment {
        fn set(relay_url: &str, tenant_slug: &str) -> Self {
            Self::set_with_bearer(relay_url, tenant_slug, Some(TEST_BEARER_TOKEN))
        }

        fn set_disabled(relay_url: &str, tenant_slug: &str) -> Self {
            Self::set_with_bearer(relay_url, tenant_slug, None)
        }

        fn set_with_bearer(relay_url: &str, tenant_slug: &str, bearer: Option<&str>) -> Self {
            let environment = Self {
                previous: [
                    (
                        "TICKR_CTRL_RELAY_URL",
                        std::env::var_os("TICKR_CTRL_RELAY_URL"),
                    ),
                    ("TICKR_TENANT_SLUG", std::env::var_os("TICKR_TENANT_SLUG")),
                    ("TICKR_TENANT_ID", std::env::var_os("TICKR_TENANT_ID")),
                    (
                        "TICKR_FORMATION_PROFILE",
                        std::env::var_os("TICKR_FORMATION_PROFILE"),
                    ),
                    (
                        "TICKR_CONTROL_PLANE_BEARER_TOKEN",
                        std::env::var_os("TICKR_CONTROL_PLANE_BEARER_TOKEN"),
                    ),
                    (
                        "TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK",
                        std::env::var_os("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK"),
                    ),
                    (
                        "TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS",
                        std::env::var_os("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS"),
                    ),
                    (
                        "TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS",
                        std::env::var_os("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS"),
                    ),
                    (
                        "TICKR_RELAY_MAX_HALF_OPEN_SECONDS",
                        std::env::var_os("TICKR_RELAY_MAX_HALF_OPEN_SECONDS"),
                    ),
                ],
            };
            std::env::set_var("TICKR_CTRL_RELAY_URL", relay_url);
            std::env::set_var("TICKR_TENANT_SLUG", tenant_slug);
            std::env::set_var(
                "TICKR_TENANT_ID",
                TenantId::from_slug(tenant_slug).to_string(),
            );
            std::env::set_var("TICKR_FORMATION_PROFILE", "lite-local");
            match bearer {
                Some(bearer) => {
                    std::env::set_var("TICKR_CONTROL_PLANE_BEARER_TOKEN", bearer);
                }
                None => std::env::remove_var("TICKR_CONTROL_PLANE_BEARER_TOKEN"),
            }
            std::env::set_var("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true");
            std::env::set_var("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1");
            std::env::set_var("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1");
            std::env::set_var("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2");
            environment
        }
    }

    impl Drop for RelayEnvironment {
        fn drop(&mut self) {
            for (name, value) in &self.previous {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }
    type RelayStream =
        Pin<Box<dyn Stream<Item = Result<ConductorRelayMessage, Status>> + Send + 'static>>;

    #[derive(Clone)]
    struct TestRelay {
        connections: Arc<AtomicUsize>,
        outage: CancellationToken,
        message: Option<ConductorRelayMessage>,
        admitted: bool,
    }

    #[tonic::async_trait]
    impl ConductorRelayService for TestRelay {
        type StreamConductorRelayStream = RelayStream;

        async fn stream_conductor_relay(
            &self,
            _request: Request<Streaming<ConductorRelayMessage>>,
        ) -> Result<Response<Self::StreamConductorRelayStream>, Status> {
            self.connections.fetch_add(1, Ordering::Release);
            let (tx, rx) = mpsc::channel(1);
            let outage = self.outage.clone();
            let message = self.message.clone();
            tokio::spawn(async move {
                if let Some(message) = message {
                    if tx.send(Ok(message)).await.is_err() {
                        return;
                    }
                }
                outage.cancelled().await;
                drop(tx);
            });
            let stream: RelayStream = Box::pin(ReceiverStream::new(rx));
            let mut response = Response::new(stream);
            if self.admitted {
                response.metadata_mut().insert(
                    RELAY_ADMITTED_METADATA,
                    "true".parse().expect("static test metadata is valid"),
                );
            }
            Ok(response)
        }
    }

    struct NoopRoles;

    #[async_trait::async_trait]
    impl LiteRelayRoles for NoopRoles {
        async fn relay_connected(
            &self,
            _relay_tx: mpsc::Sender<ConductorRelayMessage>,
            _cycle: CancellationToken,
        ) {
        }

        async fn stage_task_dispatch(&self, _payload: &[u8]) -> Result<()> {
            Ok(())
        }

        async fn stage_task_cancellation(&self, _payload: &[u8]) -> Result<()> {
            Ok(())
        }

        async fn stage_compaction(&self, _payload: &[u8]) -> Result<()> {
            Ok(())
        }

        fn signal_applied(&self, _signal_id: Uuid) {}
    }

    async fn definition_repository() -> (TempDir, Arc<WriterRepositoryBundle>) {
        let directory = TempDir::new().unwrap();
        let url = format!("sqlite://{}", directory.path().join("relay.db").display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        pool.close().await;
        let writer = RepositoryFactory::new(DataPlaneSql::Sqlite { url })
            .open_writer()
            .await
            .unwrap();
        (directory, Arc::new(writer))
    }

    async fn start_relay(
        address: std::net::SocketAddr,
        connections: Arc<AtomicUsize>,
        outage: CancellationToken,
        admitted: bool,
        message: Option<ConductorRelayMessage>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(ConductorRelayServiceServer::new(TestRelay {
                    connections,
                    outage,
                    message,
                    admitted,
                }))
                .serve(address)
                .await
                .unwrap();
        })
    }

    async fn await_connections(connections: &AtomicUsize, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while connections.load(Ordering::Acquire) < expected {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn await_readiness(readiness: &mut watch::Receiver<bool>, expected: bool) {
        tokio::time::timeout(
            Duration::from_secs(5),
            readiness.wait_for(|ready| *ready == expected),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[test]
    fn resolved_disabled_installation_projects_identity_without_relay_proof() {
        let _lock = ENVIRONMENT_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let slug = "Legacy.Name_7";
        let _environment = RelayEnvironment::set_disabled("http://127.0.0.1:50052", slug);
        let config = ControlPlaneRelayConfig::from_env().unwrap();

        assert!(config.authorization().is_none());
        assert_eq!(config.tenant_slug(), slug);
        assert_eq!(config.tenant_id(), TenantId::from_slug(slug).to_string());
        let handshake = relay_handshake(&config).unwrap();
        assert_eq!(handshake.tenant_slug.as_deref(), Some(slug));
        assert_eq!(handshake.tenant_id.as_deref(), Some(config.tenant_id()));
    }

    #[tokio::test]
    async fn lite_relay_uses_configured_control_plane_relay_url() {
        let _lock = ENVIRONMENT_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let connections = Arc::new(AtomicUsize::new(0));
        let server = start_relay(
            address,
            Arc::clone(&connections),
            CancellationToken::new(),
            true,
            None,
        )
        .await;
        let _environment =
            RelayEnvironment::set(&format!("http://{address}"), "configured-relay-tenant");
        let relay_config = ControlPlaneRelayConfig::from_env().unwrap();
        assert!(relay_config.authorization_is_sensitive());
        let handshake = relay_handshake(&relay_config).unwrap();
        assert_eq!(
            handshake.tenant_slug.as_deref(),
            Some("configured-relay-tenant")
        );
        assert_eq!(
            handshake.tenant_id.as_deref(),
            Some(relay_config.tenant_id())
        );
        let (_directory, repository) = definition_repository().await;
        let shutdown = CancellationToken::new();
        let (readiness_tx, mut readiness) = watch::channel(false);
        let relay = tokio::spawn(run_streaming_lite_at(
            shutdown.clone(),
            relay_config,
            repository,
            Arc::new(NoopRoles),
            readiness_tx,
            None,
        ));

        await_connections(&connections, 1).await;
        await_readiness(&mut readiness, true).await;
        shutdown.cancel();
        relay.await.unwrap().unwrap();
        assert!(!*readiness.borrow());
        server.abort();
    }

    #[tokio::test]
    async fn lite_relay_readiness_waits_for_frontend_admission_proof() {
        let _lock = ENVIRONMENT_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let connections = Arc::new(AtomicUsize::new(0));
        let server = start_relay(
            address,
            Arc::clone(&connections),
            CancellationToken::new(),
            false,
            None,
        )
        .await;
        let _environment =
            RelayEnvironment::set(&format!("http://{address}"), "unadmitted-relay-tenant");
        let relay_config = ControlPlaneRelayConfig::from_env().unwrap();
        let (_directory, repository) = definition_repository().await;
        let shutdown = CancellationToken::new();
        let (readiness_tx, mut readiness) = watch::channel(false);
        let relay = tokio::spawn(run_streaming_lite_at(
            shutdown.clone(),
            relay_config,
            repository,
            Arc::new(NoopRoles),
            readiness_tx,
            None,
        ));

        await_connections(&connections, 1).await;
        let opened = tokio::time::timeout(
            Duration::from_millis(500),
            readiness.wait_for(|ready| *ready),
        )
        .await;
        assert!(
            opened.is_err(),
            "transport establishment without Frontend admission proof opened readiness"
        );
        drop(opened);
        shutdown.cancel();
        relay.await.unwrap().unwrap();
        assert!(!*readiness.borrow());
        server.abort();
    }

    #[tokio::test]
    async fn lite_relay_survives_outage_and_reconnects() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let relay_url = format!("http://{address}");
        let connections = Arc::new(AtomicUsize::new(0));
        let first_outage = CancellationToken::new();
        let first_server = start_relay(
            address,
            Arc::clone(&connections),
            first_outage.clone(),
            true,
            None,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!first_server.is_finished(), "test relay failed to start");
        let (_directory, repository) = definition_repository().await;
        let shutdown = CancellationToken::new();
        let relay_config =
            ControlPlaneRelayConfig::new(&relay_url, TEST_BEARER_TOKEN, true).unwrap();
        let (readiness_tx, mut readiness) = watch::channel(false);
        let relay = tokio::spawn(run_streaming_lite_at(
            shutdown.clone(),
            relay_config,
            repository,
            Arc::new(NoopRoles),
            readiness_tx,
            None,
        ));

        await_connections(&connections, 1).await;
        await_readiness(&mut readiness, true).await;
        first_outage.cancel();
        await_readiness(&mut readiness, false).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        first_server.abort();
        first_server.await.unwrap_err();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!relay.is_finished(), "a relay outage must not fail Lite");

        let second_server = start_relay(
            address,
            Arc::clone(&connections),
            CancellationToken::new(),
            true,
            None,
        )
        .await;
        await_connections(&connections, 2).await;
        await_readiness(&mut readiness, true).await;
        shutdown.cancel();
        relay.await.unwrap().unwrap();
        second_server.abort();
    }

    #[tokio::test]
    async fn lite_relay_links_trigger_signal_from_first_task_dispatch() {
        let signal_id = Uuid::new_v4();
        let workflow_id = Uuid::new_v4();
        let workflow_instance_id = Uuid::new_v4();
        let dispatch = tc::TaskDispatch {
            task_instance_id: Uuid::new_v4().to_string(),
            task_id: Uuid::new_v4().to_string(),
            workflow_instance_id: workflow_instance_id.to_string(),
            workflow_id: workflow_id.to_string(),
            name: "dispatch-task".to_owned(),
            task_type: 0,
            nix_expression_path: "/p".to_owned(),
            nix_args: vec![],
            outputs: vec![],
            inputs: vec![],
            secrets: vec![],
            tenant_id: "test-tenant".to_owned(),
            originating_signal_id: Some(signal_id.to_string()),
            gate_signal_ids: Default::default(),
            gate_signal_ids_ambient: vec![],
            active_loop_targets: Vec::new(),
            loop_execution_context: None,
            loop_capability: None,
        };
        let delivery = RelayDelivery {
            effect_id: format!("task-dispatch:{}", dispatch.task_instance_id),
            source_adapter: TASK_DISPATCH_SOURCE_ADAPTER.to_owned(),
            effect_kind: EntityType::TaskQueueItem as i32,
            payload: dispatch.encode_to_vec(),
        };
        let message = ConductorRelayMessage {
            entity_type: EntityType::RelayDelivery as i32,
            payload: delivery.encode_to_vec(),
            tenant_id: None,
            tenant_slug: None,
        };

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let connections = Arc::new(AtomicUsize::new(0));
        let outage = CancellationToken::new();
        let server = start_relay(
            address,
            Arc::clone(&connections),
            outage.clone(),
            true,
            Some(message),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!server.is_finished(), "test relay failed to start");

        let (_directory, repository) = definition_repository().await;
        crate::signal_captures::insert(&repository, signal_id, workflow_id, Some(1), &[])
            .await
            .unwrap();
        let shutdown = CancellationToken::new();
        let relay_config =
            ControlPlaneRelayConfig::new(&format!("http://{address}"), TEST_BEARER_TOKEN, true)
                .unwrap();
        let (readiness_tx, _readiness) = watch::channel(false);
        let relay = tokio::spawn(run_streaming_lite_at(
            shutdown.clone(),
            relay_config,
            Arc::clone(&repository),
            Arc::new(NoopRoles),
            readiness_tx,
            None,
        ));

        await_connections(&connections, 1).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = crate::signal_captures::read(&repository, signal_id)
                    .await
                    .unwrap()
                    .unwrap();
                if row.materialized_run_id == Some(workflow_instance_id) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("trigger signal was not linked from the first Lite task dispatch");

        shutdown.cancel();
        relay.await.unwrap().unwrap();
        outage.cancel();
        server.abort();
    }

    #[tokio::test]
    async fn credential_rotation_probe_establishes_a_fresh_relay_stream() {
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap();
        drop(socket);
        let connections = Arc::new(AtomicUsize::new(0));
        let outage = CancellationToken::new();
        let server = start_relay(
            address,
            Arc::clone(&connections),
            outage.clone(),
            true,
            None,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let config =
            ControlPlaneRelayConfig::new(&format!("http://{address}"), TEST_BEARER_TOKEN, true)
                .unwrap();

        probe_relay_admission(config).await.unwrap();
        await_connections(&connections, 1).await;

        outage.cancel();
        server.abort();
    }
    #[test]
    fn stale_loop_execution_ack_relay_preserves_exact_coordinate() {
        let loop_execution_context = tc::LoopExecutionContext {
            loop_id: Uuid::new_v4().to_string(),
            activation_id: Uuid::new_v4().to_string(),
            iteration: 1,
            turn_id: Uuid::new_v4().to_string(),
            execution_id: Uuid::new_v4().to_string(),
        };
        let acknowledgement = tc::CancelTaskAck {
            task_instance_id: Uuid::new_v4().to_string(),
            workflow_instance_id: Uuid::new_v4().to_string(),
            outcome: tc::KillOutcome::Killed as i32,
            loop_execution_context: Some(loop_execution_context.clone()),
        }
        .encode_to_vec();

        let relayed = cancellation_ack_relay_message(&acknowledgement)
            .expect("valid acknowledgement must relay");
        assert_eq!(relayed.payload, acknowledgement);
        let decoded = tc::CancelTaskAck::decode(relayed.payload.as_slice())
            .expect("relayed acknowledgement decodes");
        assert_eq!(
            decoded.loop_execution_context,
            Some(loop_execution_context),
            "the relay must not infer or replace a stale execution coordinate"
        );
    }
    #[test]
    fn loop_control_response_settles_only_its_correlated_waiter() {
        let correlation_id = Uuid::new_v4();
        let (waiter, mut response_rx) = oneshot::channel();
        LOOP_CONTROL_PENDING
            .lock()
            .unwrap()
            .insert(correlation_id, waiter);
        let response = api::ApiCommandResponse {
            status_code: 404,
            payload: Some(api::api_command_response::Payload::LoopControl(
                api::LoopControlPayload {
                    outcome: Some(api::loop_control_payload::Outcome::Unknown(
                        api::loop_control_payload::Unknown {
                            message: "Loop not found".to_owned(),
                        },
                    )),
                },
            )),
        };
        let payload = api::LoopControlRelayResponse {
            correlation_id: correlation_id.to_string(),
            response: Some(response.clone()),
        }
        .encode_to_vec();

        assert!(settle_loop_control_response(&payload).unwrap());
        assert_eq!(response_rx.try_recv().unwrap(), response);
        assert!(!settle_loop_control_response(&payload).unwrap());
    }
}
