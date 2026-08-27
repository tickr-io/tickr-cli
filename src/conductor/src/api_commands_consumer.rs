//! Conductor side of the API Command bus.
//!
//! All-NATS, all-Redis, and Tickr Lite request/reply carry an encoded
//! `ApiCommandRequest` into the shared dispatcher and receive an encoded
//! `ApiCommandResponse` with the HTTP-equivalent `status_code` and exactly one
//! typed payload. Each distributed adapter binds its own queue/group consumer;
//! the local adapter is called by the sole Conductor-owned writer.
//!
//! The adapters process Commands serially. An in-flight long Command can
//! therefore head-of-line-block later requests, but every mutation passes
//! through one ordered writer boundary.

use anyhow::Result;
use async_nats::Client as NatsClient;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use prost::Message as _;
use serde_json::Value;
use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Mutex};
use tickr_ctx::envelope::SignalSource;
use tickr_proto::coord::command_bus::{
    CommandRequestMetadata, CORRELATION_HEADER, DEADLINE_HEADER, DEFAULT_MAX_IN_FLIGHT,
    DEFAULT_MAX_PAYLOAD_BYTES,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::cancel_pipeline::CancelTargetBody;
use crate::gate_index::GateIndex;
use crate::wakeup_translator::WakeupRelaySender;
use tickr_proto::tickr_api as api;

/// The single distributed subject all Command kinds travel on.
pub const COMMAND_SUBJECT: &str = tickr_proto::coord::all_nats::COMMAND_SUBJECT;

/// Queue group the conductor binds. One conductor per tenant today; the group
/// makes adding replicas a no-op rather than a fan-out-to-all.
pub const QUEUE_GROUP: &str = tickr_proto::coord::all_nats::COMMAND_QUEUE_GROUP;

/// Encoded Command dispatcher shared by the selected Command-bus consumer.
///
/// The transport receives only this role handler; repository and choreography
/// dependencies remain owned by the Conductor.
#[async_trait]
pub trait CommandBusHandler: Send + Sync {
    async fn handle(&self, payload: Vec<u8>) -> Vec<u8>;
}

/// Formation-selected Conductor side of the Command bus.
///
/// Implementations own their substrate client and protocol resources. The
/// Conductor component receives only this role-specific serving interface.
#[async_trait]
pub trait CommandBusConsumer: Send + Sync {
    async fn serve(
        &self,
        handler: Arc<dyn CommandBusHandler>,
        cancel: CancellationToken,
    ) -> Result<()>;
}

/// Fresh all-NATS Command-bus consumer.
pub struct NatsCommandBusConsumer {
    nats: NatsClient,
}

impl NatsCommandBusConsumer {
    pub fn new(nats: NatsClient) -> Self {
        Self { nats }
    }

    pub async fn connect(url: &str) -> Result<Self> {
        Ok(Self::new(async_nats::connect(url).await?))
    }
}

#[async_trait]
impl CommandBusConsumer for NatsCommandBusConsumer {
    async fn serve(
        &self,
        handler: Arc<dyn CommandBusHandler>,
        cancel: CancellationToken,
    ) -> Result<()> {
        start_with_handler(self.nats.clone(), cancel, move |payload| {
            let handler = Arc::clone(&handler);
            async move { handler.handle(payload).await }
        })
        .await
    }
}

/// Everything the dispatch arms need that isn't a process-wide singleton. The
/// relay sender and the gate index are carried so the trigger / cancel /
/// wakeup arms reach the same machinery the HTTP handlers use. ByTag cancel
/// materialization is reconciled from the shared SQL repository; the selected
/// Signal-applied notifier remains an optional latency hint.
#[derive(Clone)]
pub struct ApiCommandsState {
    pub definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    pub nats: NatsClient,
    pub trigger_scope_store: Option<Arc<dyn tickr_migrations::scope_repository::ScopeStore>>,
    pub signal_applied_notifications:
        crate::signal_applied_notifier::SharedSignalAppliedReconciliationStream,
    pub relay_sender: Arc<dyn WakeupRelaySender>,
    /// Outbound seam for `PatchWorkflowInstance` envelopes — trait-carried so
    /// the patch dispatch arm is testable without the relay client, matching
    /// `relay_sender`.
    pub patch_relay_sender: Arc<dyn crate::patch_pipeline::PatchRelaySender>,
    pub gate_index: GateIndex,
}

/// Command dependencies supplied through admitted role interfaces.
#[derive(Clone)]
pub struct SelectedApiCommandsState {
    pub definition_repository: Arc<tickr_migrations::backend::WriterRepositoryBundle>,
    pub trigger_scope_store: Arc<dyn tickr_migrations::scope_repository::ScopeStore>,
    pub relay_sender: Arc<dyn WakeupRelaySender>,
    pub patch_relay_sender: Arc<dyn crate::patch_pipeline::PatchRelaySender>,
    pub replay_relay_sender: Arc<dyn crate::replay_pipeline::ReplayRelaySender>,
    pub lifecycle_wakeups: crate::lifecycle_work::LifecycleWakeups,
    pub signal_applied_notifications:
        crate::signal_applied_notifier::SharedSignalAppliedReconciliationStream,
    pub gate_index: GateIndex,
}

/// Shared dependency view for the transport-independent Command dispatcher.
pub trait ApiCommandDispatchState {
    fn repositories(&self) -> &Arc<tickr_migrations::backend::WriterRepositoryBundle>;
    fn nats(&self) -> Option<&NatsClient>;
    fn trigger_scope_store(&self) -> Option<&dyn tickr_migrations::scope_repository::ScopeStore>;
    fn relay_sender(&self) -> &Arc<dyn WakeupRelaySender>;
    fn patch_relay_sender(&self) -> &Arc<dyn crate::patch_pipeline::PatchRelaySender>;
    fn replay_relay_sender(&self) -> Option<&Arc<dyn crate::replay_pipeline::ReplayRelaySender>>;
    fn lifecycle_wakeups(&self) -> Option<&crate::lifecycle_work::LifecycleWakeups> {
        None
    }
    fn signal_applied_notifications(
        &self,
    ) -> &crate::signal_applied_notifier::SharedSignalAppliedReconciliationStream;
    fn gate_index(&self) -> &GateIndex;
}

impl ApiCommandDispatchState for ApiCommandsState {
    fn repositories(&self) -> &Arc<tickr_migrations::backend::WriterRepositoryBundle> {
        &self.definition_repository
    }

    fn nats(&self) -> Option<&NatsClient> {
        Some(&self.nats)
    }

    fn trigger_scope_store(&self) -> Option<&dyn tickr_migrations::scope_repository::ScopeStore> {
        self.trigger_scope_store.as_deref()
    }

    fn relay_sender(&self) -> &Arc<dyn WakeupRelaySender> {
        &self.relay_sender
    }

    fn patch_relay_sender(&self) -> &Arc<dyn crate::patch_pipeline::PatchRelaySender> {
        &self.patch_relay_sender
    }

    fn replay_relay_sender(&self) -> Option<&Arc<dyn crate::replay_pipeline::ReplayRelaySender>> {
        None
    }

    fn signal_applied_notifications(
        &self,
    ) -> &crate::signal_applied_notifier::SharedSignalAppliedReconciliationStream {
        &self.signal_applied_notifications
    }

    fn gate_index(&self) -> &GateIndex {
        &self.gate_index
    }
}

impl ApiCommandDispatchState for SelectedApiCommandsState {
    fn repositories(&self) -> &Arc<tickr_migrations::backend::WriterRepositoryBundle> {
        &self.definition_repository
    }

    fn nats(&self) -> Option<&NatsClient> {
        None
    }

    fn trigger_scope_store(&self) -> Option<&dyn tickr_migrations::scope_repository::ScopeStore> {
        Some(self.trigger_scope_store.as_ref())
    }

    fn relay_sender(&self) -> &Arc<dyn WakeupRelaySender> {
        &self.relay_sender
    }

    fn patch_relay_sender(&self) -> &Arc<dyn crate::patch_pipeline::PatchRelaySender> {
        &self.patch_relay_sender
    }

    fn replay_relay_sender(&self) -> Option<&Arc<dyn crate::replay_pipeline::ReplayRelaySender>> {
        Some(&self.replay_relay_sender)
    }

    fn lifecycle_wakeups(&self) -> Option<&crate::lifecycle_work::LifecycleWakeups> {
        Some(&self.lifecycle_wakeups)
    }

    fn signal_applied_notifications(
        &self,
    ) -> &crate::signal_applied_notifier::SharedSignalAppliedReconciliationStream {
        &self.signal_applied_notifications
    }

    fn gate_index(&self) -> &GateIndex {
        &self.gate_index
    }
}

#[async_trait]
impl CommandBusHandler for ApiCommandsState {
    async fn handle(&self, payload: Vec<u8>) -> Vec<u8> {
        handle_local_request(self, &payload).await
    }
}

#[async_trait]
impl CommandBusHandler for SelectedApiCommandsState {
    async fn handle(&self, payload: Vec<u8>) -> Vec<u8> {
        handle_local_request(self, &payload).await
    }
}

/// Bind the queue-group subscriber and process commands serially until the
/// cancellation token fires.
pub async fn start(state: ApiCommandsState, cancel: CancellationToken) -> Result<()> {
    NatsCommandBusConsumer::new(state.nats.clone())
        .serve(Arc::new(state), cancel)
        .await
}

struct PendingCommand {
    metadata: CommandRequestMetadata,
    payload: Vec<u8>,
    reply: async_nats::Subject,
}

/// Serve the all-NATS Command bus through one bounded, serial mutation path.
///
/// Public only so the backend-law suite can exercise the real transport with
/// a deterministic handler; production uses [`start`].
pub async fn start_with_handler<F, Fut>(
    nats: NatsClient,
    cancel: CancellationToken,
    handler: F,
) -> Result<()>
where
    F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Vec<u8>> + Send + 'static,
{
    let mut sub = nats
        .queue_subscribe(COMMAND_SUBJECT, QUEUE_GROUP.into())
        .await?;
    nats.flush().await?;
    println!(
        "api_commands_consumer: subscribed, subject={}, queue_group={}",
        COMMAND_SUBJECT, QUEUE_GROUP
    );

    let correlations = Arc::new(Mutex::new(HashSet::with_capacity(DEFAULT_MAX_IN_FLIGHT)));
    let (sender, mut receiver) = mpsc::channel::<PendingCommand>(DEFAULT_MAX_IN_FLIGHT);
    let worker_nats = nats.clone();
    let worker_correlations = Arc::clone(&correlations);
    let worker_cancel = cancel.child_token();
    let worker_cancelled = worker_cancel.clone();
    let worker = tokio::spawn(async move {
        loop {
            let pending = tokio::select! {
                _ = worker_cancelled.cancelled() => break,
                pending = receiver.recv() => {
                    let Some(pending) = pending else { break };
                    pending
                }
            };
            let correlation_id = pending.metadata.correlation_id;
            let response = if pending.metadata.is_expired() {
                admission_error(
                    408,
                    api::CommandErrorCode::BadRequest,
                    "command deadline expired before dispatch",
                )
            } else {
                tokio::select! {
                    _ = worker_cancelled.cancelled() => break,
                    response = handler(pending.payload) => response,
                }
            };
            publish_reply(&worker_nats, pending.reply, response).await;
            remove_correlation(&worker_correlations, correlation_id);
        }
        match worker_correlations.lock() {
            Ok(mut active) => active.clear(),
            Err(poisoned) => poisoned.into_inner().clear(),
        }
    });

    loop {
        let msg = tokio::select! {
            _ = cancel.cancelled() => {
                println!("api_commands_consumer: shutdown signal received");
                break;
            }
            maybe_msg = sub.next() => {
                let Some(msg) = maybe_msg else {
                    println!("api_commands_consumer: subscription ended");
                    break;
                };
                msg
            }
        };
        let Some(reply) = msg.reply.clone() else {
            eprintln!("api_commands_consumer: message without reply subject, dropping");
            continue;
        };
        if msg.payload.len() > DEFAULT_MAX_PAYLOAD_BYTES {
            publish_reply(
                &nats,
                reply,
                admission_error(
                    413,
                    api::CommandErrorCode::BadRequest,
                    "command payload too large",
                ),
            )
            .await;
            continue;
        }
        let metadata = match request_metadata(&msg) {
            Ok(metadata) => metadata,
            Err(message) => {
                publish_reply(
                    &nats,
                    reply,
                    admission_error(400, api::CommandErrorCode::BadRequest, message),
                )
                .await;
                continue;
            }
        };
        if metadata.is_expired() {
            publish_reply(
                &nats,
                reply,
                admission_error(
                    408,
                    api::CommandErrorCode::BadRequest,
                    "command deadline expired before admission",
                ),
            )
            .await;
            continue;
        }

        let admission_error_message =
            match reserve_correlation(&correlations, metadata.correlation_id) {
                CorrelationAdmission::Accepted => None,
                CorrelationAdmission::Duplicate => Some((
                    409,
                    api::CommandErrorCode::BadRequest,
                    "duplicate command correlation",
                )),
                CorrelationAdmission::Saturated => Some((
                    503,
                    api::CommandErrorCode::Unavailable,
                    "command consumer saturated",
                )),
                CorrelationAdmission::Unavailable => Some((
                    503,
                    api::CommandErrorCode::Unavailable,
                    "command consumer unavailable",
                )),
            };
        if let Some((status, code, message)) = admission_error_message {
            publish_reply(&nats, reply, admission_error(status, code, message)).await;
            continue;
        }

        let correlation_id = metadata.correlation_id;
        if sender
            .try_send(PendingCommand {
                metadata,
                payload: msg.payload.to_vec(),
                reply: reply.clone(),
            })
            .is_err()
        {
            remove_correlation(&correlations, correlation_id);
            publish_reply(
                &nats,
                reply,
                admission_error(
                    503,
                    api::CommandErrorCode::Unavailable,
                    "command consumer saturated",
                ),
            )
            .await;
        }
    }

    sub.unsubscribe().await?;
    nats.flush().await?;
    worker_cancel.cancel();
    drop(sender);
    let _ = worker.await;
    Ok(())
}

fn request_metadata(msg: &async_nats::Message) -> Result<CommandRequestMetadata, &'static str> {
    let headers = msg.headers.as_ref().ok_or("missing command metadata")?;
    let correlation_id = headers
        .get(CORRELATION_HEADER)
        .ok_or("missing command correlation")?
        .as_str()
        .parse()
        .map_err(|_| "invalid command correlation")?;
    let deadline_unix_ms = headers
        .get(DEADLINE_HEADER)
        .ok_or("missing command deadline")?
        .as_str()
        .parse()
        .map_err(|_| "invalid command deadline")?;
    Ok(CommandRequestMetadata {
        correlation_id,
        deadline_unix_ms,
    })
}

fn admission_error(status: u32, code: api::CommandErrorCode, message: &str) -> Vec<u8> {
    error_response(status, code, message.to_string()).encode_to_vec()
}

async fn publish_reply(nats: &NatsClient, reply: async_nats::Subject, response: Vec<u8>) {
    if let Err(e) = nats.publish(reply, response.into()).await {
        eprintln!("api_commands_consumer: failed to publish reply: {}", e);
        return;
    }
    if let Err(e) = nats.flush().await {
        eprintln!("api_commands_consumer: flush after reply failed: {}", e);
    }
}

enum CorrelationAdmission {
    Accepted,
    Duplicate,
    Saturated,
    Unavailable,
}

fn reserve_correlation(
    correlations: &Mutex<HashSet<Uuid>>,
    correlation_id: Uuid,
) -> CorrelationAdmission {
    let Ok(mut active) = correlations.lock() else {
        return CorrelationAdmission::Unavailable;
    };
    if active.contains(&correlation_id) {
        CorrelationAdmission::Duplicate
    } else if active.len() >= DEFAULT_MAX_IN_FLIGHT {
        CorrelationAdmission::Saturated
    } else {
        active.insert(correlation_id);
        CorrelationAdmission::Accepted
    }
}

fn remove_correlation(correlations: &Mutex<HashSet<Uuid>>, correlation_id: Uuid) {
    match correlations.lock() {
        Ok(mut active) => {
            active.remove(&correlation_id);
        }
        Err(poisoned) => {
            poisoned.into_inner().remove(&correlation_id);
        }
    }
}

/// Decode the envelope and dispatch by command kind. A malformed envelope is a
/// 400 with a `BAD_REQUEST` error payload — the API renders it as a 400.
async fn handle(state: &impl ApiCommandDispatchState, payload: &[u8]) -> api::ApiCommandResponse {
    let request = match api::ApiCommandRequest::decode(payload) {
        Ok(r) => r,
        Err(e) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                format!("malformed ApiCommandRequest: {}", e),
            );
        }
    };

    let is_mutation = is_mutating_request(&request.body);
    if is_mutation {
        use tickr_migrations::definition_repository::GuestMutationAdmission;

        match state
            .repositories()
            .guest_mutation_admission(Utc::now())
            .await
        {
            Ok(GuestMutationAdmission::Allowed) => {}
            Ok(GuestMutationAdmission::LeaseExpired { lease_deadline }) => {
                return error_response(
                    409,
                    api::CommandErrorCode::GuestLeaseExpired,
                    format!("Guest lease expired at {lease_deadline}"),
                );
            }
            Ok(GuestMutationAdmission::TenantLifecycle { lifecycle }) => {
                return error_response(
                    409,
                    api::CommandErrorCode::GuestTenantLifecycle,
                    format!("Guest Tenant lifecycle is {}", lifecycle.as_str()),
                );
            }
            Err(_) => {
                return error_response(
                    503,
                    api::CommandErrorCode::Internal,
                    "Guest mutation admission authority unavailable".to_owned(),
                );
            }
        }
    }

    match request.body {
        Some(api::api_command_request::Body::Register(req)) => dispatch_register(state, req).await,
        Some(api::api_command_request::Body::Trigger(req)) => dispatch_trigger(state, req).await,
        Some(api::api_command_request::Body::Wakeup(req)) => dispatch_wakeup(state, req).await,
        Some(api::api_command_request::Body::Cancel(req)) => dispatch_cancel(state, req).await,
        Some(api::api_command_request::Body::Patch(req)) => dispatch_patch(state, req).await,
        Some(api::api_command_request::Body::Replay(req)) => dispatch_replay(state, req).await,
        Some(api::api_command_request::Body::Ping(_)) => dispatch_ping(),
        Some(api::api_command_request::Body::LoopControl(req)) => dispatch_loop_control(req).await,
        Some(api::api_command_request::Body::CompactionRedrive(req)) => {
            dispatch_compaction_redrive(state, req).await
        }
        Some(api::api_command_request::Body::SetWorkflowStatus(req)) => {
            dispatch_set_workflow_status(state, req).await
        }
        None => unsupported_response(),
    }
}

fn is_mutating_request(body: &Option<api::api_command_request::Body>) -> bool {
    !matches!(body, Some(api::api_command_request::Body::Ping(_)) | None)
}

/// Dispatch one encoded production Command envelope without selecting a
/// transport. Tickr Lite and admitted distributed consumers call the same
/// path before returning through their selected Command-bus implementation.
pub async fn handle_local_request(state: &impl ApiCommandDispatchState, payload: &[u8]) -> Vec<u8> {
    handle(state, payload).await.encode_to_vec()
}

#[async_trait]
trait LoopControlRelaySender: Sync {
    async fn send(&self, request: api::LoopControlRequest) -> Result<api::ApiCommandResponse>;
}

struct RuntimeLoopControlRelaySender;

#[async_trait]
impl LoopControlRelaySender for RuntimeLoopControlRelaySender {
    async fn send(&self, request: api::LoopControlRequest) -> Result<api::ApiCommandResponse> {
        crate::relay::request_loop_control(request).await
    }
}

/// Validate one Loop-control command at the Conductor writer boundary, then
/// relay it to the Server that owns the authoritative Loop activation.
async fn dispatch_loop_control(request: api::LoopControlRequest) -> api::ApiCommandResponse {
    dispatch_loop_control_through(
        &RuntimeLoopControlRelaySender,
        request,
        tickr_proto::TenantId::from_env(),
    )
    .await
}

async fn dispatch_loop_control_through(
    relay: &dyn LoopControlRelaySender,
    request: api::LoopControlRequest,
    expected_tenant: tickr_proto::TenantId,
) -> api::ApiCommandResponse {
    let invalid = |message: &str| {
        loop_control_response(
            400,
            api::loop_control_payload::Outcome::Invalid(api::loop_control_payload::Invalid {
                message: message.to_owned(),
            }),
        )
    };

    match request.tenant_id.parse::<tickr_proto::TenantId>() {
        Ok(tenant_id) if tenant_id == expected_tenant => {}
        Ok(_) => return invalid("Tenant scope does not match this Data plane"),
        Err(_) => return invalid("invalid Tenant id"),
    }
    if Uuid::parse_str(&request.workflow_instance_id).is_err() {
        return invalid("invalid Workflow-instance id");
    }
    if request.loop_name.trim().is_empty() {
        return invalid("Loop name must not be empty");
    }
    if Uuid::parse_str(&request.expected_activation_id).is_err() {
        return invalid("invalid expected activation id");
    }
    if Uuid::parse_str(&request.idempotency_key).is_err() {
        return invalid("invalid Idempotency-Key");
    }
    if !matches!(
        api::LoopControlCommand::try_from(request.command),
        Ok(api::LoopControlCommand::Done
            | api::LoopControlCommand::Fail
            | api::LoopControlCommand::Cancel)
    ) {
        return invalid("command must be done, fail, or cancel");
    }

    match relay.send(request).await {
        Ok(response) => response,
        Err(error) => error_response(
            503,
            api::CommandErrorCode::Unavailable,
            format!("Loop-control relay unavailable: {error}"),
        ),
    }
}

/// Record one tenant-scoped, idempotent operator redrive request through the
/// Conductor-owned writer. The selected Compaction drain performs the durable
/// restage; this command never bypasses the formation adapter.
async fn dispatch_compaction_redrive(
    state: &impl ApiCommandDispatchState,
    request: api::CompactionRedriveRequest,
) -> api::ApiCommandResponse {
    use tickr_migrations::compaction_quarantine_repository::CompactionRedriveRequestOutcome;

    let quarantine_id = match Uuid::parse_str(&request.quarantine_id) {
        Ok(id) => id,
        Err(error) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                format!("invalid Compaction quarantine id: {error}"),
            );
        }
    };
    let idempotency_key = request.idempotency_key.trim();
    if idempotency_key.is_empty() || idempotency_key.len() > 256 {
        return error_response(
            400,
            api::CommandErrorCode::BadRequest,
            "Compaction redrive requires a 1..=256 byte idempotency key".to_owned(),
        );
    }
    match state
        .repositories()
        .request_compaction_redrive(
            tickr_proto::TenantId::from_env(),
            quarantine_id,
            idempotency_key,
            Utc::now(),
        )
        .await
    {
        Ok(outcome @ CompactionRedriveRequestOutcome::Requested(_))
        | Ok(outcome @ CompactionRedriveRequestOutcome::Idempotent(_)) => {
            let (status_code, record) = match outcome {
                CompactionRedriveRequestOutcome::Requested(record) => (202, record),
                CompactionRedriveRequestOutcome::Idempotent(record) => (200, record),
                _ => unreachable!("matched requested or idempotent redrive"),
            };
            api::ApiCommandResponse {
                status_code,
                payload: Some(api::api_command_response::Payload::CompactionRedrive(
                    api::CompactionRedrivePayload {
                        requested: true,
                        redrive_id: record
                            .redrive_id
                            .expect("requested redrive has durable identity")
                            .to_string(),
                        state: record.state.as_str().to_owned(),
                    },
                )),
            }
        }
        Ok(CompactionRedriveRequestOutcome::NotFound) => error_response(
            404,
            api::CommandErrorCode::NotFound,
            "Compaction quarantine record not found".to_owned(),
        ),
        Ok(CompactionRedriveRequestOutcome::Conflict) => error_response(
            409,
            api::CommandErrorCode::BadRequest,
            "Compaction quarantine redrive idempotency conflict".to_owned(),
        ),
        Err(error) => error_response(500, api::CommandErrorCode::Internal, error.to_string()),
    }
}

/// "does the command consumer answer" probe — a dedicated variant rather than a
/// reuse of a read command, so it touches no state. It powers the health
/// surface's Conductor row, which is honestly a *command-plane-responsive* check
/// (the command consumer answered), not a claim that the relay loop is live.
fn dispatch_ping() -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code: 200,
        payload: Some(api::api_command_response::Payload::Ping(
            api::PingPayload {},
        )),
    }
}

/// Run the patch pipeline and project its ingress verdict onto the wire
/// envelope. Document validity (Nickel eval + well-formed kernel ops) is
/// checked here synchronously — a bad document is a 400 and never opens a
/// row. Everything after ingress is asynchronous: the reply only carries the
/// minted `patch_id` the submitter polls the lifecycle row by.
async fn dispatch_patch(
    state: &impl ApiCommandDispatchState,
    req: api::PatchRequest,
) -> api::ApiCommandResponse {
    use crate::patch_pipeline::{parse_patch_document, process_patch, PatchError, PatchIngress};

    let workflow_instance_id = match Uuid::parse_str(&req.workflow_instance_id) {
        Ok(id) => id,
        Err(e) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                format!("invalid workflow_instance_id: {}", e),
            );
        }
    };

    let parsed = match parse_patch_document(&req.nickel_source).await {
        Ok(parsed) => parsed,
        Err(e) => {
            return error_response(400, api::CommandErrorCode::BadRequest, e.to_string());
        }
    };

    // Mint the patch identity at ingress. `patch_key` derives from it
    // (UUIDv5 over the target instance), so every re-drive of this ingressed
    // request lands on the same lifecycle row.
    let patch_id = Uuid::new_v4();

    match process_patch(
        state.repositories().as_ref(),
        state.patch_relay_sender().as_ref(),
        workflow_instance_id,
        patch_id,
        parsed,
        // Arrived over the command bus — an externally-authored patch.
        crate::patch_pipeline::PatchProvenance::External,
    )
    .await
    {
        Ok(PatchIngress::Accepted {
            patch_id,
            patch_key,
            build_jobs,
        }) => {
            // Build-at-patch: publish the per-task jobs after the ingress
            // transaction committed (publish-after-commit ordering). A
            // publish failure leaves the row at `Building` — loud and
            // pollable — while the server's stall-TTL backstop bounds the
            // instance's wait.
            if !build_jobs.is_empty() {
                if let Some(nats) = state.nats() {
                    if let Err(e) =
                        crate::patch_pipeline::publish_patch_build_jobs(nats, &build_jobs).await
                    {
                        eprintln!(
                            "patch {} build-job publish failed: {} (row stays Building)",
                            patch_key, e
                        );
                    }
                } else if let Some(wakeups) = state.lifecycle_wakeups() {
                    let _ = wakeups.notify(crate::lifecycle_work::LifecyclePipeline::PatchBuild);
                }
            }
            patch_response(
                202,
                api::patch_payload::Outcome::Accepted(api::patch_payload::Accepted {
                    patch_id: patch_id.to_string(),
                    patch_key: patch_key.to_string(),
                }),
            )
        }
        Ok(PatchIngress::RejectedInProgress {
            patch_id, reason, ..
        }) => patch_response(
            409,
            api::patch_payload::Outcome::Rejected(api::patch_payload::Rejected {
                patch_id: patch_id.to_string(),
                reason,
            }),
        ),
        // Unreachable from the bus (a fresh submit mints a fresh patch_id) —
        // covered for completeness: a replayed row acknowledges ingress.
        Ok(PatchIngress::Replayed { row }) => patch_response(
            202,
            api::patch_payload::Outcome::Accepted(api::patch_payload::Accepted {
                patch_id: row.patch_id.to_string(),
                patch_key: row.patch_key.to_string(),
            }),
        ),
        Err(e @ PatchError::Parse(_)) => {
            error_response(400, api::CommandErrorCode::BadRequest, e.to_string())
        }
        Err(e @ PatchError::Persist(_)) => {
            error_response(500, api::CommandErrorCode::Internal, e.to_string())
        }
    }
}

/// Run the replay pipeline and project its ingress verdict onto the wire
/// envelope. The replay's carried state is minted conductor-side from the
/// archive inside `process_replay` — this arm only decodes the constrained
/// request shape (which has no field able to carry a seed) and maps outcomes.
async fn dispatch_replay(
    state: &impl ApiCommandDispatchState,
    req: api::ReplayRequest,
) -> api::ApiCommandResponse {
    use crate::replay_pipeline::{
        process_replay, DefaultReplayRelaySender, ReplayError, ReplayIngress, ReplayRelaySender,
        ReplayRequest as PReq,
    };

    let source_instance_id = match Uuid::parse_str(&req.source_instance_id) {
        Ok(id) => id,
        Err(e) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                format!("invalid source_instance_id: {}", e),
            );
        }
    };

    // `resume_from` is a set of HyperNode ids; a malformed entry is a 400.
    let mut resume_from = Vec::with_capacity(req.resume_from.len());
    for raw in &req.resume_from {
        match Uuid::parse_str(raw) {
            Ok(id) => resume_from.push(id),
            Err(e) => {
                return error_response(
                    400,
                    api::CommandErrorCode::BadRequest,
                    format!("invalid resume_from id `{}`: {}", raw, e),
                );
            }
        }
    }
    let resume_from = if resume_from.is_empty() {
        None
    } else {
        Some(resume_from)
    };

    // The inputs shadow arrives as `map<string, string>` with JSON-encoded
    // values (the Wakeup-captures wire convention); decode each back to its
    // JSON value. A malformed encoding is a 400.
    let mut inputs = std::collections::HashMap::with_capacity(req.inputs.len());
    for (key, raw) in req.inputs {
        match serde_json::from_str::<serde_json::Value>(&raw) {
            Ok(value) => {
                inputs.insert(key, value);
            }
            Err(e) => {
                return error_response(
                    400,
                    api::CommandErrorCode::BadRequest,
                    format!("invalid inputs value for `{}`: {}", key, e),
                );
            }
        }
    }

    let pipeline_req = PReq {
        source_instance_id,
        resume_from,
        name: req.name,
        idempotency_key: req.idempotency_key,
        inputs,
    };

    let distributed_sender;
    let sender: &dyn ReplayRelaySender = if let Some(sender) = state.replay_relay_sender() {
        sender.as_ref()
    } else {
        distributed_sender = DefaultReplayRelaySender {
            nats: state
                .nats()
                .expect("distributed Command state carries NATS")
                .clone(),
        };
        &distributed_sender
    };

    match process_replay(state.repositories().as_ref(), sender, pipeline_req).await {
        Ok(ReplayIngress::Accepted {
            replay_instance_id,
            doomed,
        }) => replay_response(
            202,
            api::replay_payload::Outcome::Accepted(api::replay_payload::Accepted {
                replay_instance_id: replay_instance_id.to_string(),
                doomed: doomed.iter().map(|d| d.to_string()).collect(),
            }),
        ),
        Ok(ReplayIngress::Deduplicated { replay_instance_id }) => replay_response(
            200,
            api::replay_payload::Outcome::Deduplicated(api::replay_payload::Deduplicated {
                replay_instance_id: replay_instance_id.to_string(),
            }),
        ),
        Ok(ReplayIngress::VersionUnresolvable { replay_instance_id }) => replay_response(
            404,
            api::replay_payload::Outcome::VersionUnresolvable(
                api::replay_payload::VersionUnresolvable {
                    replay_instance_id: replay_instance_id.to_string(),
                },
            ),
        ),
        Err(e @ ReplayError::RootUnfireable { .. })
        | Err(e @ ReplayError::NoFailedNodes)
        // A shadow key that is not a declared trigger capture of the pinned
        // version (undeclared, or a task-produced value that is never
        // shadowable) is a caller error — a bad request.
        | Err(e @ ReplayError::ShadowUndeclared { .. })
        | Err(e @ ReplayError::ShadowTaskProduced { .. }) => {
            error_response(400, api::CommandErrorCode::BadRequest, e.to_string())
        }
        // The replayed run's own re-hydration never completed — a precondition
        // conflict, not a bad request.
        Err(e @ ReplayError::ParentNeverHydrated { .. })
        // The pinned version's declared-capture schema is not resolvable from
        // the definition mirror, so the shadow cannot be validated — a
        // precondition conflict.
        | Err(e @ ReplayError::ShadowSchemaUnresolvable { .. }) => {
            error_response(409, api::CommandErrorCode::BadRequest, e.to_string())
        }
        Err(e @ ReplayError::Persist(_)) | Err(e @ ReplayError::Archive(_)) => {
            error_response(500, api::CommandErrorCode::Internal, e.to_string())
        }
    }
}

async fn dispatch_set_workflow_status(
    state: &impl ApiCommandDispatchState,
    request: api::SetWorkflowStatusRequest,
) -> api::ApiCommandResponse {
    use std::time::Duration;
    use tickr_migrations::backend::RepositoryErrorKind;
    use tickr_migrations::definition_repository::{
        DefinitionApplicationResult, DefinitionStatusTarget,
    };
    use tickr_proto::workflow::WorkflowStatus;

    let workflow_id = match Uuid::parse_str(&request.workflow_id) {
        Ok(id) => id,
        Err(error) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                format!("invalid Workflow id: {error}"),
            );
        }
    };
    let target = match WorkflowStatus::try_from(request.target) {
        Ok(WorkflowStatus::Active) => DefinitionStatusTarget::Active,
        Ok(WorkflowStatus::Inactive) => DefinitionStatusTarget::Inactive,
        Err(_) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                "invalid Workflow status".to_owned(),
            );
        }
    };
    let version = match state
        .repositories()
        .create_definition_status_version(workflow_id, target)
        .await
    {
        Ok(Some(version)) => version,
        Ok(None) => {
            return error_response(
                404,
                api::CommandErrorCode::NotFound,
                "Workflow not found".to_owned(),
            );
        }
        Err(error) => {
            let (status, code) = match error.kind() {
                RepositoryErrorKind::ConstraintConflict => (409, api::CommandErrorCode::BadRequest),
                _ => (500, api::CommandErrorCode::Internal),
            };
            return error_response(status, code, error.to_string());
        }
    };

    let application = if version.application == DefinitionApplicationResult::Pending {
        // The committed SQL row is authoritative; the formation hint only requests an earlier scan.
        if let Some(nats) = state.nats() {
            let _ = crate::submission_consumer::publish_submission(
                nats,
                &crate::submission_consumer::SubmissionMessage {
                    workflow_id,
                    workflow_version: version.workflow_version,
                },
            )
            .await;
        } else if let Some(wakeups) = state.lifecycle_wakeups() {
            let _ = wakeups.notify(crate::lifecycle_work::LifecyclePipeline::Submission);
        }
        let repositories = Arc::clone(state.repositories());
        let wait = async {
            loop {
                match repositories
                    .definition_application_result(workflow_id, version.workflow_version)
                    .await
                    .map_err(|error| error.to_string())?
                {
                    Some(DefinitionApplicationResult::Pending) => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Some(result) => return Ok::<_, String>(result),
                    None => {
                        return Err(
                            "Workflow status version disappeared before application".to_owned()
                        );
                    }
                }
            }
        };
        match tokio::time::timeout(Duration::from_secs(30), wait).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => {
                return error_response(500, api::CommandErrorCode::Internal, error.to_string());
            }
            Err(_) => {
                return error_response(
                    503,
                    api::CommandErrorCode::Unavailable,
                    "Workflow status application is still pending".to_owned(),
                );
            }
        }
    } else {
        version.application.clone()
    };

    let application = match application {
        DefinitionApplicationResult::Applied => {
            api::set_workflow_status_payload::Application::Applied(
                api::set_workflow_status_payload::Applied {},
            )
        }
        DefinitionApplicationResult::Superseded { current_version } => {
            api::set_workflow_status_payload::Application::Superseded(
                api::set_workflow_status_payload::Superseded { current_version },
            )
        }
        DefinitionApplicationResult::TenantExpired => {
            return error_response(
                410,
                api::CommandErrorCode::BadRequest,
                "Tenant expired before workflow status application".to_owned(),
            );
        }
        DefinitionApplicationResult::Pending => unreachable!("wait returned a terminal result"),
    };
    api::ApiCommandResponse {
        status_code: 200,
        payload: Some(api::api_command_response::Payload::SetWorkflowStatus(
            api::SetWorkflowStatusPayload {
                workflow_id: workflow_id.to_string(),
                workflow_version: version.workflow_version,
                status: request.target,
                effect_id: version.effect_id,
                created: version.created,
                application: Some(application),
            },
        )),
    }
}

/// Run the register pipeline and project its outcome onto the wire envelope.
/// The error `Display` strings are the exact HTTP messages today's handler
/// returns; the API renders them into register's historical body shape.
async fn dispatch_register(
    state: &impl ApiCommandDispatchState,
    req: api::RegisterRequest,
) -> api::ApiCommandResponse {
    use crate::register_pipeline::{
        process_register, process_register_local, RegisterError, RegisterOutcome, RegisterRequest,
    };

    let pipeline_req = RegisterRequest {
        nickel_source: req.nickel_source,
        namespace: req.namespace,
    };
    let result = if let Some(nats) = state.nats() {
        process_register(state.repositories().as_ref(), nats, pipeline_req).await
    } else {
        process_register_local(state.repositories().as_ref(), pipeline_req).await
    };
    if matches!(
        &result,
        Ok(RegisterOutcome::Inserted { .. } | RegisterOutcome::BuildRequeued { .. })
    ) {
        if let Some(wakeups) = state.lifecycle_wakeups() {
            let _ = wakeups.notify(crate::lifecycle_work::LifecyclePipeline::DefinitionBuild);
        }
    }
    match result {
        Ok(RegisterOutcome::Inserted {
            workflow_id,
            workflow_version,
            task_count,
            message,
        }) => register_response(
            202,
            api::register_payload::Outcome::Inserted(api::register_payload::Inserted {
                workflow_id: workflow_id.to_string(),
                workflow_version,
                task_count: task_count as u32,
                message,
            }),
        ),
        Ok(RegisterOutcome::NoOp {
            workflow_id,
            workflow_version,
            message,
        }) => register_response(
            200,
            api::register_payload::Outcome::NoOp(api::register_payload::NoOp {
                workflow_id: workflow_id.to_string(),
                workflow_version,
                message,
            }),
        ),
        Ok(RegisterOutcome::Refreshed {
            workflow_id,
            workflow_version,
            message,
        }) => register_response(
            200,
            api::register_payload::Outcome::Refreshed(api::register_payload::Refreshed {
                workflow_id: workflow_id.to_string(),
                workflow_version,
                message,
            }),
        ),
        Ok(RegisterOutcome::BuildRequeued {
            workflow_id,
            workflow_version,
            task_count,
            message,
        }) => register_response(
            202,
            api::register_payload::Outcome::BuildRequeued(api::register_payload::BuildRequeued {
                workflow_id: workflow_id.to_string(),
                workflow_version,
                task_count: task_count as u32,
                message,
            }),
        ),
        Err(e @ RegisterError::Parse(_)) => {
            error_response(400, api::CommandErrorCode::BadRequest, e.to_string())
        }
        Err(e @ RegisterError::Timeout) => {
            error_response(408, api::CommandErrorCode::ParseTimeout, e.to_string())
        }
        Err(RegisterError::Persist(error)) => {
            if error.kind() == tickr_migrations::backend::RepositoryErrorKind::ConstraintConflict {
                error_response(409, api::CommandErrorCode::BadRequest, error.to_string())
            } else {
                error_response(500, api::CommandErrorCode::Internal, error.to_string())
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum InstanceAdmissionWaitError {
    #[error("Workflow instance admission is still pending")]
    Timeout,
    #[error("{0}")]
    Repository(String),
}

async fn await_instance_admission(
    repositories: &tickr_migrations::backend::WriterRepositoryBundle,
    signal_id: Uuid,
) -> Result<
    tickr_migrations::activity_repository::InstanceAdmissionResult,
    InstanceAdmissionWaitError,
> {
    let wait = async {
        loop {
            match repositories
                .instance_admission_result(signal_id)
                .await
                .map_err(|error| InstanceAdmissionWaitError::Repository(error.to_string()))?
            {
                Some(result) => return Ok(result),
                None => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), wait)
        .await
        .map_err(|_| InstanceAdmissionWaitError::Timeout)?
}

fn instance_admission_rejection_response(
    rejection: tickr_migrations::activity_repository::InstanceAdmissionRejectionRecord,
) -> api::ApiCommandResponse {
    let (code, message) = match rejection.code.as_str() {
        "LEASE_EXPIRED" => (
            api::CommandErrorCode::GuestLeaseExpired,
            format!(
                "Guest lease expired at {}",
                rejection
                    .lease_deadline
                    .as_deref()
                    .unwrap_or("unknown deadline")
            ),
        ),
        "TENANT_LIFECYCLE" => (
            api::CommandErrorCode::GuestTenantLifecycle,
            format!(
                "Guest Tenant lifecycle is {}",
                rejection.tenant_lifecycle.as_deref().unwrap_or("unknown")
            ),
        ),
        "WORKFLOW_INACTIVE" => (
            api::CommandErrorCode::WorkflowInactive,
            format!(
                "Workflow latest version {} is Inactive",
                rejection
                    .workflow_version
                    .map(|version| version.to_string())
                    .unwrap_or_else(|| "unknown".to_owned())
            ),
        ),
        "WORKFLOW_CONCURRENCY_LIMIT" => (
            api::CommandErrorCode::WorkflowConcurrencyLimit,
            format!(
                "Workflow concurrent instance limit {} reached",
                rejection
                    .limit
                    .map(|limit| limit.to_string())
                    .unwrap_or_else(|| "unknown".to_owned())
            ),
        ),
        "TENANT_CONCURRENCY_LIMIT" => (
            api::CommandErrorCode::TenantConcurrencyLimit,
            format!(
                "Tenant concurrent instance limit {} reached",
                rejection
                    .limit
                    .map(|limit| limit.to_string())
                    .unwrap_or_else(|| "unknown".to_owned())
            ),
        ),
        _ => {
            return error_response(
                500,
                api::CommandErrorCode::Internal,
                "unknown Workflow instance admission rejection".to_owned(),
            )
        }
    };
    error_response(409, code, message)
}

/// Run the trigger pipeline and project its outcome onto the wire envelope.
/// The pipeline (`trigger_pipeline::process_trigger`) is already
/// transport-agnostic — this arm is the bus adapter: it decodes the wire
/// shape, hardcodes `SignalSource::Manual` (preserving today's HTTP behavior;
/// auth-driven source attribution is deferred), forwards the minted `Signal`
/// over the relay on `Fresh`, and maps outcomes / errors to the HTTP-equivalent
/// status the API forwards verbatim.
async fn dispatch_trigger(
    state: &impl ApiCommandDispatchState,
    req: api::TriggerRequest,
) -> api::ApiCommandResponse {
    use crate::trigger_pipeline::{
        process_trigger, TriggerError, TriggerOutcome, TriggerRequest as PReq,
    };

    // workflow_id is validated API-side too; parse defensively here so a
    // malformed id surfaces as today's 400 rather than a panic.
    let workflow_id = match Uuid::parse_str(&req.workflow_id) {
        Ok(id) => id,
        Err(_) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                "invalid workflow id".to_string(),
            )
        }
    };
    let scheduled_at = match req.scheduled_at.as_deref() {
        Some(s) => match DateTime::parse_from_rfc3339(s) {
            Ok(dt) => Some(dt.with_timezone(&Utc)),
            Err(_) => {
                return error_response(
                    400,
                    api::CommandErrorCode::BadRequest,
                    "invalid scheduled_at".to_string(),
                )
            }
        },
        None => None,
    };
    let inputs = match req.inputs.as_deref() {
        Some(bytes) => match serde_json::from_slice::<Value>(bytes) {
            Ok(v) => Some(v),
            Err(_) => {
                return error_response(
                    400,
                    api::CommandErrorCode::BadRequest,
                    "invalid inputs JSON".to_string(),
                )
            }
        },
        None => None,
    };

    // HTTP-shaped hashing: the workflow_id rides in the URL path on the API
    // side, so the idempotency hash keys only `inputs` (matching the HTTP
    // trigger handler, not the wider NATS-ingress tuple).
    let hash_payload = inputs.clone().unwrap_or(Value::Object(Default::default()));
    let scheduled_at_str = scheduled_at.map(|dt| dt.to_rfc3339());
    let activity = crate::trigger_pipeline::HttpTriggerActivity {
        event_id: Uuid::new_v4(),
        received_at: Utc::now(),
    };

    let pipeline_req = PReq {
        workflow_id,
        scheduled_at,
        inputs,
        idempotency_key: req.idempotency_key,
        source: SignalSource::Manual,
        hash_payload,
        name: req.name,
        activity: Some(activity),
    };

    let result = if let Some(scope_store) = state.trigger_scope_store() {
        crate::trigger_pipeline::process_trigger_with_scope_store(
            state.repositories().as_ref(),
            scope_store,
            pipeline_req,
        )
        .await
    } else if let Some(nats) = state.nats() {
        process_trigger(state.repositories().as_ref(), nats, pipeline_req).await
    } else {
        crate::trigger_pipeline::process_trigger_local(state.repositories().as_ref(), pipeline_req)
            .await
    };
    let outcome = match result {
        Ok(o) => o,
        Err(TriggerError::WorkflowNotFound { .. }) => {
            return error_response(
                404,
                api::CommandErrorCode::NotFound,
                "workflow not found".to_string(),
            )
        }
        Err(TriggerError::InputsProvidedButNoCaptures) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                "workflow declares no captures; remove the `inputs` field or extend the workflow definition with captures".to_string(),
            )
        }
        Err(TriggerError::CapturesExtractionFailed {
            name,
            jsonpath,
            message,
        }) => {
            return error_response(
                400,
                api::CommandErrorCode::BadRequest,
                format!(
                    "capture `{}` JSONPath `{}` failed to apply: {}",
                    name, jsonpath, message
                ),
            )
        }
        Err(e @ TriggerError::WorkflowLookup(_))
        | Err(e @ TriggerError::Idempotency(_))
        | Err(e @ TriggerError::RepositoryWrite(_))
        | Err(e @ TriggerError::NatsWrite(_))
        | Err(e @ TriggerError::ScopeWrite(_))
        | Err(e @ TriggerError::EffectsEncoding(_)) => {
            return error_response(500, api::CommandErrorCode::Internal, e.to_string())
        }
    };
    let await_server_admission =
        std::env::var_os(tickr_proto::installation::GUEST_EXPIRY_OPERATION_ID_ENV).is_some();

    match outcome {
        TriggerOutcome::Fresh {
            signal_id,
            signal,
            event_id,
            ..
        } => {
            if event_id.is_some() {
                match state
                    .repositories()
                    .mark_activity_signal_dispatching(signal_id)
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        return error_response(
                            500,
                            api::CommandErrorCode::Internal,
                            "Activity Signal relation unavailable".to_string(),
                        )
                    }
                    Err(error) => {
                        return error_response(
                            500,
                            api::CommandErrorCode::Internal,
                            error.to_string(),
                        )
                    }
                }
            }
            // The HTTP trigger path blocks on the relay send and surfaces a
            // failure as 503; the committed Signal remains Dispatching.
            if let Err(e) = state.relay_sender().send(&signal).await {
                return error_response(
                    503,
                    api::CommandErrorCode::Unavailable,
                    format!("relay unreachable: {}", e),
                );
            }
            if await_server_admission {
                match await_instance_admission(state.repositories().as_ref(), signal_id).await {
                    Ok(
                        tickr_migrations::activity_repository::InstanceAdmissionResult::Admitted {
                            ..
                        },
                    ) => {}
                    Ok(
                        tickr_migrations::activity_repository::InstanceAdmissionResult::Rejected(
                            rejection,
                        ),
                    ) => return instance_admission_rejection_response(rejection),
                    Err(InstanceAdmissionWaitError::Timeout) => {
                        return error_response(
                            503,
                            api::CommandErrorCode::Unavailable,
                            "Workflow instance admission is still pending".to_owned(),
                        )
                    }
                    Err(InstanceAdmissionWaitError::Repository(error)) => {
                        return error_response(500, api::CommandErrorCode::Internal, error)
                    }
                }
            }
            trigger_response(
                200,
                api::trigger_payload::Outcome::Fresh(api::trigger_payload::Fresh {
                    signal_id: signal_id.to_string(),
                    scheduled_at: scheduled_at_str,
                    event_id: event_id.map(|id| id.to_string()),
                }),
            )
        }
        TriggerOutcome::Deduplicated {
            original_signal_id,
            event_id,
        } => {
            if await_server_admission {
                match await_instance_admission(state.repositories().as_ref(), original_signal_id)
                    .await
                {
                    Ok(
                        tickr_migrations::activity_repository::InstanceAdmissionResult::Admitted {
                            ..
                        },
                    ) => {}
                    Ok(
                        tickr_migrations::activity_repository::InstanceAdmissionResult::Rejected(
                            rejection,
                        ),
                    ) => return instance_admission_rejection_response(rejection),
                    Err(InstanceAdmissionWaitError::Timeout) => {
                        return error_response(
                            503,
                            api::CommandErrorCode::Unavailable,
                            "Workflow instance admission is still pending".to_owned(),
                        )
                    }
                    Err(InstanceAdmissionWaitError::Repository(error)) => {
                        return error_response(500, api::CommandErrorCode::Internal, error)
                    }
                }
            }
            trigger_response(
                200,
                api::trigger_payload::Outcome::Deduplicated(api::trigger_payload::Deduplicated {
                    original_signal_id: original_signal_id.to_string(),
                    scheduled_at: scheduled_at_str,
                    event_id: event_id.map(|id| id.to_string()),
                }),
            )
        }
        TriggerOutcome::Conflict {
            original_signal_id,
            original_hash,
            your_hash,
        } => trigger_response(
            409,
            api::trigger_payload::Outcome::Conflict(api::trigger_payload::Conflict {
                original_signal_id: original_signal_id.to_string(),
                original_input_hash: original_hash,
                your_input_hash: your_hash,
            }),
        ),
    }
}

/// Run the wakeup translator and project its outcome onto the wire envelope.
/// `wakeup_translator::process_wakeup` is already transport-agnostic; this arm
/// passes the subscriber state's `gate_index` and `relay_sender` through, the
/// same handles the HTTP wakeup handler uses.
async fn dispatch_wakeup(
    state: &impl ApiCommandDispatchState,
    req: api::WakeupRequest,
) -> api::ApiCommandResponse {
    use crate::wakeup_translator::{
        process_wakeup, process_wakeup_with_scope_store, WakeupOutcome, WakeupRequest as PReq,
    };

    let payload = match req.payload.as_deref() {
        Some(bytes) => match serde_json::from_slice::<Value>(bytes) {
            Ok(v) => Some(v),
            Err(_) => {
                return error_response(
                    400,
                    api::CommandErrorCode::BadRequest,
                    "invalid payload JSON".to_string(),
                )
            }
        },
        None => None,
    };

    let pipeline_req = PReq {
        name: req.name,
        payload,
        idempotency_key: req.idempotency_key,
    };

    let result = if let Some(scope_store) = state.trigger_scope_store() {
        process_wakeup_with_scope_store(
            state.repositories().as_ref(),
            scope_store,
            state.relay_sender().as_ref(),
            state.gate_index(),
            pipeline_req,
        )
        .await
    } else if let Some(nats) = state.nats() {
        process_wakeup(
            state.repositories().as_ref(),
            nats,
            state.relay_sender().as_ref(),
            state.gate_index(),
            pipeline_req,
        )
        .await
    } else {
        crate::wakeup_translator::process_wakeup_local(
            state.repositories().as_ref(),
            state.relay_sender().as_ref(),
            state.gate_index(),
            pipeline_req,
        )
        .await
    };
    match result {
        Ok(WakeupOutcome::Fresh {
            signal_id,
            matched_workflows,
            gates_matched,
        }) => wakeup_response(
            200,
            api::wakeup_payload::Outcome::Fresh(api::wakeup_payload::Fresh {
                signal_id: signal_id.to_string(),
                matched_workflows,
                gates_matched,
            }),
        ),
        Ok(WakeupOutcome::Deduplicated { original_signal_id }) => wakeup_response(
            200,
            api::wakeup_payload::Outcome::Deduplicated(api::wakeup_payload::Deduplicated {
                original_signal_id: original_signal_id.to_string(),
            }),
        ),
        Ok(WakeupOutcome::Conflict {
            original_signal_id,
            original_hash,
            your_hash,
        }) => wakeup_response(
            409,
            api::wakeup_payload::Outcome::Conflict(api::wakeup_payload::Conflict {
                original_signal_id: original_signal_id.to_string(),
                original_input_hash: original_hash,
                your_input_hash: your_hash,
            }),
        ),
        Err(e) => error_response(500, api::CommandErrorCode::Internal, format!("{}", e)),
    }
}

/// Run the cancel pipeline and project its outcome onto the wire envelope.
/// The pipeline owns idempotency, durable ByTag Signal staging, relay
/// forwarding, bounded materialization reconciliation, and audit projection.
async fn dispatch_cancel(
    state: &impl ApiCommandDispatchState,
    req: api::CancelRequest,
) -> api::ApiCommandResponse {
    use crate::cancel_pipeline::{
        process_cancel, CancelError, CancelOutcome, CancelRequest as PReq,
    };

    let Some(proto_target) = req.target.and_then(|t| t.target) else {
        return error_response(
            400,
            api::CommandErrorCode::BadRequest,
            "missing `target`".to_string(),
        );
    };
    let target = match proto_target {
        api::cancel_target::Target::Instance(i) => {
            let workflow_instance_id = match Uuid::parse_str(&i.workflow_instance_id) {
                Ok(id) => id,
                Err(_) => {
                    return error_response(
                        400,
                        api::CommandErrorCode::BadRequest,
                        "invalid workflow_instance_id".to_string(),
                    )
                }
            };
            let node_id = match i.node_id.as_deref() {
                Some(s) => match Uuid::parse_str(s) {
                    Ok(id) => Some(id),
                    Err(_) => {
                        return error_response(
                            400,
                            api::CommandErrorCode::BadRequest,
                            "invalid node_id".to_string(),
                        )
                    }
                },
                None => None,
            };
            CancelTargetBody::Instance {
                workflow_instance_id,
                node_id,
            }
        }
        api::cancel_target::Target::ByTag(b) => CancelTargetBody::ByTag { filter: b.filter },
    };

    let pipeline_req = PReq {
        target,
        note: req.note,
        idempotency_key: req.idempotency_key,
    };

    let result = if let Some(nats) = state.nats() {
        process_cancel(
            state.repositories().as_ref(),
            nats,
            state.signal_applied_notifications().as_ref(),
            pipeline_req,
        )
        .await
    } else {
        crate::cancel_pipeline::process_cancel_local(
            state.repositories().as_ref(),
            state.signal_applied_notifications().as_ref(),
            pipeline_req,
        )
        .await
    };
    match result {
        Ok(CancelOutcome::Instance { signal_id }) => cancel_response(
            200,
            api::cancel_payload::Outcome::Instance(api::cancel_payload::Instance {
                signal_id: signal_id.to_string(),
            }),
        ),
        Ok(CancelOutcome::ByTag {
            signal_id,
            instances_matched,
        }) => cancel_response(
            200,
            api::cancel_payload::Outcome::ByTag(api::cancel_payload::ByTag {
                signal_id: signal_id.to_string(),
                instances_matched,
            }),
        ),
        Ok(CancelOutcome::Deduplicated { original_signal_id }) => cancel_response(
            200,
            api::cancel_payload::Outcome::Deduplicated(api::cancel_payload::Deduplicated {
                original_signal_id: original_signal_id.to_string(),
            }),
        ),
        Ok(CancelOutcome::Conflict {
            original_signal_id,
            original_hash,
            your_hash,
        }) => cancel_response(
            409,
            api::cancel_payload::Outcome::Conflict(api::cancel_payload::Conflict {
                original_signal_id: original_signal_id.to_string(),
                original_input_hash: original_hash,
                your_input_hash: your_hash,
            }),
        ),
        Err(CancelError::ByTagTimeout { signal_id }) => error_response(
            503,
            api::CommandErrorCode::Unavailable,
            format!("timed out waiting for durable Signal materialization; signal_id={signal_id}"),
        ),
        Err(e @ CancelError::RelayUnreachable(_)) => {
            error_response(503, api::CommandErrorCode::Unavailable, e.to_string())
        }
        Err(
            e @ CancelError::SerializeTarget(_)
            | e @ CancelError::IdempotencyBucket(_)
            | e @ CancelError::IdempotencyCheck(_)
            | e @ CancelError::DurableSignalState(_),
        ) => error_response(500, api::CommandErrorCode::Internal, e.to_string()),
    }
}

/// Wrap a replay ingress outcome in the response envelope.
fn replay_response(
    status_code: u32,
    outcome: api::replay_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Replay(
            api::ReplayPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Wrap a patch ingress outcome in the response envelope.
fn patch_response(
    status_code: u32,
    outcome: api::patch_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Patch(
            api::PatchPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Wrap a cancel outcome in the response envelope.
fn cancel_response(
    status_code: u32,
    outcome: api::cancel_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Cancel(
            api::CancelPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Wrap a Loop-control logical or validation outcome in its typed envelope.
fn loop_control_response(
    status_code: u32,
    outcome: api::loop_control_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::LoopControl(
            api::LoopControlPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Wrap a wakeup outcome in the response envelope.
fn wakeup_response(
    status_code: u32,
    outcome: api::wakeup_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Wakeup(
            api::WakeupPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Wrap a trigger outcome in the response envelope.
fn trigger_response(
    status_code: u32,
    outcome: api::trigger_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Trigger(
            api::TriggerPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Wrap a register outcome in the response envelope.
fn register_response(
    status_code: u32,
    outcome: api::register_payload::Outcome,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Register(
            api::RegisterPayload {
                outcome: Some(outcome),
            },
        )),
    }
}

/// Build an error-payload response carrying the HTTP-equivalent status and a
/// typed error code.
fn error_response(
    status_code: u32,
    code: api::CommandErrorCode,
    message: String,
) -> api::ApiCommandResponse {
    api::ApiCommandResponse {
        status_code,
        payload: Some(api::api_command_response::Payload::Error(
            api::ErrorPayload {
                code: code as i32,
                message,
            },
        )),
    }
}

/// Reply for a command kind this conductor doesn't handle (a not-yet-wired
/// variant, or an empty envelope). The API forwards this as 501 Not
/// Implemented.
fn unsupported_response() -> api::ApiCommandResponse {
    error_response(
        501,
        api::CommandErrorCode::UnsupportedCommand,
        "command not supported by this conductor".to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::num::NonZeroUsize;
    use tickr_migrations::backend::RepositoryFactory;
    use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
    use tickr_proto::config::DataPlaneSql;

    fn valid_loop_control_request() -> api::LoopControlRequest {
        api::LoopControlRequest {
            tenant_id: tickr_proto::TenantId::from_slug("test").to_string(),
            workflow_instance_id: Uuid::new_v4().to_string(),
            loop_name: "review".to_owned(),
            expected_activation_id: Uuid::new_v4().to_string(),
            command: api::LoopControlCommand::Done as i32,
            idempotency_key: Uuid::new_v4().to_string(),
        }
    }

    struct SuccessfulLoopControlRelay;

    #[async_trait]
    impl LoopControlRelaySender for SuccessfulLoopControlRelay {
        async fn send(&self, request: api::LoopControlRequest) -> Result<api::ApiCommandResponse> {
            Ok(loop_control_response(
                200,
                api::loop_control_payload::Outcome::Result(api::loop_control_payload::Result {
                    status: api::LoopControlResultStatus::Applied as i32,
                    command_id: request.idempotency_key,
                    loop_id: Uuid::new_v4().to_string(),
                    activation_id: request.expected_activation_id,
                    activation_state: api::LoopActivationState::Succeeded as i32,
                    reason: None,
                }),
            ))
        }
    }

    #[tokio::test]
    async fn loop_control_command_is_validated_then_relayed() {
        let valid = dispatch_loop_control_through(
            &SuccessfulLoopControlRelay,
            valid_loop_control_request(),
            tickr_proto::TenantId::from_slug("test"),
        )
        .await;
        assert_eq!(valid.status_code, 200);
        assert!(matches!(
            valid.payload,
            Some(api::api_command_response::Payload::LoopControl(
                api::LoopControlPayload {
                    outcome: Some(api::loop_control_payload::Outcome::Result(_)),
                }
            ))
        ));

        let mut invalid = valid_loop_control_request();
        invalid.command = api::LoopControlCommand::Unspecified as i32;
        let invalid = dispatch_loop_control_through(
            &SuccessfulLoopControlRelay,
            invalid,
            tickr_proto::TenantId::from_slug("test"),
        )
        .await;
        assert_eq!(invalid.status_code, 400);
        assert!(matches!(
            invalid.payload,
            Some(api::api_command_response::Payload::LoopControl(
                api::LoopControlPayload {
                    outcome: Some(api::loop_control_payload::Outcome::Invalid(_)),
                }
            ))
        ));

        let mut foreign = valid_loop_control_request();
        foreign.tenant_id = tickr_proto::TenantId::from_slug("foreign-tenant").to_string();
        let foreign = dispatch_loop_control_through(
            &SuccessfulLoopControlRelay,
            foreign,
            tickr_proto::TenantId::from_slug("test"),
        )
        .await;
        assert_eq!(foreign.status_code, 400);
        assert!(matches!(
            foreign.payload,
            Some(api::api_command_response::Payload::LoopControl(
                api::LoopControlPayload {
                    outcome: Some(api::loop_control_payload::Outcome::Invalid(_)),
                }
            ))
        ));
    }

    #[tokio::test]
    async fn selected_api_command_state_dispatches_without_a_nats_handle() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}",
            directory.path().join("commands.db").display()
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
        let writer = Arc::new(
            RepositoryFactory::new(DataPlaneSql::Sqlite { url })
                .open_writer()
                .await
                .unwrap(),
        );
        let capacity = NonZeroUsize::new(4).unwrap();
        let (build, _) = crate::build_pipeline::definition_build_notifications(capacity);
        let (patch, _) = crate::patch_pipeline::local::patch_work_notifications(capacity);
        let (submission, _) =
            crate::submission_consumer::local::definition_submission_notifications(capacity);
        let (signal_notifier, signal_notifications) =
            crate::signal_applied_notifier::signal_applied_notifications(capacity);
        let state = SelectedApiCommandsState {
            definition_repository: writer.clone(),
            trigger_scope_store: writer.clone(),
            relay_sender: Arc::new(crate::wakeup_translator::DefaultRelaySender),
            patch_relay_sender: Arc::new(crate::patch_pipeline::DefaultPatchRelaySender),
            replay_relay_sender: Arc::new(
                crate::replay_pipeline::ScopeStoreReplayRelaySender::new(writer),
            ),
            lifecycle_wakeups: crate::lifecycle_work::LifecycleWakeups::new(
                build, patch, submission,
            ),
            signal_applied_notifications:
                crate::signal_applied_notifier::SignalAppliedNotificationRoles::new(
                    signal_notifier,
                    signal_notifications,
                )
                .reconciliation(),
            gate_index: crate::gate_index_lifecycle::gate_index(),
        };
        assert!(state.nats().is_none());
        let request = api::ApiCommandRequest {
            body: Some(api::api_command_request::Body::Ping(Default::default())),
        };
        let response = api::ApiCommandResponse::decode(
            handle_local_request(&state, &request.encode_to_vec())
                .await
                .as_slice(),
        )
        .unwrap();
        assert_eq!(response.status_code, 200);
        assert!(matches!(
            response.payload,
            Some(api::api_command_response::Payload::Ping(_))
        ));
    }
}
