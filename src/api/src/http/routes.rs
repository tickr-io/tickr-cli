//! HTTP routes for the tickr API component.

use crate::commands::client::{
    bus_error_response, public_error_message, BusError, CommandBus, CommandDeadlines,
};
use anyhow::Result;
use async_nats::Client;
use axum::{
    extract::{OriginalUri, Path, Query, RawQuery, Request, State},
    http::{header, HeaderMap, StatusCode},
    middleware::{from_fn_with_state, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Datelike, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tickr_executor::log_stream::LogStreamProvider;
use tickr_proto::tickr_api as api;
use tokio::sync::watch;
use utoipa::{IntoParams, PartialSchema, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

pub type FormationReadiness = Arc<dyn Fn() -> bool + Send + Sync>;
pub type FormationDiagnostics = Arc<dyn Fn() -> serde_json::Value + Send + Sync>;
pub type EventPullDiagnostics = Arc<dyn Fn() -> super::health::EventPullHealth + Send + Sync>;

/// Header name signaling whether the live half of a merged-list response was
/// successfully fetched. Picked instead of a body envelope so existing UI
/// consumers reading the array shape stay drop-in compatible.
const LIVE_DATA_AVAILABLE_HEADER: axum::http::HeaderName =
    axum::http::HeaderName::from_static("x-live-data-available");
const RESULT_TRUNCATED_HEADER: axum::http::HeaderName =
    axum::http::HeaderName::from_static("x-tickr-result-truncated");
const MAX_BOUNDED_TOP_LIMIT: usize = 200;

fn typed_code(prefix: &str, id: Uuid) -> String {
    format!("{prefix}-{}", tickr_proto::operator_code(&id))
}

fn typed_code_str(prefix: &str, id: &str) -> String {
    super::dto::operator_code_for(prefix, id)
}

fn workflow_instance_row_with_code(
    mut row: super::dto::WorkflowInstanceResponse,
) -> super::dto::WorkflowInstanceResponse {
    row.workflow_instance_code = typed_code_str("WI", &row.id);
    row
}

fn upcoming_instance_with_code(
    mut row: super::dto::UpcomingInstanceResponse,
) -> super::dto::UpcomingInstanceResponse {
    row.workflow_instance_code = typed_code_str("WI", &row.workflow_instance_id);
    row
}

fn task_instance_row_with_codes(
    mut row: super::dto::TaskInstanceResponse,
) -> super::dto::TaskInstanceResponse {
    row.task_instance_code = typed_code_str("TI", &row.id);
    row.workflow_instance_code = typed_code_str("WI", &row.workflow_instance_id);
    row
}

fn clock_instance_with_code(mut row: super::dto::ClockInstance) -> super::dto::ClockInstance {
    row.workflow_instance_code = typed_code_str("WI", &row.id);
    row
}

fn enrich_graph_signal_codes(graph: &mut tickr_proto::instance::SnapshotGraph) {
    for gate in graph.edges.iter_mut().flat_map(|edge| &mut edge.gates) {
        gate.signal_code = gate.signal_id.as_deref().map(|id| typed_code_str("SG", id));
    }
}

fn instance_snapshot_with_codes(
    mut snapshot: tickr_proto::instance::InstanceSnapshot,
) -> tickr_proto::instance::InstanceSnapshot {
    snapshot.workflow_instance_code = typed_code_str("WI", &snapshot.id);
    for task in &mut snapshot.task_instances {
        task.task_instance_code = typed_code_str("TI", &task.id);
    }
    if let Some(provenance) = snapshot.triggered_by.as_mut() {
        provenance.signal_code = provenance
            .signal_id
            .as_deref()
            .map(|id| typed_code_str("SG", id));
        if let Some(source) = provenance.source_instance.as_mut() {
            source.code = typed_code_str("WI", &source.id);
        }
    }
    if let Some(graph) = snapshot.graph.as_mut() {
        enrich_graph_signal_codes(graph);
    }
    for graph in snapshot.version_snapshots.values_mut() {
        enrich_graph_signal_codes(graph);
    }
    snapshot
}

/// Response returned by the hello endpoint.
#[derive(Serialize, ToSchema)]
struct HelloResponse {
    message: String,
}

/// Response returned by the readiness endpoint (`GET /health`). Distinct from
/// the operator health surface (`GET /api/health`, `health::HealthResponse`):
/// this is the stateless load-balancer liveness probe, not a platform status.
#[derive(Serialize, ToSchema)]
struct ReadinessResponse {
    status: String,
}

/// Response returned by the tenant endpoint. Identifies the single tenant this
/// API component serves (resolved from `TICKR_TENANT_SLUG` at startup): the
/// human-readable `slug`, the derived 36-char UUID `id`, and a live count of
/// workflow definitions registered under it. Snake-case on the wire, matching
/// the other DTOs.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum GuestLifecycleResponse {
    Active,
    Draining,
    Fenced,
    Expired,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum MutationAdmissionResponse {
    Allowed,
    Closed,
}

#[derive(Serialize, ToSchema)]
#[schema(as = TenantInfo)]
struct TenantInfoResponse {
    slug: String,
    id: String,
    workflow_count: i64,
    tier: Option<String>,
    lease_deadline: Option<DateTime<Utc>>,
    drain_deadline: Option<DateTime<Utc>>,
    lifecycle: Option<GuestLifecycleResponse>,
    mutation_admission: MutationAdmissionResponse,
    guest_frontend_url: Option<String>,
}
#[derive(Serialize, ToSchema)]
struct CompactionQuarantineResponse {
    id: String,
    tenant_id: String,
    workflow_instance_id: Option<String>,
    workflow_instance_code: Option<String>,
    payload_digest: String,
    source: String,
    source_reference: String,
    state: String,
    failure_class: String,
    error_fingerprint: String,
    latest_error: String,
    attempts: u64,
    first_seen_at: String,
    last_seen_at: String,
    redrive_id: Option<String>,
    redrive_requested_at: Option<String>,
    redrive_started_at: Option<String>,
    redrive_completed_at: Option<String>,
    redrive_error: Option<String>,
}

#[derive(Serialize, ToSchema)]
struct CompactionQuarantinePageResponse {
    items: Vec<CompactionQuarantineResponse>,
    next_cursor: Option<String>,
}

#[derive(Deserialize, IntoParams)]
struct CompactionQuarantineQuery {
    state: Option<String>,
    cursor: Option<String>,
    #[param(minimum = 1, maximum = 100)]
    limit: Option<u32>,
}

#[derive(Serialize, ToSchema)]
struct CompactionRedriveResponse {
    id: String,
    redrive_id: String,
    state: String,
}

#[derive(Deserialize, IntoParams)]
struct TerminalRunsQuery {
    workflow_id: Option<String>,
    state: Option<String>,
    scheduled_from: Option<String>,
    scheduled_to: Option<String>,
    cursor: Option<String>,
    #[param(minimum = 1, maximum = 100)]
    limit: Option<u32>,
}

#[derive(Serialize, ToSchema)]
struct TerminalRunResponse {
    id: String,
    workflow_instance_code: String,
    workflow_id: String,
    workflow_version: i64,
    name: String,
    state: String,
    scheduled_at: Option<String>,
    archived_at: String,
    task_count: usize,
}

#[derive(Serialize, ToSchema)]
struct TerminalRunsPageResponse {
    items: Vec<TerminalRunResponse>,
    next_cursor: Option<String>,
}

/// One immutable Console asset compiled into the Tickr data-plane binary.
#[derive(Clone, Copy)]
pub struct ConsoleAsset {
    bytes: &'static [u8],
    content_type: &'static str,
}

impl ConsoleAsset {
    pub const fn new(bytes: &'static [u8], content_type: &'static str) -> Self {
        Self {
            bytes,
            content_type,
        }
    }

    pub const fn bytes(self) -> &'static [u8] {
        self.bytes
    }

    pub const fn content_type(self) -> &'static str {
        self.content_type
    }
}

pub type ConsoleAssetResolver = fn(&str) -> Option<ConsoleAsset>;

/// Application state shared across handlers. Every SQL-backed handler receives
/// only the selected read-only repository operation bundle.
#[derive(Clone)]
pub struct AppState {
    // Present only in the distributed formation; Tickr Lite selects local
    // query roles and must never open a NATS connection.
    nats: Option<Arc<Client>>,
    command_bus: CommandBus,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    scope_reader: Arc<dyn tickr_migrations::scope_repository::ScopeReader>,
    // HTTP client to the Control plane's HTTP subquery channel for live-state
    // reads. Separate from the Conductor relay so UI query load cannot
    // head-of-line block system communication.
    control_plane: Arc<super::control_plane_client::ControlPlaneClient>,
    // Task-log dispatcher with both stores injected: MinIO (terminal blobs)
    // and NATS KV (live streamed batches).
    logs: Arc<super::logs_resolver::LogsResolver>,
    // Per-command deadlines for write requests forwarded over the command bus.
    deadlines: CommandDeadlines,
    // Tickr Lite publishes this only after complete formation admission.
    lite_ready: Option<Arc<std::sync::atomic::AtomicBool>>,
    distributed_ready: Option<FormationReadiness>,
    distributed_diagnostics: Option<FormationDiagnostics>,
    lite_event_pull: Option<EventPullDiagnostics>,
    console_assets: Option<ConsoleAssetResolver>,
    executor_fleet: Arc<dyn tickr_executor::local_pickup::ExecutorFleetStatus>,
    // Immutable, location-free projection of the admitted formation descriptor.
    lite_formation: Option<super::health::ResolvedFormationHealth>,
}

/// Hello endpoint — `GET /`. Names the API component so an operator hitting the
/// port directly can tell which binary answered.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/", responses((status = 200, body = HelloResponse)))]
async fn hello_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    if let Some(resolve) = state.console_assets {
        return serve_console_asset(resolve, "index.html");
    }
    Json(HelloResponse {
        message: "Hello from Tickr API".to_string(),
    })
    .into_response()
}

fn readiness_status(ready: bool) -> StatusCode {
    if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

fn lite_admits_request(path: &str, ready: bool) -> bool {
    ready || path == "/api/health" || !path.starts_with("/api/")
}

async fn lite_admission_guard(
    State(ready): State<Arc<std::sync::atomic::AtomicBool>>,
    request: Request,
    next: Next,
) -> Response {
    if !lite_admits_request(
        request.uri().path(),
        ready.load(std::sync::atomic::Ordering::Acquire),
    ) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "Tickr Lite is not ready"})),
        )
            .into_response();
    }
    next.run(request).await
}

async fn formation_admission_guard(
    State(ready): State<FormationReadiness>,
    request: Request,
    next: Next,
) -> Response {
    if !lite_admits_request(request.uri().path(), ready()) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "the selected formation is not ready"})),
        )
            .into_response();
    }
    next.run(request).await
}

/// Readiness probe — `GET /health`. A real readiness signal for operators,
/// distinct from the marginal hello. Returns `{"status": "ok"}` once the
/// server is accepting connections.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/health", responses((status = 200, body = ReadinessResponse)))]
async fn health_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let ready = state
        .distributed_ready
        .as_ref()
        .map(|ready| ready())
        .or_else(|| {
            state
                .lite_ready
                .as_ref()
                .map(|ready| ready.load(std::sync::atomic::Ordering::Acquire))
        })
        .unwrap_or(true);
    let status = readiness_status(ready);
    (
        status,
        Json(ReadinessResponse {
            status: if ready { "ok" } else { "not_ready" }.to_string(),
        }),
    )
}

/// Handler for `GET /api/health` — the operator health surface. The selected
/// read-only repository owns its SQL probe.
/// byte-for-byte the same work as any other request. Distinct from the top-level
/// `/health` readiness probe above.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/health", responses((status = 200, body = super::health::HealthResponse)))]
async fn api_health_handler(
    State(state): State<Arc<AppState>>,
) -> Json<super::health::HealthResponse> {
    let report = if let Some(formation) = state.lite_formation.as_ref() {
        super::health::build_lite_health_report(
            &state.repositories,
            &state.command_bus,
            &state.control_plane,
            state.executor_fleet.as_ref(),
            formation,
            state
                .lite_event_pull
                .as_ref()
                .expect("Tickr Lite AppState carries Event Pull diagnostics")(),
            state
                .lite_ready
                .as_ref()
                .expect("Tickr Lite AppState carries readiness")
                .load(std::sync::atomic::Ordering::Acquire),
            state.deadlines.ping,
        )
        .await
    } else {
        super::health::build_health_report_with_fleet_status(
            &state.repositories,
            state.nats.as_deref(),
            &state.command_bus,
            &state.control_plane,
            state.executor_fleet.as_ref(),
            state.deadlines.ping,
            state
                .distributed_diagnostics
                .as_ref()
                .map(|diagnostics| diagnostics()),
        )
        .await
    };
    Json(report)
}

/// Handler for `GET /api/tenant`. Reflects the env-bound tenant this component
/// serves: `slug` and `id` come straight from the resolved environment (no DB),
/// and `workflow_count` is a live `count(DISTINCT id)` over the tenant-scoped
/// pool. The slug is resolved through the same rule the id derives from
/// (`TenantId`), so the two always agree.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/tenant", responses((status = 200, body = TenantInfoResponse), (status = 500)))]
async fn tenant_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let result = async {
        let workflow_count = state.repositories.count_definitions().await?;
        let guest = state
            .repositories
            .guest_tenant_information(Utc::now())
            .await?;
        Ok::<_, tickr_migrations::backend::RepositoryError>((workflow_count, guest))
    }
    .await;

    match result {
        Ok((workflow_count, guest)) => {
            use tickr_migrations::definition_repository::{
                GuestMutationAdmission, GuestMutationLifecycle,
            };
            let tier = guest
                .as_ref()
                .map(|_| "guest".to_owned())
                .or_else(|| std::env::var("TICKR_TENANT_TIER").ok());
            let lease_deadline = guest.as_ref().map(|guest| guest.lease_deadline);
            let drain_deadline = guest.as_ref().map(|guest| guest.drain_deadline);
            let lifecycle = guest.as_ref().map(|guest| match guest.lifecycle {
                GuestMutationLifecycle::Active => GuestLifecycleResponse::Active,
                GuestMutationLifecycle::Draining => GuestLifecycleResponse::Draining,
                GuestMutationLifecycle::Fenced => GuestLifecycleResponse::Fenced,
                GuestMutationLifecycle::Expired => GuestLifecycleResponse::Expired,
            });
            let mutation_admission =
                guest
                    .as_ref()
                    .map_or(MutationAdmissionResponse::Allowed, |guest| {
                        match guest.mutation_admission {
                            GuestMutationAdmission::Allowed => MutationAdmissionResponse::Allowed,
                            GuestMutationAdmission::LeaseExpired { .. }
                            | GuestMutationAdmission::TenantLifecycle { .. } => {
                                MutationAdmissionResponse::Closed
                            }
                        }
                    });
            let guest_frontend_url = guest
                .as_ref()
                .and_then(|_| std::env::var("TICKR_CTRL_HTTP_URL").ok());
            (
                StatusCode::OK,
                Json(TenantInfoResponse {
                    slug: tickr_proto::TenantId::slug_from_env(),
                    id: tickr_proto::TenantId::from_env().to_string(),
                    workflow_count,
                    tier,
                    lease_deadline,
                    drain_deadline,
                    lifecycle,
                    mutation_admission,
                    guest_frontend_url,
                }),
            )
                .into_response()
        }
        Err(e) => {
            eprintln!("tenant_handler: Tenant-information read failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "tenant info unavailable"})),
            )
                .into_response()
        }
    }
}

/// Optional bounded top projection for the Workflow collection.
#[derive(Deserialize, ToSchema, IntoParams)]
struct WorkflowListQuery {
    #[param(minimum = 1, maximum = 200)]
    limit: Option<usize>,
}

/// Handler for `GET /api/workflows`. Reads the conductor's canonical
/// `workflows` table and projects each registered workflow into the
/// UI-facing `WorkflowResponse`. Empty list on first start; no 404.
#[utoipa::path(
    summary = "API operation",
    description = "Public HTTP operation.",
    get,
    path = "/api/workflows",
    params(WorkflowListQuery),
    responses(
        (
            status = 200,
            body = Vec<super::dto::WorkflowResponse>,
            headers(
                (
                    "X-Tickr-Result-Truncated" = bool,
                    description = "Whether more Workflows were observed than returned."
                )
            )
        ),
        (status = 400),
        (status = 500)
    )
)]
async fn list_workflows_handler(
    Query(query): Query<WorkflowListQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let limit = match query.limit {
        Some(limit @ 1..=MAX_BOUNDED_TOP_LIMIT) => Some(limit),
        Some(_) => {
            return public_http_error(
                StatusCode::BAD_REQUEST,
                format!("limit must be between 1 and {MAX_BOUNDED_TOP_LIMIT}"),
            );
        }
        None => None,
    };

    match state.repositories.list_definitions().await {
        Ok(workflows) => {
            // Resolve each Workflow's live/archive latest state and terminal
            // count once, then join those archive fields onto definition rows.
            let ids: Vec<uuid::Uuid> = workflows
                .iter()
                .filter_map(|row| uuid::Uuid::parse_str(&row.workflow.id).ok())
                .collect();
            let mut latest_runs = super::latest_run_resolver::resolve_latest_run_states(
                &state.repositories,
                &state.control_plane,
                &ids,
            )
            .await;
            let completed_counts = state
                .repositories
                .completed_run_counts()
                .await
                .unwrap_or_else(|e| {
                    eprintln!("list_workflows_handler: completed-run count failed: {e}");
                    Default::default()
                });

            let mut workflows: Vec<super::dto::WorkflowResponse> = workflows
                .into_iter()
                .map(|row| {
                    let w = &row.workflow;
                    let id = uuid::Uuid::parse_str(&w.id).unwrap_or_default();
                    let latest_run_state = latest_runs.remove(&id).flatten();
                    // The stored definition is the published proto contract;
                    // project its trigger into the unchanged response shape.
                    let trigger = super::dto::workflow_trigger_from_proto(w.trigger.as_ref())
                        .unwrap_or_default();
                    super::dto::WorkflowResponse {
                        id: w.id.clone(),
                        namespace: w.namespace.clone(),
                        slug: w.slug.clone(),
                        name: w.name.clone(),
                        trigger,
                        version: row.live_version,
                        build_status: super::dto::WorkflowBuildStatus::from_status(
                            &row.build_status,
                        ),
                        build_version: Some(row.build_version),
                        status: super::dto::WorkflowDefinitionStatus::from_proto(w.status),
                        latest_run_state,
                        completed_runs: completed_counts.get(&id).copied().unwrap_or(0),
                    }
                })
                .collect();

            // A bounded top projection is repeatable only when the complete
            // current projection is ordered before truncation.
            workflows.sort_by(|left, right| {
                left.namespace
                    .cmp(&right.namespace)
                    .then_with(|| left.slug.cmp(&right.slug))
                    .then_with(|| left.id.cmp(&right.id))
            });
            let truncated = match limit {
                Some(limit) => {
                    let truncated = workflows.len() > limit;
                    workflows.truncate(limit);
                    truncated
                }
                None => false,
            };

            let mut response = (StatusCode::OK, Json(workflows)).into_response();
            response.headers_mut().insert(
                RESULT_TRUNCATED_HEADER,
                axum::http::HeaderValue::from_static(if truncated { "true" } else { "false" }),
            );
            response
        }
        Err(e) => {
            eprintln!("list_workflows_handler: failed to read workflows: {}", e);
            public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to list workflows: {e}"),
            )
        }
    }
}

/// Query string for the workflow detail endpoint. `version` selects an explicit
/// version; when absent the handler resolves the Default version.
#[derive(Deserialize, ToSchema, IntoParams)]
struct WorkflowDetailQuery {
    version: Option<String>,
}

/// Handler for `GET /api/workflows/{workflow_id}?version=X`. Composes the
/// Workflow detail page's header + tab payload for one `(workflow_id, version)`.
///
/// Version resolution: an explicit `?version` if supplied; otherwise the
/// Default version (latest live, else latest by `inserted_at`) from the shared
/// resolver. A malformed UUID is a 400. An unknown workflow id is a 404 — and
/// so is a `?version` that names a version this workflow never had (the
/// per-version load returns no row). This is the parent 404 the calendar
/// endpoint relies on.
///
/// `latest_run_state` and `completed_runs` are workflow-aggregate (across every
/// version), reusing the same resolvers the list handler uses, so the picker
/// can re-scope the per-version cells without disturbing them.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/workflows/{workflow_id}", params(WorkflowDetailQuery), responses((status = 200, body = super::dto::WorkflowDetailResponse), (status = 400), (status = 404), (status = 500)))]
async fn get_workflow_detail_handler(
    Path(workflow_id): Path<String>,
    Query(q): Query<WorkflowDetailQuery>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let wf = match Uuid::parse_str(&workflow_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": "invalid workflow id" })),
            )
                .into_response();
        }
    };

    // Resolve the effective version. With no `?version`, a `None` from the
    // resolver means the id has no rows at all → unknown workflow → 404.
    let effective_version: i64 = match q.version {
        Some(v) => match v.parse::<i64>() {
            Ok(n) => n,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": "invalid version" })),
                )
                    .into_response();
            }
        },
        None => match state.repositories.default_definition_version(wf).await {
            Ok(Some((version, _status))) => version,
            Ok(None) => return workflow_not_found(),
            Err(e) => {
                eprintln!("get_workflow_detail_handler: default-version resolve failed: {e}");
                return internal_error("resolve default version");
            }
        },
    };

    // Load the per-version artifacts. A miss here is a 404 whether the id is
    // unknown or the explicit `?version` names a version that never existed.
    let detail = match state
        .repositories
        .definition_version(wf, effective_version)
        .await
    {
        Ok(Some(d)) => d,
        Ok(None) => return workflow_not_found(),
        Err(e) => {
            eprintln!("get_workflow_detail_handler: version load failed: {e}");
            return internal_error("load workflow version");
        }
    };

    let available_versions = match state.repositories.list_definition_versions(wf).await {
        Ok(rows) => rows
            .into_iter()
            .map(|r| super::dto::AvailableVersion {
                version: r.version,
                status: r.status,
                inserted_at: r.inserted_at.to_rfc3339(),
            })
            .collect(),
        Err(e) => {
            eprintln!("get_workflow_detail_handler: version list failed: {e}");
            return internal_error("list workflow versions");
        }
    };

    // Workflow-aggregate scalars — the same resolvers the list handler uses,
    // scoped to this one id. Both degrade soft: a failed live read folds to the
    // archive-only latest state, and a failed count folds to 0.
    // One resolver call yields the latest fired-instance candidate; the badge
    // reads its state, the calendar's landing year reads its `scheduled_at` —
    // derived from the same pick so they cannot name different instances.
    let latest_run = super::latest_run_resolver::resolve_latest_runs(
        &state.repositories,
        &state.control_plane,
        &[wf],
    )
    .await
    .remove(&wf)
    .flatten();
    let latest_run_at = latest_run
        .as_ref()
        .and_then(|c| c.scheduled_at)
        .map(|dt| dt.to_rfc3339());
    let latest_run_state = latest_run.map(|c| c.state);
    let completed_runs = state
        .repositories
        .completed_run_counts()
        .await
        .unwrap_or_else(|e| {
            eprintln!("get_workflow_detail_handler: completed-run count failed: {e}");
            Default::default()
        })
        .get(&wf)
        .copied()
        .unwrap_or(0);

    // `namespace`/`slug` ride inside the parsed `Workflow` JSONB (`definition`),
    // the inert display metadata the conductor stored at registration. Read them
    // off before the blob is moved into the response.
    let namespace = detail
        .definition
        .get("namespace")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let slug = detail
        .definition
        .get("slug")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();

    let response = super::dto::WorkflowDetailResponse {
        workflow_id: wf.to_string(),
        namespace,
        slug,
        version: effective_version,
        nickel_source: detail.nickel_source,
        workflow_definition: detail.definition,
        available_versions,
        latest_run_state,
        latest_run_at,
        completed_runs,
    };
    (StatusCode::OK, Json(response)).into_response()
}

/// 404 body for an unknown workflow (or unknown `(id, version)`) on the detail
/// surface — distinct, clean shape so the UI renders a "workflow not found"
/// state rather than a confusing partial page.
fn workflow_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "error": "workflow not found" })),
    )
        .into_response()
}

/// Render an error without leaking diagnostics across the HTTP trust boundary.
/// Client-error detail is preserved; every 5xx receives one stable message.
fn public_http_error(status: StatusCode, detail: impl Into<String>) -> Response {
    (
        status,
        Json(serde_json::json!({
            "error": public_error_message(status, detail.into()),
        })),
    )
        .into_response()
}

fn internal_error(step: &str) -> Response {
    public_http_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("failed to {step}"),
    )
}

/// Query string for the Run calendar endpoint.
#[derive(Deserialize, ToSchema, IntoParams)]
struct CalendarQuery {
    year: i32,
    tz: Option<String>,
}

/// Optional filters on the Workflow-instance collection. `date` (with `tz`)
/// scopes to instances scheduled on a single local day; `limit` bounds the
/// ordered projection after the archive/live merge and local-date filtering.
#[derive(Deserialize, ToSchema, IntoParams)]
struct InstancesQuery {
    date: Option<String>,
    tz: Option<String>,
    #[param(minimum = 1, maximum = 200)]
    limit: Option<usize>,
}

/// Per-day accumulator while merging the two sources.
#[derive(Default)]
struct DayAcc {
    completed: i64,
    failed: i64,
    cancelled: i64,
    in_progress: i64,
    scheduled: i64,
}

/// Handler for `GET /api/workflows/{id}/calendar?year=YYYY&tz=<IANA>`.
///
/// Both live and terminal candidates are assigned to viewer-relative dates by
/// the same Rust bucketer. The archive repository only narrows terminal rows
/// through a conservative UTC envelope; it never interprets the timezone.
///
/// 400 on a malformed id, year, or unknown IANA name (before any query); 404
/// on an unknown workflow id; archive failure is a 500; live failure degrades
/// to terminal-only counts with the header `false`.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/workflows/{id}/calendar", params(CalendarQuery), responses((status = 200, body = super::dto::CalendarResponse), (status = 400), (status = 404), (status = 500)))]
async fn workflow_calendar_handler(
    Path(workflow_id): Path<String>,
    Query(q): Query<CalendarQuery>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let wf = match Uuid::parse_str(&workflow_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": "invalid workflow id" })),
            )
                .into_response();
        }
    };

    let tz_str = q.tz.clone().unwrap_or_else(|| "UTC".to_string());
    let tz: chrono_tz::Tz = match tz_str.parse() {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": format!("unknown IANA timezone: {tz_str}") })),
            )
                .into_response();
        }
    };
    let envelope = match super::calendar::year_envelope(q.year) {
        Some(envelope) => envelope,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": format!("invalid calendar year: {}", q.year) })),
            )
                .into_response();
        }
    };

    match state.repositories.definition_exists(wf).await {
        Ok(true) => {}
        Ok(false) => return workflow_not_found(),
        Err(e) => {
            eprintln!("workflow_calendar_handler: existence check failed: {e}");
            return internal_error("check workflow");
        }
    }

    let (archive_res, live_res) = tokio::join!(
        state
            .repositories
            .archived_calendar_candidates(wf, envelope.start, envelope.end),
        state.control_plane.list_workflow_instances(wf),
    );

    let archive_rows = match archive_res {
        Ok(rows) => rows,
        Err(e) => {
            eprintln!("workflow_calendar_handler: archive query failed: {e}");
            return internal_error("roll up the calendar");
        }
    };

    let (live_rows, live_data_available) = match live_res {
        Ok(rows) => (rows, true),
        Err(super::control_plane_client::ControlPlaneClientError::NotFound) => (Vec::new(), true),
        Err(e) => {
            eprintln!(
                "workflow_calendar_handler: Control-plane HTTP call failed: {:?}",
                e
            );
            (Vec::new(), false)
        }
    };

    let mut by_day: std::collections::BTreeMap<String, DayAcc> = std::collections::BTreeMap::new();
    for candidate in archive_rows {
        let day = super::calendar::scheduled_local_date(candidate.scheduled_at, tz);
        if day.year() != q.year {
            continue;
        }
        let acc = by_day
            .entry(day.format("%Y-%m-%d").to_string())
            .or_default();
        match candidate.instance.state.as_str() {
            "Completed" => acc.completed += 1,
            "Failed" => acc.failed += 1,
            "Cancelled" => acc.cancelled += 1,
            other => {
                eprintln!(
                    "workflow_calendar_handler: archive repository returned unsupported terminal state {other:?}"
                );
                return internal_error("roll up the calendar");
            }
        }
    }
    for instance in &live_rows {
        let Some(scheduled_at) = instance
            .scheduled_at
            .as_deref()
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .map(|instant| instant.with_timezone(&chrono::Utc))
        else {
            continue;
        };
        let day = super::calendar::scheduled_local_date(scheduled_at, tz);
        if day.year() != q.year {
            continue;
        }
        let acc = by_day
            .entry(day.format("%Y-%m-%d").to_string())
            .or_default();
        match instance.state.as_str() {
            "InProgress" => acc.in_progress += 1,
            // Transient pre-creation states fold into `scheduled`; they exist
            // briefly during the scheduler's flow and are operator-invisible.
            "Scheduled" | "Triggered" | "PendingSchedule" => acc.scheduled += 1,
            // A terminal live row is already counted by the archive half.
            _ => {}
        }
    }

    let days: Vec<super::dto::DayCounts> = by_day
        .into_iter()
        .map(|(date, a)| super::dto::DayCounts {
            date,
            completed: a.completed,
            failed: a.failed,
            cancelled: a.cancelled,
            in_progress: a.in_progress,
            scheduled: a.scheduled,
            total: a.completed + a.failed + a.cancelled + a.in_progress + a.scheduled,
        })
        .collect();

    let body = super::dto::CalendarResponse {
        year: q.year,
        tz: tz_str,
        days,
        live_data_available,
    };
    let mut response = (StatusCode::OK, Json(body)).into_response();
    response.headers_mut().insert(
        LIVE_DATA_AVAILABLE_HEADER,
        axum::http::HeaderValue::from_static(if live_data_available { "true" } else { "false" }),
    );
    response
}

/// Status of a signal after the conductor accepted it.
///
/// For trigger signals: `pending` means the SQL audit row exists but the
/// server hasn't yet replied with an instance-creation event;
/// `materialized` means the linkage is recorded; `terminal` means the
/// originating run reached a terminal state and the row is awaiting its
/// grace-window sweep. `captures_summary` lists the captured names.
///
/// For cancel signals: status is always `materialized`, `applied_count`
/// reports the impact surfaced by the server's relay-back (1 for Instance
/// targets, the matched-instance count for ByTag), and `captures_summary`
/// is empty.
#[derive(Serialize, ToSchema)]
struct SignalStatusResponse {
    signal_id: Uuid,
    signal_code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    workflow_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workflow_instance_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workflow_instance_code: Option<String>,
    status: &'static str,
    /// Captured names only — values are never surfaced through this read
    /// endpoint. Values may carry sensitive data (PII, credentials passed
    /// through `inputs`); operators wanting them consult tickr-ctx directly
    /// with appropriate access controls.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    captures_summary: Vec<String>,
    /// Materialized impact count for cancel signals. Absent for trigger
    /// signals, where the lineage flows through `captures_summary` and
    /// `workflow_instance_id` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    applied_count: Option<i32>,
    /// Logical event name for wakeup signals. Absent for trigger /
    /// cancel signals.
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    /// Number of `waits-on-signal` workflows the wakeup fanned out to.
    /// Absent for trigger / cancel signals.
    #[serde(skip_serializing_if = "Option::is_none")]
    matched_workflows: Option<i32>,
}

/// `GET /api/signals/{signal_id}`. Replaces the dropped `workflow_instance_id`
/// from the trigger response — consumers that previously read the instance
/// id synchronously now query this endpoint once the linkage materializes.
/// Returns 404 for unknown signal_ids and for rows the grace-window sweep
/// has already deleted.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/signals/{signal_id}", responses((status = 200, body = SignalStatusResponse), (status = 400), (status = 404), (status = 500)))]
async fn get_signal_status_handler(
    Path(signal_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let sid = match Uuid::parse_str(&signal_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid signal id"})),
            )
                .into_response();
        }
    };

    use tickr_migrations::signal_repository::SignalAuditRecord;

    match state.repositories.signal_audit(sid).await {
        Ok(Some(SignalAuditRecord::Wakeup(row))) => (
            StatusCode::OK,
            Json(SignalStatusResponse {
                signal_id: row.signal_id,
                signal_code: typed_code("SG", row.signal_id),
                workflow_id: None,
                workflow_instance_id: None,
                workflow_instance_code: None,
                status: "materialized",
                captures_summary: Vec::new(),
                applied_count: None,
                name: Some(row.name),
                matched_workflows: Some(row.matched_workflows),
            }),
        )
            .into_response(),
        Ok(Some(SignalAuditRecord::Captures(row))) => {
            let status = if row.terminal_at.is_some() {
                "terminal"
            } else if row.materialized_run_id.is_some() {
                "materialized"
            } else {
                "pending"
            };
            let captures_summary = row.capture_names().into_iter().map(str::to_owned).collect();
            (
                StatusCode::OK,
                Json(SignalStatusResponse {
                    signal_id: row.signal_id,
                    signal_code: typed_code("SG", row.signal_id),
                    workflow_id: Some(row.workflow_id),
                    workflow_instance_id: row.materialized_run_id,
                    workflow_instance_code: row.materialized_run_id.map(|id| typed_code("WI", id)),
                    status,
                    captures_summary,
                    applied_count: None,
                    name: None,
                    matched_workflows: None,
                }),
            )
                .into_response()
        }
        Ok(Some(SignalAuditRecord::Cancel(row))) => (
            StatusCode::OK,
            Json(SignalStatusResponse {
                signal_id: row.signal_id,
                signal_code: typed_code("SG", row.signal_id),
                workflow_id: None,
                workflow_instance_id: None,
                workflow_instance_code: None,
                status: "materialized",
                captures_summary: Vec::new(),
                applied_count: Some(row.applied_count),
                name: None,
                matched_workflows: None,
            }),
        )
            .into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "signal not found or purged"})),
        )
            .into_response(),
        Err(e) => {
            eprintln!("get_signal_status_handler: Signal audit read failed: {e}");
            public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("signal lookup: {e}"),
            )
        }
    }
}

/// Query parameters for the dashboard route: optional `start_time` and
/// `end_time` (unix seconds). The legacy `live` boolean is intentionally
/// dropped — the route always returns merged counts.
#[derive(Deserialize, ToSchema, IntoParams)]
struct DashboardQuery {
    start_time: Option<i64>,
    end_time: Option<i64>,
}

/// Handler for `GET /api/dashboard/clock?start=&end=`. Runs the archive read
/// (PG, windowed by `scheduled_at`) and the live read (coordinator single-node
/// query) in parallel, merges them by id with archive-wins, and returns the
/// day's instances plus `live_data_available`. The flag is `false` only when
/// the *live* half failed; an archive failure degrades to an empty archive
/// half without flipping the flag (the live picture is still whole).
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/dashboard/clock", params(DashboardQuery), responses((status = 200, body = super::dto::ClockResponse), (status = 400)))]
async fn dashboard_clock_handler(
    axum::extract::Query(query): axum::extract::Query<DashboardQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    // The browser sends the operator's local calendar-day boundaries as unix
    // seconds; treat negative or out-of-range values as a bad request rather
    // than silently coercing.
    let to_datetime = |s: Option<i64>| -> Result<Option<chrono::DateTime<chrono::Utc>>, String> {
        match s {
            None => Ok(None),
            Some(secs) => chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0)
                .map(Some)
                .ok_or_else(|| format!("timestamp {} out of range", secs)),
        }
    };
    let (start, end) = match (to_datetime(query.start_time), to_datetime(query.end_time)) {
        (Ok(s), Ok(e)) => (s, e),
        (Err(e), _) | (_, Err(e)) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": e})),
            )
                .into_response();
        }
    };

    let (archive_res, live_res) = tokio::join!(
        state.repositories.archived_dashboard_instances(start, end),
        state
            .control_plane
            .dashboard_clock(query.start_time, query.end_time),
    );

    let archive_rows: Vec<super::dto::ClockInstance> = match archive_res {
        Ok(rows) => rows
            .into_iter()
            .map(|r| super::dto::ClockInstance {
                id: r.id.to_string(),
                workflow_instance_code: typed_code("WI", r.id),
                workflow_id: r.workflow_id.to_string(),
                name: r.name,
                workflow_name: r.workflow_name,
                scheduled_at: r.scheduled_at.map(|dt| dt.to_rfc3339()),
                state: r.state,
            })
            .collect(),
        Err(e) => {
            eprintln!("dashboard_clock_handler: archive query failed: {}", e);
            Vec::new()
        }
    };

    let (live_rows, live_data_available) = match live_res {
        Ok(rows) => (
            rows.into_iter().map(clock_instance_with_code).collect(),
            true,
        ),
        Err(e) => {
            eprintln!(
                "dashboard_clock_handler: Control-plane HTTP call failed: {:?}",
                e
            );
            (Vec::new(), false)
        }
    };

    let instances = super::live_archive_merge::merge_clock_instances(live_rows, archive_rows);
    (
        StatusCode::OK,
        Json(super::dto::ClockResponse {
            instances,
            live_data_available,
        }),
    )
        .into_response()
}

/// Query parameters for the upcoming route: optional `limit` (default 3).
#[derive(Debug, Deserialize, ToSchema, IntoParams)]
struct UpcomingQuery {
    limit: Option<u32>,
}

/// Handler for `GET /api/dashboard/upcoming`. Reads the live `Scheduled`
/// instances from the Control plane (single-node query), sorts them by `next_run_at`
/// ASC, and trims to `limit` (default 3). Fire-now and waits-on-signal
/// workflows never produce a `Scheduled` instance, so they are inherently
/// absent. Up next has no archive half — on a Control-plane HTTP failure the strip is
/// empty and the UI renders its "Nothing scheduled." state.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/dashboard/upcoming", params(UpcomingQuery), responses((status = 200, body = Vec<super::dto::UpcomingInstanceResponse>)))]
async fn dashboard_upcoming_handler(
    axum::extract::Query(query): axum::extract::Query<UpcomingQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let limit = query.limit.unwrap_or(20) as usize;
    let rows = match state.control_plane.dashboard_upcoming().await {
        Ok(rows) => rows.into_iter().map(upcoming_instance_with_code).collect(),
        Err(e) => {
            eprintln!(
                "dashboard_upcoming_handler: Control-plane HTTP call failed: {:?}",
                e
            );
            Vec::new()
        }
    };
    (StatusCode::OK, Json(order_upcoming(rows, limit))).into_response()
}

/// Sort upcoming rows by their absolute next-run time ascending and trim to
/// `limit`. Rows missing a time sort last. Compared as parsed datetimes rather
/// than RFC3339 strings so variable fractional-second widths can't reorder runs.
fn order_upcoming(
    mut rows: Vec<super::dto::UpcomingInstanceResponse>,
    limit: usize,
) -> Vec<super::dto::UpcomingInstanceResponse> {
    let parse_ts = |s: &Option<String>| {
        s.as_deref()
            .and_then(|x| chrono::DateTime::parse_from_rfc3339(x).ok())
    };
    rows.sort_by(
        |a, b| match (parse_ts(&a.next_run_at), parse_ts(&b.next_run_at)) {
            (Some(x), Some(y)) => x.cmp(&y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        },
    );
    rows.truncate(limit);
    rows
}

/// Handler for `GET /api/workflows/{id}/instances`. Merges terminal archive
/// rows with live coordinator rows. A local-date click-through narrows terminal
/// candidates by UTC envelope and applies the same Rust bucketer to both halves.
#[utoipa::path(
    summary = "API operation",
    description = "Public HTTP operation.",
    get,
    path = "/api/workflows/{id}/instances",
    params(InstancesQuery),
    responses(
        (
            status = 200,
            body = Vec<super::dto::WorkflowInstanceResponse>,
            headers(
                (
                    "X-Live-Data-Available" = bool,
                    description = "Whether the live half of the archive/live merge was available."
                ),
                (
                    "X-Tickr-Result-Truncated" = bool,
                    description = "Whether more Workflow instances were observed than returned."
                )
            )
        ),
        (status = 400),
        (status = 500)
    )
)]
async fn list_workflow_instances_handler(
    Path(workflow_id): Path<String>,
    Query(q): Query<InstancesQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let wf = match uuid::Uuid::parse_str(&workflow_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid workflow id"})),
            )
                .into_response();
        }
    };

    let limit = match q.limit {
        Some(limit @ 1..=MAX_BOUNDED_TOP_LIMIT) => Some(limit),
        Some(_) => {
            return public_http_error(
                StatusCode::BAD_REQUEST,
                format!("limit must be between 1 and {MAX_BOUNDED_TOP_LIMIT}"),
            );
        }
        None => None,
    };

    // Validate the timezone and local date before either live or archive reads.
    let tz_str = q.tz.clone().unwrap_or_else(|| "UTC".to_string());
    let timezone = match tz_str.parse::<chrono_tz::Tz>() {
        Ok(timezone) => timezone,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": format!("unknown IANA timezone: {tz_str}")})),
            )
                .into_response();
        }
    };
    let date_filter = match q.date.as_deref() {
        Some(value) => {
            let date = match chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                Ok(date) => date,
                Err(_) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({"error": format!("invalid local date: {value}")})),
                    )
                        .into_response();
                }
            };
            let Some(envelope) = super::calendar::date_envelope(date) else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({"error": format!("invalid local date: {value}")})),
                )
                    .into_response();
            };
            Some((date, envelope))
        }
        None => None,
    };

    let archive_read = async {
        if let Some((_, envelope)) = date_filter {
            state
                .repositories
                .archived_calendar_candidates(wf, envelope.start, envelope.end)
                .await
                .map(|rows| {
                    rows.into_iter()
                        .map(|candidate| candidate.instance)
                        .collect()
                })
        } else {
            state
                .repositories
                .archived_workflow_instances(
                    wf,
                    tickr_migrations::archive_repository::ArchivePage::unbounded(),
                )
                .await
        }
    };
    let (archive_res, control_plane_res) = tokio::join!(
        archive_read,
        state.control_plane.list_workflow_instances(wf),
    );

    let mut archive_rows: Vec<super::dto::WorkflowInstanceResponse> = match archive_res {
        Ok(rows) => rows.into_iter().map(project_archived_instance).collect(),
        Err(e) => {
            eprintln!(
                "list_workflow_instances_handler: archive query failed for workflow {}: {}",
                wf, e
            );
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("archive query: {e}"),
            );
        }
    };

    let (live_rows, live_data_available) = match control_plane_res {
        Ok(rows) => (
            rows.into_iter()
                .map(workflow_instance_row_with_code)
                .collect(),
            true,
        ),
        Err(super::control_plane_client::ControlPlaneClientError::NotFound) => (Vec::new(), true),
        Err(e) => {
            eprintln!(
                "list_workflow_instances_handler: Control-plane HTTP call failed for workflow {}: {:?}",
                wf, e
            );
            (Vec::new(), false)
        }
    };

    let mut live_rows = live_rows;
    if let Some((date, _)) = date_filter {
        archive_rows.retain(|instance| instance_occurs_on_date(instance, date, timezone));
        live_rows.retain(|instance| instance_occurs_on_date(instance, date, timezone));
    }

    let mut merged = super::live_archive_merge::merge_instances(live_rows, archive_rows);
    merged.sort_by(|a, b| {
        b.scheduled_at
            .cmp(&a.scheduled_at)
            .then_with(|| b.id.cmp(&a.id))
    });
    let truncated = match limit {
        Some(limit) => {
            let truncated = merged.len() > limit;
            merged.truncate(limit);
            truncated
        }
        None => false,
    };
    instance_list_response(merged, live_data_available, truncated)
}

fn instance_occurs_on_date(
    instance: &super::dto::WorkflowInstanceResponse,
    date: chrono::NaiveDate,
    timezone: chrono_tz::Tz,
) -> bool {
    instance
        .scheduled_at
        .as_deref()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|instant| {
            super::calendar::scheduled_local_date(instant.with_timezone(&chrono::Utc), timezone)
                == date
        })
        .unwrap_or(false)
}

fn instance_list_response(
    instances: Vec<super::dto::WorkflowInstanceResponse>,
    live_data_available: bool,
    truncated: bool,
) -> Response {
    let mut response = (StatusCode::OK, Json(instances)).into_response();
    response.headers_mut().insert(
        LIVE_DATA_AVAILABLE_HEADER,
        axum::http::HeaderValue::from_static(if live_data_available { "true" } else { "false" }),
    );
    response.headers_mut().insert(
        RESULT_TRUNCATED_HEADER,
        axum::http::HeaderValue::from_static(if truncated { "true" } else { "false" }),
    );
    response
}

/// Projects an archive read row for a task instance into the UI's response
/// shape. The row is already the data-plane-visible projection (its `task_type`
/// and `state` are the rendered variant tokens), so this is a field copy.
fn project_archived_task(
    ti: tickr_proto::instance::ArchivedTaskInstance,
) -> super::dto::TaskInstanceResponse {
    task_instance_row_with_codes(super::dto::TaskInstanceResponse {
        id: ti.id,
        task_instance_code: ti.task_instance_code,
        task_id: ti.task_id,
        workflow_instance_id: ti.workflow_instance_id,
        workflow_instance_code: ti.workflow_instance_code,
        workflow_id: ti.workflow_id,
        name: ti.name,
        task_type: ti.task_type,
        state: ti.state,
        executor_id: ti.executor_id,
        attempt: ti.attempt,
    })
}

/// Optional bounded top projection for the Task-instance collection.
#[derive(Deserialize, ToSchema, IntoParams)]
struct TaskInstancesQuery {
    #[param(minimum = 1, maximum = 200)]
    limit: Option<usize>,
}

/// Handler for `GET /api/workflows/instances/{id}/tasks`. Merges the selected
/// terminal archive with the live coordinator response, preserving live-data
/// availability independently from observed truncation.
#[utoipa::path(
    summary = "API operation",
    description = "Public HTTP operation.",
    get,
    path = "/api/workflows/instances/{id}/tasks",
    params(TaskInstancesQuery),
    responses(
        (
            status = 200,
            body = Vec<super::dto::TaskInstanceResponse>,
            headers(
                (
                    "X-Live-Data-Available" = bool,
                    description = "Whether the live half of the archive/live merge was available."
                ),
                (
                    "X-Tickr-Result-Truncated" = bool,
                    description = "Whether more Task instances were observed than returned."
                )
            )
        ),
        (status = 400),
        (status = 500)
    )
)]
async fn list_task_instances_handler(
    Path(workflow_instance_id): Path<String>,
    Query(query): Query<TaskInstancesQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let wi = match uuid::Uuid::parse_str(&workflow_instance_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid workflow instance id"})),
            )
                .into_response();
        }
    };

    let limit = match query.limit {
        Some(limit @ 1..=MAX_BOUNDED_TOP_LIMIT) => Some(limit),
        Some(_) => {
            return public_http_error(
                StatusCode::BAD_REQUEST,
                format!("limit must be between 1 and {MAX_BOUNDED_TOP_LIMIT}"),
            );
        }
        None => None,
    };

    let (archive_res, control_plane_res) = tokio::join!(
        state.repositories.archived_task_instances(wi),
        state.control_plane.list_task_instances(wi),
    );

    let archive_rows: Vec<super::dto::TaskInstanceResponse> = match archive_res {
        Ok(rows) => rows.into_iter().map(project_archived_task).collect(),
        Err(e) => {
            eprintln!(
                "list_task_instances_handler: archive query failed for instance {} ({}): {}",
                wi,
                typed_code("WI", wi),
                e
            );
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("archive query: {e}"),
            );
        }
    };

    let (live_rows, live_data_available) = match control_plane_res {
        Ok(rows) => (
            rows.into_iter().map(task_instance_row_with_codes).collect(),
            true,
        ),
        Err(super::control_plane_client::ControlPlaneClientError::NotFound) => (Vec::new(), true),
        Err(e) => {
            eprintln!(
                "list_task_instances_handler: Control-plane HTTP call failed for instance {} ({}): {:?}",
                wi,
                typed_code("WI", wi),
                e
            );
            (Vec::new(), false)
        }
    };

    let mut merged = super::live_archive_merge::merge_tasks(live_rows, archive_rows);
    // A bounded top projection is repeatable only when the complete
    // archive/live merge is ordered before truncation.
    merged.sort_by(|left, right| {
        left.task_id
            .cmp(&right.task_id)
            .then_with(|| left.attempt.cmp(&right.attempt))
            .then_with(|| left.id.cmp(&right.id))
    });
    let truncated = match limit {
        Some(limit) => {
            let truncated = merged.len() > limit;
            merged.truncate(limit);
            truncated
        }
        None => false,
    };

    let mut response = (StatusCode::OK, Json(merged)).into_response();
    response.headers_mut().insert(
        LIVE_DATA_AVAILABLE_HEADER,
        axum::http::HeaderValue::from_static(if live_data_available { "true" } else { "false" }),
    );
    response.headers_mut().insert(
        RESULT_TRUNCATED_HEADER,
        axum::http::HeaderValue::from_static(if truncated { "true" } else { "false" }),
    );
    response
}

/// Projects an archive read row for a workflow instance into the UI's response
/// shape. For terminal rows all known tasks have finished by definition, so
/// `task_count == completed_tasks` here; future slices may join with
/// `task_instances` for per-task state if the UI ever needs the distinction.
fn project_archived_instance(
    row: tickr_proto::instance::ArchivedInstanceRow,
) -> super::dto::WorkflowInstanceResponse {
    let task_count = row.task_count as usize;
    workflow_instance_row_with_code(super::dto::WorkflowInstanceResponse {
        id: row.id,
        workflow_instance_code: row.workflow_instance_code,
        workflow_id: row.workflow_id,
        workflow_version: row.workflow_version,
        name: row.name,
        state: row.state,
        scheduled_at: row.scheduled_at,
        task_count,
        completed_tasks: task_count,
    })
}

/// Handler for `GET /api/workflows/instances/{id}` — the **instance
/// snapshot**. Archive-first dispatch through the selected read-only
/// repository; on miss, fall through to the coordinator, which serves the
/// identical shape with `storage: live`. On archive miss + coordinator timeout
/// / unreachable / 503, return 503 so the UI can distinguish "instance gone"
/// from "live store unreachable".
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/workflows/instances/{id}", responses((status = 200, body = super::openapi::InstanceSnapshotDoc), (status = 400), (status = 404), (status = 500), (status = 503)))]
async fn get_workflow_instance_handler(
    Path(instance_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let id = match uuid::Uuid::parse_str(&instance_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "invalid workflow instance id",
                })),
            )
                .into_response();
        }
    };

    // 1. Archive first. Terminal instances live here; the archive read seam
    //    rehydrates the archive-grade projection (the instance blob plus its
    //    task-instance blobs) already reduced to the data-plane-visible shape.
    //    Stamping it `storage: archived` yields the same instance-snapshot
    //    response the live path serves — identical by construction.
    match state.repositories.archived_workflow_detail(id).await {
        Ok(Some(detail)) => {
            let snapshot =
                tickr_proto::codec::archive::snapshot_from_archived(detail.instance, "archived");
            return (StatusCode::OK, Json(instance_snapshot_with_codes(snapshot))).into_response();
        }
        Ok(None) => { /* fall through to live */ }
        Err(e) => {
            eprintln!(
                "get_workflow_instance_handler: archive lookup failed for {} ({}): {}",
                id,
                typed_code("WI", id),
                e
            );
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("archive lookup failed: {e}"),
            );
        }
    }

    // 2. Live fallback. Coordinator's cluster_query is the live source of truth.
    match state.control_plane.get_workflow_instance(id).await {
        Ok(live) => (StatusCode::OK, Json(instance_snapshot_with_codes(live))).into_response(),
        Err(super::control_plane_client::ControlPlaneClientError::NotFound) => {
            // Neither PG nor coordinator has the instance. Genuinely gone.
            (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({
                    "error": "workflow instance not found",
                })),
            )
                .into_response()
        }
        Err(e @ super::control_plane_client::ControlPlaneClientError::Timeout)
        | Err(e @ super::control_plane_client::ControlPlaneClientError::Unreachable)
        | Err(e @ super::control_plane_client::ControlPlaneClientError::Server { status: 503 }) => {
            // Live store unreachable — either the Control-plane HTTP channel is down
            // (timeout/connect) or it reported its cluster query failed (its own
            // 503). Surface as 503 so the UI shows "live
            // store unavailable" rather than "not found".
            eprintln!(
                "get_workflow_instance_handler: Control-plane HTTP call failed for {} ({}): {:?}",
                id,
                typed_code("WI", id),
                e
            );
            public_http_error(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("live store unreachable: {e}"),
            )
        }
        Err(e) => {
            eprintln!(
                "get_workflow_instance_handler: Control-plane HTTP channel returned error for {} ({}): {:?}",
                id,
                typed_code("WI", id),
                e
            );
            public_http_error(
                StatusCode::BAD_GATEWAY,
                format!("Control-plane HTTP error: {e}"),
            )
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct LoopHistoryQuery {
    /// Opaque cursor returned by the preceding page.
    cursor: Option<Uuid>,
    /// Defaults to 50 and is capped at 200.
    limit: Option<u32>,
}

/// `GET /api/workflows/instances/{id}/loops/history`
#[utoipa::path(
    summary = "List Loop history",
    get,
    path = "/api/workflows/instances/{id}/loops/history",
    params(("id" = Uuid, Path), LoopHistoryQuery),
    responses(
        (status = 200, body = super::openapi::LoopHistoryPageDoc),
        (status = 400),
        (status = 404),
        (status = 500),
        (status = 503)
    )
)]
async fn get_loop_history_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(query): Query<LoopHistoryQuery>,
) -> Response {
    let Ok(id) = Uuid::parse_str(&id) else {
        return public_http_error(StatusCode::BAD_REQUEST, "invalid Workflow-instance id");
    };
    let limit = query
        .limit
        .unwrap_or(tickr_proto::codec::loop_history::DEFAULT_PAGE_LIMIT);
    if !(1..=tickr_proto::codec::loop_history::MAX_PAGE_LIMIT).contains(&limit) {
        return public_http_error(
            StatusCode::BAD_REQUEST,
            format!(
                "Loop history limit must be between 1 and {}",
                tickr_proto::codec::loop_history::MAX_PAGE_LIMIT
            ),
        );
    }

    match state
        .repositories
        .archived_loop_history_page(id, query.cursor, limit)
        .await
    {
        Ok(Some(page)) => return (StatusCode::OK, Json(page)).into_response(),
        Ok(None) => {}
        Err(error) => {
            if error.kind() == tickr_migrations::backend::RepositoryErrorKind::ConstraintConflict {
                return public_http_error(StatusCode::BAD_REQUEST, "invalid Loop-history cursor");
            }
            eprintln!(
                "get_loop_history_handler: archive lookup failed for {} ({}): {}",
                id,
                typed_code("WI", id),
                error
            );
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("archive Loop-history lookup failed: {error}"),
            );
        }
    }

    match state.control_plane.get_workflow_instance(id).await {
        Ok(snapshot) => {
            let history = snapshot.loop_history.unwrap_or_default();
            match tickr_proto::codec::loop_history::page(&history, id, query.cursor, limit, "live")
            {
                Ok(page) => (StatusCode::OK, Json(page)).into_response(),
                Err(error) => public_http_error(StatusCode::BAD_REQUEST, error.to_string()),
            }
        }
        Err(super::control_plane_client::ControlPlaneClientError::NotFound) => {
            public_http_error(StatusCode::NOT_FOUND, "workflow instance not found")
        }
        Err(super::control_plane_client::ControlPlaneClientError::Timeout)
        | Err(super::control_plane_client::ControlPlaneClientError::Unreachable)
        | Err(super::control_plane_client::ControlPlaneClientError::Server { status: 503 }) => {
            public_http_error(StatusCode::SERVICE_UNAVAILABLE, "live store unavailable")
        }
        Err(error) => public_http_error(
            StatusCode::BAD_GATEWAY,
            format!("Control-plane HTTP channel failed: {error:?}"),
        ),
    }
}

/// Satisfied signal-gate signal ids on an archived instance — the gate
/// scopes the Context tab groups by. Nil ids (predicate/timer satisfaction,
/// which has no wakeup lineage) are excluded because they key no ctx scope.
fn satisfied_gate_signal_ids(archived: &tickr_proto::instance::ArchivedInstance) -> Vec<String> {
    let mut ids: Vec<String> = archived
        .graph
        .iter()
        .flat_map(|g| g.edges.iter())
        .flat_map(|e| e.gates.iter())
        .filter(|gate| gate.state == "Satisfied")
        .filter_map(|gate| gate.signal_id.clone())
        .filter(|sid| {
            uuid::Uuid::parse_str(sid)
                .map(|u| !u.is_nil())
                .unwrap_or(false)
        })
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Handler for `GET /api/workflows/instances/{id}/context`.
///
/// Archive-first preserves terminal handoff atomicity. Live lookup receives a
/// formation-selected ScopeReader, never a ScopeStore or repository writer.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/workflows/instances/{id}/context", responses((status = 200, body = super::ctx_reader::InstanceContextResponse), (status = 400), (status = 404), (status = 500), (status = 503)))]
async fn get_instance_context_handler(
    Path(instance_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let id = match uuid::Uuid::parse_str(&instance_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid workflow instance id"})),
            )
                .into_response();
        }
    };

    match state.repositories.archived_workflow_detail(id).await {
        Ok(Some(detail)) => {
            let archived = detail.instance;
            let trigger_signal_id = archived
                .triggered_by
                .as_ref()
                .and_then(|provenance| provenance.signal_id.as_deref());
            let gate_signal_ids = satisfied_gate_signal_ids(&archived);
            let enrichment = detail
                .run_info
                .as_ref()
                .map(|run_info| &run_info.ctx_envelope);
            return match super::ctx_reader::read_archived_context(
                enrichment,
                &id.to_string(),
                trigger_signal_id,
                &gate_signal_ids,
            ) {
                Ok(groups) => (
                    StatusCode::OK,
                    Json(super::ctx_reader::InstanceContextResponse {
                        storage: "archived".to_owned(),
                        run: groups.run,
                        trigger: groups.trigger,
                        gates: groups.gates,
                    }),
                )
                    .into_response(),
                Err(error) => context_error_response(id, error),
            };
        }
        Ok(None) => { /* fall through to live */ }
        Err(error) => {
            eprintln!(
                "get_instance_context_handler: archive lookup failed for {} ({}): {}",
                id,
                typed_code("WI", id),
                error
            );
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("archive lookup: {error}"),
            );
        }
    }

    let snapshot = match state.control_plane.get_workflow_instance(id).await {
        Ok(snapshot) => snapshot,
        Err(super::control_plane_client::ControlPlaneClientError::NotFound) => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "workflow instance not found"})),
            )
                .into_response();
        }
        Err(error) => {
            eprintln!(
                "get_instance_context_handler: live store failed for {id} ({}): {error}",
                typed_code("WI", id)
            );
            return public_http_error(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("live store unreachable: {error}"),
            );
        }
    };
    let trigger_signal_id = match snapshot
        .triggered_by
        .as_ref()
        .and_then(|provenance| provenance.signal_id.as_deref())
        .map(uuid::Uuid::parse_str)
        .transpose()
    {
        Ok(identity) => identity,
        Err(error) => {
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("live trigger signal identity is invalid: {error}"),
            );
        }
    };
    let nil = uuid::Uuid::nil().to_string();
    let gate_signal_ids = snapshot
        .graph
        .iter()
        .flat_map(|graph| graph.edges.iter())
        .flat_map(|edge| edge.gates.iter())
        .filter(|gate| gate.state == "Satisfied")
        .filter_map(|gate| gate.signal_id.as_deref())
        .filter(|identity| *identity != nil)
        .map(uuid::Uuid::parse_str)
        .collect::<Result<std::collections::BTreeSet<_>, _>>();
    let gate_signal_ids = match gate_signal_ids {
        Ok(identities) => identities.into_iter().collect::<Vec<_>>(),
        Err(error) => {
            return public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("live gate signal identity is invalid: {error}"),
            );
        }
    };

    match super::ctx_reader::read_live_context(
        state.scope_reader.as_ref(),
        id,
        trigger_signal_id,
        &gate_signal_ids,
    )
    .await
    {
        Ok(groups) => (
            StatusCode::OK,
            Json(super::ctx_reader::InstanceContextResponse {
                storage: "live".to_owned(),
                run: groups.run,
                trigger: groups.trigger,
                gates: groups.gates,
            }),
        )
            .into_response(),
        Err(error) => context_error_response(id, error),
    }
}

fn context_error_response(id: Uuid, error: super::ctx_reader::CtxReadError) -> Response {
    eprintln!("get_instance_context_handler: Context read failed for {id}: {error}");
    match error {
        super::ctx_reader::CtxReadError::Unavailable(message) => {
            public_http_error(StatusCode::SERVICE_UNAVAILABLE, message)
        }
        super::ctx_reader::CtxReadError::CorruptStoredValue(message) => {
            public_http_error(StatusCode::INTERNAL_SERVER_ERROR, message)
        }
    }
}

/// Handler for `GET /api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs`.
/// Dispatches to MinIO (terminal logs) or NATS KV (live logs) via the
/// `LogsResolver`; returns decompressed content as `TaskLogResponse { logs }`
/// matching the UI's existing schema.
/// Query surface of the task-logs endpoint. `after_seq` is the Log cursor;
/// `tail_batches` (+ optional `before_seq`) is the tail-first load and its
/// "load earlier" paging; `download` serves the full log as a file. With no
/// params the endpoint returns today's full-content JSON.
#[derive(Deserialize, ToSchema, IntoParams)]
struct TaskLogsQuery {
    after_seq: Option<u64>,
    tail_batches: Option<usize>,
    before_seq: Option<u64>,
    download: Option<bool>,
}

/// Shape a batch page into the wire response. Batch payloads are UTF-8 log
/// text by construction (the executor publishes joined lines); invalid bytes
/// are replaced rather than erroring a whole page.
fn batch_response(
    page: super::logs_resolver::LogBatchPage,
    last_seq: Option<u64>,
) -> super::dto::TaskLogBatchResponse {
    super::dto::TaskLogBatchResponse {
        batches: page
            .batches
            .into_iter()
            .map(|b| super::dto::TaskLogBatch {
                seq: b.seq,
                text: String::from_utf8_lossy(&b.bytes).into_owned(),
            })
            .collect(),
        last_seq,
        has_earlier: page.has_earlier,
        marker_present: page.marker.is_some(),
        exit_status: page.marker.as_ref().map(|m| m.exit_status),
        exit_reason: page.marker.and_then(|m| m.reason),
    }
}

fn logs_error_response(e: super::logs_resolver::LogsError, ti: Uuid) -> Response {
    match e {
        super::logs_resolver::LogsError::NotFound => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "logs not found"})),
        )
            .into_response(),
        e => {
            eprintln!(
                "get_task_logs_handler: resolver error for {} ({}): {:?}",
                ti,
                typed_code("TI", ti),
                e
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "logs unavailable"})),
            )
                .into_response()
        }
    }
}

#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs", params(TaskLogsQuery), responses((status = 200, body = super::openapi::TaskLogsDocument), (status = 400), (status = 404), (status = 500)))]
async fn get_task_logs_handler(
    Path((workflow_id, workflow_instance_id, task_instance_id)): Path<(String, String, String)>,
    Query(query): Query<TaskLogsQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let parse = (
        uuid::Uuid::parse_str(&workflow_id),
        uuid::Uuid::parse_str(&workflow_instance_id),
        uuid::Uuid::parse_str(&task_instance_id),
    );
    let (wf, wi, ti) = match parse {
        (Ok(wf), Ok(wi), Ok(ti)) => (wf, wi, ti),
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid uuid in path"})),
            )
                .into_response();
        }
    };

    // Download flag: the full log as a file, whichever store holds it.
    if query.download.unwrap_or(false) {
        return match state.logs.fetch_task_logs(wf, wi, ti).await {
            Ok(task_logs) => (
                StatusCode::OK,
                [
                    (
                        header::CONTENT_TYPE,
                        "text/plain; charset=utf-8".to_string(),
                    ),
                    (
                        header::CONTENT_DISPOSITION,
                        format!("attachment; filename=\"task-{}.log\"", ti),
                    ),
                ],
                task_logs.content,
            )
                .into_response(),
            Err(e) => logs_error_response(e, ti),
        };
    }

    // Cursor poll: only batches past `after_seq`, with the advancing cursor.
    if let Some(after_seq) = query.after_seq {
        return match state.logs.fetch_batches_after(wf, wi, ti, after_seq).await {
            Ok(page) => {
                let last_seq = page.batches.iter().map(|b| b.seq).max().or(Some(after_seq));
                (StatusCode::OK, Json(batch_response(page, last_seq))).into_response()
            }
            Err(e) => logs_error_response(e, ti),
        };
    }

    // Tail-first load (optionally paging backwards via `before_seq`).
    if let Some(tail) = query.tail_batches {
        let tail = tail.clamp(1, 2_000);
        return match state
            .logs
            .fetch_tail(wf, wi, ti, tail, query.before_seq)
            .await
        {
            Ok(page) => {
                let last_seq = page.batches.iter().map(|b| b.seq).max();
                (StatusCode::OK, Json(batch_response(page, last_seq))).into_response()
            }
            Err(e) => logs_error_response(e, ti),
        };
    }

    match state.logs.fetch_task_logs(wf, wi, ti).await {
        Ok(task_logs) => {
            let logs = match String::from_utf8(task_logs.content) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!(
                        "get_task_logs_handler: non-utf8 log content for {}: {}",
                        ti, e
                    );
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({"error": "log content is not valid UTF-8"})),
                    )
                        .into_response();
                }
            };
            let response = super::dto::TaskLogResponse {
                logs,
                marker_present: task_logs.marker.is_some(),
                exit_status: task_logs.marker.as_ref().map(|m| m.exit_status),
                exit_reason: task_logs.marker.and_then(|m| m.reason),
            };
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(super::logs_resolver::LogsError::NotFound) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "logs not found"})),
        )
            .into_response(),
        Err(e) => {
            eprintln!("get_task_logs_handler: resolver error for {}: {:?}", ti, e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "logs unavailable"})),
            )
                .into_response()
        }
    }
}

/// Request body for `POST /api/workflows/register`. `nickel_source` is the
/// submitted Core DSL source; `namespace` is the optional grouping segment CI
/// reads from a repo-level convention file. Absent `namespace` normalises to
/// `default` in the conductor before identity derivation.
#[derive(Deserialize, ToSchema)]
struct RegisterBody {
    nickel_source: String,
    #[serde(default)]
    namespace: String,
}

#[derive(Serialize, ToSchema)]
enum RegisterSettledStatus {
    NoOp,
    Refreshed,
}

/// Immediate, non-building registration outcome (HTTP 200).
#[derive(Serialize, ToSchema)]
struct RegisterSettledResponse {
    // Keep declaration order aligned with serde_json::Map's sorted-key output
    // so replacing json! does not perturb the response bytes.
    message: String,
    status: RegisterSettledStatus,
    workflow_id: String,
    workflow_version: i64,
}

#[derive(Serialize, ToSchema)]
enum RegisterQueuedStatus {
    Building,
    BuildRequeued,
}

/// Registration outcome that has build work queued (HTTP 202).
#[derive(Serialize, ToSchema)]
struct RegisterQueuedResponse {
    message: String,
    status: RegisterQueuedStatus,
    task_count: u32,
    workflow_id: String,
    workflow_version: i64,
}

/// `POST /api/workflows/register`. Forwards the submitted Nickel source to the
/// conductor as a `Register` command and renders the reply into today's
/// register response shape. The `Idempotency-Key` header has no register
/// semantics today and is ignored on this path.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", post, path = "/api/workflows/register", responses((status = 200, body = RegisterSettledResponse), (status = 202, body = RegisterQueuedResponse), (status = 400), (status = 408), (status = 409), (status = 500)))]
async fn register_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<RegisterBody>,
) -> Response {
    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::Register(
            api::RegisterRequest {
                nickel_source: body.nickel_source,
                namespace: body.namespace,
            },
        )),
    };
    match state
        .command_bus
        .send(request, state.deadlines.register)
        .await
    {
        Ok(resp) => render_register(resp),
        Err(e) => bus_error_response(e),
    }
}

/// Render a register `ApiCommandResponse` into the HTTP body, forwarding the
/// conductor's `status_code` verbatim. Successful outcomes use the precise
/// settled (200) or queued (202) response DTO; an `ErrorPayload` (400 / 408 /
/// 500) renders register's historical `{success:false, message}` shape — the
/// API supplies the `success:false` framing since the proto error variant
/// carries only the message.
fn render_register(resp: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::register_payload::Outcome;

    let status =
        StatusCode::from_u16(resp.status_code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match resp.payload {
        Some(Payload::Register(rp)) => match rp.outcome {
            Some(Outcome::Inserted(i)) => (
                status,
                Json(RegisterQueuedResponse {
                    message: i.message,
                    status: RegisterQueuedStatus::Building,
                    task_count: i.task_count,
                    workflow_id: i.workflow_id,
                    workflow_version: i.workflow_version,
                }),
            )
                .into_response(),
            Some(Outcome::NoOp(n)) => (
                status,
                Json(RegisterSettledResponse {
                    message: n.message,
                    status: RegisterSettledStatus::NoOp,
                    workflow_id: n.workflow_id,
                    workflow_version: n.workflow_version,
                }),
            )
                .into_response(),
            Some(Outcome::Refreshed(r)) => (
                status,
                Json(RegisterSettledResponse {
                    message: r.message,
                    status: RegisterSettledStatus::Refreshed,
                    workflow_id: r.workflow_id,
                    workflow_version: r.workflow_version,
                }),
            )
                .into_response(),
            Some(Outcome::BuildRequeued(b)) => (
                status,
                Json(RegisterQueuedResponse {
                    message: b.message,
                    status: RegisterQueuedStatus::BuildRequeued,
                    task_count: b.task_count,
                    workflow_id: b.workflow_id,
                    workflow_version: b.workflow_version,
                }),
            )
                .into_response(),
            None => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(ep)) => (
            status,
            Json(serde_json::json!({
                "success": false,
                "message": public_error_message(status, ep.message),
            })),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

#[derive(Clone, Copy, Debug, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum LoopControlCommandBody {
    Done,
    Fail,
    Cancel,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct LoopControlBody {
    expected_activation_id: Uuid,
    command: LoopControlCommandBody,
}

#[derive(Clone, Copy, Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum LoopControlResponseStatus {
    Applied,
    Deduplicated,
    Ignored,
}

#[derive(Clone, Copy, Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum LoopControlActivationState {
    Running,
    Succeeded,
    Failed,
    Exhausted,
    Cancelled,
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = LoopControlResult)]
struct LoopControlResponse {
    status: LoopControlResponseStatus,
    command_id: Uuid,
    loop_id: Uuid,
    activation_id: Uuid,
    activation_state: LoopControlActivationState,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum LoopControlErrorCode {
    InvalidRequest,
    LoopNotFound,
    StaleActivation,
    IdempotencyConflict,
}

#[derive(Debug, Serialize, ToSchema)]
struct LoopControlErrorResponse {
    error: LoopControlErrorCode,
    message: String,
}

fn loop_control_error(
    status: StatusCode,
    error: LoopControlErrorCode,
    message: impl Into<String>,
) -> Response {
    (
        status,
        Json(LoopControlErrorResponse {
            error,
            message: message.into(),
        }),
    )
        .into_response()
}

fn required_idempotency_key(headers: &HeaderMap) -> Result<Uuid, &'static str> {
    let mut values = headers.get_all("Idempotency-Key").iter();
    let value = values.next().ok_or("missing Idempotency-Key")?;
    if values.next().is_some() {
        return Err("exactly one Idempotency-Key is required");
    }
    let value = value
        .to_str()
        .map_err(|_| "Idempotency-Key must be an ASCII UUID")?;
    Uuid::parse_str(value).map_err(|_| "Idempotency-Key must be a UUID")
}

fn build_loop_control_request(
    workflow_instance_id: &str,
    loop_name: &str,
    headers: &HeaderMap,
    body: LoopControlBody,
) -> Result<api::ApiCommandRequest, &'static str> {
    build_loop_control_request_for_tenant(
        workflow_instance_id,
        loop_name,
        headers,
        body,
        tickr_proto::TenantId::from_env(),
    )
}

fn build_loop_control_request_for_tenant(
    workflow_instance_id: &str,
    loop_name: &str,
    headers: &HeaderMap,
    body: LoopControlBody,
    tenant_id: tickr_proto::TenantId,
) -> Result<api::ApiCommandRequest, &'static str> {
    let workflow_instance_id =
        Uuid::parse_str(workflow_instance_id).map_err(|_| "invalid Workflow-instance id")?;
    if loop_name.trim().is_empty() {
        return Err("Loop name must not be empty");
    }
    if loop_name.chars().count() > 200 {
        return Err("Loop name exceeds 200 characters");
    }
    let idempotency_key = required_idempotency_key(headers)?;
    let command = match body.command {
        LoopControlCommandBody::Done => api::LoopControlCommand::Done,
        LoopControlCommandBody::Fail => api::LoopControlCommand::Fail,
        LoopControlCommandBody::Cancel => api::LoopControlCommand::Cancel,
    };
    Ok(api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::LoopControl(
            api::LoopControlRequest {
                tenant_id: tenant_id.to_string(),
                workflow_instance_id: workflow_instance_id.to_string(),
                loop_name: loop_name.to_owned(),
                expected_activation_id: body.expected_activation_id.to_string(),
                command: command as i32,
                idempotency_key: idempotency_key.to_string(),
            },
        )),
    })
}

#[utoipa::path(
    summary = "Control a live Loop activation",
    description = "Apply an idempotent terminal command to an observed Loop activation.",
    post,
    path = "/api/workflows/instances/{instance}/loops/{name}/control",
    request_body = LoopControlBody,
    params(
        ("instance" = Uuid, Path, description = "Workflow-instance identity"),
        ("name" = String, Path, description = "Workflow-unique Loop name"),
        ("Idempotency-Key" = Uuid, Header, description = "Command identity")
    ),
    responses(
        (status = 200, body = LoopControlResponse),
        (status = 400, body = LoopControlErrorResponse),
        (status = 404, body = LoopControlErrorResponse),
        (status = 409, body = LoopControlErrorResponse),
        (status = 502),
        (status = 503),
        (status = 504)
    )
)]
async fn loop_control_handler(
    Path((workflow_instance_id, loop_name)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Json<LoopControlBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let body = match body {
        Ok(Json(body)) => body,
        Err(_) => {
            return loop_control_error(
                StatusCode::BAD_REQUEST,
                LoopControlErrorCode::InvalidRequest,
                "invalid Loop-control request body",
            )
        }
    };
    let request =
        match build_loop_control_request(&workflow_instance_id, &loop_name, &headers, body) {
            Ok(request) => request,
            Err(message) => {
                return loop_control_error(
                    StatusCode::BAD_REQUEST,
                    LoopControlErrorCode::InvalidRequest,
                    message,
                )
            }
        };
    match state
        .command_bus
        .send(request, state.deadlines.loop_control)
        .await
    {
        Ok(response) => render_loop_control(response),
        Err(error) => bus_error_response(error),
    }
}

fn render_loop_control(response: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::loop_control_payload::Outcome;

    let status = StatusCode::from_u16(response.status_code as u16)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match response.payload {
        Some(Payload::LoopControl(payload)) => match payload.outcome {
            Some(Outcome::Result(result)) if status == StatusCode::OK => {
                let status = match api::LoopControlResultStatus::try_from(result.status) {
                    Ok(api::LoopControlResultStatus::Applied) => LoopControlResponseStatus::Applied,
                    Ok(api::LoopControlResultStatus::Deduplicated) => {
                        LoopControlResponseStatus::Deduplicated
                    }
                    Ok(api::LoopControlResultStatus::Ignored) => LoopControlResponseStatus::Ignored,
                    _ => return bus_error_response(BusError::Malformed),
                };
                let activation_state =
                    match api::LoopActivationState::try_from(result.activation_state) {
                        Ok(api::LoopActivationState::Running) => {
                            LoopControlActivationState::Running
                        }
                        Ok(api::LoopActivationState::Succeeded) => {
                            LoopControlActivationState::Succeeded
                        }
                        Ok(api::LoopActivationState::Failed) => LoopControlActivationState::Failed,
                        Ok(api::LoopActivationState::Exhausted) => {
                            LoopControlActivationState::Exhausted
                        }
                        Ok(api::LoopActivationState::Cancelled) => {
                            LoopControlActivationState::Cancelled
                        }
                        _ => return bus_error_response(BusError::Malformed),
                    };
                let (command_id, loop_id, activation_id) = match (
                    Uuid::parse_str(&result.command_id),
                    Uuid::parse_str(&result.loop_id),
                    Uuid::parse_str(&result.activation_id),
                ) {
                    (Ok(command_id), Ok(loop_id), Ok(activation_id)) => {
                        (command_id, loop_id, activation_id)
                    }
                    _ => return bus_error_response(BusError::Malformed),
                };
                (
                    StatusCode::OK,
                    Json(LoopControlResponse {
                        status,
                        command_id,
                        loop_id,
                        activation_id,
                        activation_state,
                        reason: result.reason,
                    }),
                )
                    .into_response()
            }
            Some(Outcome::Invalid(error)) if status == StatusCode::BAD_REQUEST => {
                loop_control_error(status, LoopControlErrorCode::InvalidRequest, error.message)
            }
            Some(Outcome::Unknown(error)) if status == StatusCode::NOT_FOUND => {
                loop_control_error(status, LoopControlErrorCode::LoopNotFound, error.message)
            }
            Some(Outcome::Stale(error)) if status == StatusCode::CONFLICT => {
                loop_control_error(status, LoopControlErrorCode::StaleActivation, error.message)
            }
            Some(Outcome::IdempotencyConflict(error)) if status == StatusCode::CONFLICT => {
                loop_control_error(
                    status,
                    LoopControlErrorCode::IdempotencyConflict,
                    error.message,
                )
            }
            _ => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(error)) => (
            status,
            Json(serde_json::json!({
                "error": public_error_message(status, error.message)
            })),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(tag = "kind")]
enum WorkflowStatusApplication {
    Applied,
    Superseded { current_version: i64 },
}

#[derive(Debug, Serialize, ToSchema)]
struct WorkflowStatusResponse {
    application: WorkflowStatusApplication,
    created: bool,
    effect_id: String,
    status: super::dto::WorkflowDefinitionStatus,
    workflow_id: String,
    workflow_version: i64,
}

#[utoipa::path(summary = "Activate Workflow", description = "Mints an immutable Active Workflow version and returns only after Server application acknowledgement.", post, path = "/api/workflows/{workflow_id}/activate", responses((status = 200, body = WorkflowStatusResponse), (status = 400), (status = 404), (status = 409), (status = 500), (status = 503)))]
async fn activate_workflow_handler(
    Path(workflow_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    set_workflow_status(
        state,
        workflow_id,
        tickr_proto::workflow::WorkflowStatus::Active,
    )
    .await
}

#[utoipa::path(summary = "Deactivate Workflow", description = "Mints an immutable Inactive Workflow version and returns only after Server application acknowledgement.", post, path = "/api/workflows/{workflow_id}/deactivate", responses((status = 200, body = WorkflowStatusResponse), (status = 400), (status = 404), (status = 409), (status = 500), (status = 503)))]
async fn deactivate_workflow_handler(
    Path(workflow_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    set_workflow_status(
        state,
        workflow_id,
        tickr_proto::workflow::WorkflowStatus::Inactive,
    )
    .await
}

async fn set_workflow_status(
    state: Arc<AppState>,
    workflow_id: String,
    target: tickr_proto::workflow::WorkflowStatus,
) -> Response {
    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::SetWorkflowStatus(
            api::SetWorkflowStatusRequest {
                workflow_id,
                target: target as i32,
            },
        )),
    };
    match state
        .command_bus
        .send(request, state.deadlines.workflow_status)
        .await
    {
        Ok(response) => render_workflow_status(response),
        Err(error) => bus_error_response(error),
    }
}

fn render_workflow_status(response: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::set_workflow_status_payload::Application;

    let status = StatusCode::from_u16(response.status_code as u16)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match response.payload {
        Some(Payload::SetWorkflowStatus(payload)) => {
            let definition_status =
                match tickr_proto::workflow::WorkflowStatus::try_from(payload.status) {
                    Ok(tickr_proto::workflow::WorkflowStatus::Active) => {
                        super::dto::WorkflowDefinitionStatus::Active
                    }
                    Ok(tickr_proto::workflow::WorkflowStatus::Inactive) => {
                        super::dto::WorkflowDefinitionStatus::Inactive
                    }
                    Err(_) => return bus_error_response(BusError::Malformed),
                };
            let application = match payload.application {
                Some(Application::Applied(_)) => WorkflowStatusApplication::Applied,
                Some(Application::Superseded(result)) => WorkflowStatusApplication::Superseded {
                    current_version: result.current_version,
                },
                None => return bus_error_response(BusError::Malformed),
            };
            (
                status,
                Json(WorkflowStatusResponse {
                    application,
                    created: payload.created,
                    effect_id: payload.effect_id,
                    status: definition_status,
                    workflow_id: payload.workflow_id,
                    workflow_version: payload.workflow_version,
                }),
            )
                .into_response()
        }
        Some(Payload::Error(error)) => (
            status,
            Json(serde_json::json!({
                "success": false,
                "message": public_error_message(status, error.message),
            })),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

/// Request body for `POST /api/workflows/{id}/trigger`. Same shape today's
/// conductor handler accepts: optional `scheduled_at` and `inputs`, both
/// defaulted so an empty body is valid.
#[derive(Deserialize, Default, ToSchema)]
struct TriggerBody {
    #[serde(default)]
    scheduled_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    inputs: Option<serde_json::Value>,
    /// Optional human-readable Run name for the materialized instance. A
    /// top-level sibling of `inputs` — run display metadata, not a task
    /// capture, so it never enters tickr-ctx scope.
    #[serde(default)]
    name: Option<String>,
}

/// Max Run name length, in characters. A supplied name longer than this is
/// rejected with a 400 rather than silently truncated.
const RUN_NAME_MAX_CHARS: usize = 200;

/// Whether a supplied Run name is within the length cap. Measured in `chars`
/// (not bytes) so a multibyte name is capped by visible length, and on the raw
/// value — trimming/default handling happens later, at materialization.
fn run_name_within_cap(name: &str) -> bool {
    name.chars().count() <= RUN_NAME_MAX_CHARS
}

/// Successful trigger response. Byte-identical to the conductor's
/// `TriggerResponse`: the `scheduled_at` echo is the request's value
/// serialized through the same chrono serde, so the wire string matches what
/// the HTTP path produced.
#[derive(Serialize, ToSchema)]
#[schema(as = TriggerResult)]
struct TriggerResponse {
    signal_id: Uuid,
    scheduled_at: Option<chrono::DateTime<chrono::Utc>>,
    deduplicated: bool,
    event_id: Option<Uuid>,
    event_code: Option<String>,
}

/// `POST /api/workflows/{workflow_id}/trigger`. Forwards a one-shot trigger to
/// the conductor over the command bus. `SignalSource::Manual` is stamped
/// conductor-side (preserving today's HTTP behavior); the `Idempotency-Key`
/// header rides on the proto request.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", post, path = "/api/workflows/{workflow_id}/trigger", responses((status = 200, body = TriggerResponse), (status = 400), (status = 404), (status = 409), (status = 413), (status = 500), (status = 502), (status = 503), (status = 504)))]
async fn trigger_handler(
    Path(workflow_id): Path<String>,
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Option<Json<TriggerBody>>,
) -> Response {
    if Uuid::parse_str(&workflow_id).is_err() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid workflow id"})),
        )
            .into_response();
    }
    let req = body.map(|Json(b)| b).unwrap_or_default();
    // Reject an over-long Run name up front — no silent truncation. Measured
    // on the raw supplied value; trimming/default handling happens server-side
    // at materialization.
    if let Some(name) = req.name.as_ref() {
        if !run_name_within_cap(name) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("run name exceeds {RUN_NAME_MAX_CHARS} characters")
                })),
            )
                .into_response();
        }
    }
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string());
    let inputs = match req.inputs.as_ref() {
        Some(v) => match serde_json::to_vec(v) {
            Ok(bytes) => Some(bytes),
            Err(_) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": "failed to serialize inputs"})),
                )
                    .into_response();
            }
        },
        None => None,
    };

    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::Trigger(
            api::TriggerRequest {
                workflow_id,
                scheduled_at: req.scheduled_at.map(|dt| dt.to_rfc3339()),
                inputs,
                idempotency_key,
                name: req.name.clone(),
            },
        )),
    };
    match state
        .command_bus
        .send(request, state.deadlines.trigger)
        .await
    {
        Ok(resp) => render_trigger(resp, req.scheduled_at),
        Err(e) => bus_error_response(e),
    }
}

/// Render a trigger `ApiCommandResponse` into today's HTTP body shape. The
/// `scheduled_at` echo uses the request's value so its serialization matches
/// the conductor's HTTP handler exactly.
fn render_trigger(
    resp: api::ApiCommandResponse,
    req_scheduled_at: Option<chrono::DateTime<chrono::Utc>>,
) -> Response {
    use api::api_command_response::Payload;
    use api::trigger_payload::Outcome;

    let status =
        StatusCode::from_u16(resp.status_code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match resp.payload {
        Some(Payload::Trigger(tp)) => match tp.outcome {
            Some(Outcome::Fresh(f)) => (
                status,
                Json(TriggerResponse {
                    signal_id: Uuid::parse_str(&f.signal_id).unwrap_or_default(),
                    scheduled_at: req_scheduled_at,
                    deduplicated: false,
                    event_id: f
                        .event_id
                        .as_deref()
                        .and_then(|id| Uuid::parse_str(id).ok()),
                    event_code: f
                        .event_id
                        .as_deref()
                        .and_then(|id| Uuid::parse_str(id).ok())
                        .map(|id| typed_code("EV", id)),
                }),
            )
                .into_response(),
            Some(Outcome::Deduplicated(d)) => (
                status,
                Json(TriggerResponse {
                    signal_id: Uuid::parse_str(&d.original_signal_id).unwrap_or_default(),
                    scheduled_at: req_scheduled_at,
                    deduplicated: true,
                    event_id: d
                        .event_id
                        .as_deref()
                        .and_then(|id| Uuid::parse_str(id).ok()),
                    event_code: d
                        .event_id
                        .as_deref()
                        .and_then(|id| Uuid::parse_str(id).ok())
                        .map(|id| typed_code("EV", id)),
                }),
            )
                .into_response(),
            Some(Outcome::Conflict(c)) => (
                status,
                Json(serde_json::json!({
                    "error": "idempotency key reused with a different payload",
                    "original_signal_id": c.original_signal_id,
                    "original_input_hash": c.original_input_hash,
                    "your_input_hash": c.your_input_hash,
                })),
            )
                .into_response(),
            None => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(error)) => {
            let code = api::CommandErrorCode::try_from(error.code)
                .unwrap_or(api::CommandErrorCode::Internal)
                .as_str_name();
            (
                status,
                Json(serde_json::json!({
                    "code": code,
                    "error": public_error_message(status, error.message),
                })),
            )
                .into_response()
        }
        _ => bus_error_response(BusError::Malformed),
    }
}

/// Request body for `POST /api/signals/wakeup`. `name` is the logical event;
/// `payload` is the free-form JSON the conductor evaluates predicates and
/// captures against. The conductor's `target` field is accepted-and-ignored
/// today (reserved), so it's simply not modelled here — extra body fields are
/// dropped by serde.
#[derive(Deserialize, Default, ToSchema)]
struct WakeupBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    payload: Option<serde_json::Value>,
}

/// Discriminated wakeup response. Byte-identical to the conductor's: the
/// `skip_serializing_if` set is what makes the Fresh / Deduplicated bodies
/// differ in field presence.
#[derive(Serialize, ToSchema)]
struct WakeupResponse {
    signal_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    matched_workflows: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gates_matched: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deduplicated: Option<bool>,
}

/// `POST /api/signals/wakeup`. Forwards a named external event to the
/// conductor over the command bus. Name validation matches today's handler
/// (missing / empty -> 400) and short-circuits before the bus round-trip.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", post, path = "/api/signals/wakeup", responses((status = 202, body = WakeupResponse), (status = 400), (status = 408), (status = 409), (status = 500)))]
async fn wakeup_handler(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Option<Json<WakeupBody>>,
) -> Response {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let Some(name) = req.name else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "missing `name`"})),
        )
            .into_response();
    };
    if name.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "`name` must not be empty"})),
        )
            .into_response();
    }
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string());
    let payload = match req.payload.as_ref() {
        Some(v) => match serde_json::to_vec(v) {
            Ok(bytes) => Some(bytes),
            Err(_) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": "failed to serialize payload"})),
                )
                    .into_response();
            }
        },
        None => None,
    };

    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::Wakeup(api::WakeupRequest {
            name,
            payload,
            idempotency_key,
        })),
    };
    match state
        .command_bus
        .send(request, state.deadlines.wakeup)
        .await
    {
        Ok(resp) => render_wakeup(resp),
        Err(e) => bus_error_response(e),
    }
}

/// External Patch submission body: the raw Nickel document. The target
/// instance is the `{id}` path segment, so a Patch is always instance-targeted.
#[derive(Deserialize, ToSchema)]
struct PatchBody {
    /// Raw Nickel Patch document; evaluates to `{ ops, reason? }`.
    nickel_source: String,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
enum PatchAcceptedStatus {
    Accepted,
}

#[derive(Serialize, ToSchema)]
struct PatchAcceptedResponse {
    patch_id: String,
    patch_key: String,
    status: PatchAcceptedStatus,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
enum PatchRejectedStatus {
    Rejected,
}

#[derive(Serialize, ToSchema)]
struct PatchRejectedResponse {
    patch_id: String,
    reason: String,
    status: PatchRejectedStatus,
}

/// The durable lifecycle values returned by the Patch status poll. The runtime
/// retains the database string verbatim; this type closes the documented set.
#[allow(dead_code)]
#[derive(ToSchema)]
enum PatchLifecycleStatus {
    Validating,
    Building,
    Submitted,
    Applied,
    Rejected,
    BuildFailed,
}

#[derive(Serialize, ToSchema)]
struct PatchStatusResponse {
    // Nullable lifecycle details are always present on the wire. Marking them
    // required keeps the schema from incorrectly permitting omitted keys.
    #[schema(required = true)]
    applied_version: Option<i64>,
    #[schema(required = true)]
    outcome: Option<String>,
    patch_id: Uuid,
    patch_key: Uuid,
    #[schema(required = true)]
    reason: Option<String>,
    #[schema(value_type = PatchLifecycleStatus)]
    status: String,
    updated_at: String,
    workflow_instance_id: Uuid,
    workflow_instance_code: String,
}

/// `POST /api/workflows/instances/{id}/patch` — submit an externally-authored
/// Patch at one running instance (operator story 4). Forwards the raw document
/// on the command bus; the conductor owns the parser and the durable lifecycle
/// row. reply only **acknowledges ingress** (202 with `patch_id` and
/// durable `patch_key`; 409
/// happens asynchronously and is read off the row, never held across build
/// wall-clock.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", post, path = "/api/workflows/instances/{id}/patch", responses((status = 202, body = PatchAcceptedResponse), (status = 400), (status = 408), (status = 409, body = PatchRejectedResponse), (status = 500)))]
async fn patch_instance_handler(
    State(state): State<Arc<AppState>>,
    Path(instance_id): Path<String>,
    body: Option<Json<PatchBody>>,
) -> Response {
    let Some(Json(req)) = body else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "missing body: expected `{ nickel_source }`"})),
        )
            .into_response();
    };
    if req.nickel_source.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "`nickel_source` must not be empty"})),
        )
            .into_response();
    }

    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::Patch(api::PatchRequest {
            workflow_instance_id: instance_id,
            nickel_source: req.nickel_source,
        })),
    };
    match state.command_bus.send(request, state.deadlines.patch).await {
        Ok(resp) => render_patch(resp),
        Err(e) => bus_error_response(e),
    }
}

/// `GET /api/patches/{patch_id}` — poll a submitted Patch's asynchronous
/// outcome off its durable lifecycle row. The POST ack is synchronous
/// (`patch_id`); the apply is not — the submitter reads terminal state here
/// (`Applied` carries the `applied_version` the Patch produced; `Rejected` /
/// `BuildFailed` carry the `outcome` detail). 404 for an unknown `patch_id`.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/patches/{patch_id}", responses((status = 200, body = PatchStatusResponse), (status = 400), (status = 404), (status = 500)))]
async fn get_patch_status_handler(
    State(state): State<Arc<AppState>>,
    Path(patch_id): Path<String>,
) -> Response {
    let Ok(id) = Uuid::parse_str(&patch_id) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid patch_id"})),
        )
            .into_response();
    };
    match state.repositories.patch_status(id).await {
        Ok(Some(row)) => (
            StatusCode::OK,
            Json(PatchStatusResponse {
                applied_version: row.applied_version,
                outcome: row.outcome,
                patch_id: row.patch_id,
                patch_key: row.patch_key,
                reason: row.reason,
                status: row.status.as_str().to_owned(),
                updated_at: row.updated_at.to_rfc3339(),
                workflow_instance_id: row.workflow_instance_id,
                workflow_instance_code: typed_code("WI", row.workflow_instance_id),
            }),
        )
            .into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "no patch with that id"})),
        )
            .into_response(),
        Err(e) => {
            eprintln!("get_patch_status_handler: read failed for {id}: {e}");
            public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("patch status read failed: {e}"),
            )
        }
    }
}

/// `GET /api/patches/{patch_key}/source` — Patch's retained authored source,
/// exactly as submitted (Nickel for an external Patch, JSON for a self-Patch).
/// The stable `patch_key` is the same identity carried by `AppliedPatchView`;
/// `patch_id` is deliberately not accepted on this authored-history path.
#[utoipa::path(
    summary = "API operation",
    description = "Public HTTP operation.",
    get,
    path = "/api/patches/{patch_key}/source",
    responses(
        (status = 200, body = super::openapi::PatchSourceDoc),
        (status = 400),
        (status = 404),
        (status = 500)
    )
)]
async fn get_patch_source_handler(
    State(state): State<Arc<AppState>>,
    Path(patch_key): Path<String>,
) -> Response {
    let Ok(key) = Uuid::parse_str(&patch_key) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid patch_key"})),
        )
            .into_response();
    };

    match state.repositories.patch_source(key).await {
        Ok(Some(row)) => {
            let (source, source_format) = match row.source {
                Some(source) => (Some(source.text), Some(source.format.as_str().to_owned())),
                None => (None, None),
            };
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "patch_key": row.patch_key,
                    "workflow_instance_id": row.workflow_instance_id,
                    "workflow_instance_code": typed_code("WI", row.workflow_instance_id),
                    "source": source,
                    "source_format": source_format,
                    "applied_version": row.applied_version,
                })),
            )
                .into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "no patch with key"})),
        )
            .into_response(),
        Err(e) => {
            eprintln!("get_patch_source_handler: read failed for {key}: {e}");
            public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("patch source read failed: {e}"),
            )
        }
    }
}

/// Replay request body. `{ resume_from?, name?, inputs?, idempotency_key? }`.
///
/// No-smuggle by construction: this shape has NO field able to carry a
/// `ReplaySeed`. The replay's carried state is minted conductor-side from the
/// archive, never from these bytes — a client cannot forge coordination state
/// into a run. `inputs` is the shadow lever — capture-name → fresh value — and
/// is NOT seeded state: it names a declared trigger capture of the pinned
/// version and re-supplies its value (validated conductor-side against the
/// version's declared-capture schema; undeclared or task-produced keys reject).
/// `#[serde(deny_unknown_fields)]` is deliberately NOT used (extra fields are
/// ignored, matching the trigger body); the guarantee is the structural absence
/// of a seed field, asserted by the tripwire test.
#[derive(Deserialize, ToSchema)]
#[schema(as = ReplayRequest)]
struct ReplayBody {
    #[serde(default)]
    resume_from: Vec<String>,
    #[serde(default)]
    name: Option<String>,
    /// Shadow lever: capture-name → fresh JSON value. Shadows a declared trigger
    /// capture of the pinned version only.
    #[serde(default)]
    inputs: HashMap<String, serde_json::Value>,
    #[serde(default)]
    idempotency_key: Option<String>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReplayAcceptedStatus {
    Accepted,
}

#[derive(Serialize, ToSchema)]
struct ReplayAcceptedResponse {
    replay_instance_id: String,
    replay_instance_code: String,
    status: ReplayAcceptedStatus,
    doomed: Vec<String>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReplayDeduplicatedStatus {
    Deduplicated,
}

#[derive(Serialize, ToSchema)]
struct ReplayDeduplicatedResponse {
    replay_instance_id: String,
    replay_instance_code: String,
    status: ReplayDeduplicatedStatus,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReplayVersionUnresolvableStatus {
    VersionUnresolvable,
}

#[derive(Serialize, ToSchema)]
struct ReplayVersionUnresolvableResponse {
    replay_instance_id: String,
    replay_instance_code: String,
    status: ReplayVersionUnresolvableStatus,
    error: String,
}

/// `POST /api/workflows/instances/{id}/replay` — replay a terminal source run
/// from its archive. The conductor mints the seed conductor-side, materialises
/// a born-Stalled instance under the deterministic id, re-hydrates its ctx
/// scope, and releases the Stall. The reply carries the `replay_instance_id`
/// the operator opens the replay's instance-detail page by.
#[utoipa::path(
    summary = "API operation",
    description = "Public HTTP operation.",
    post,
    path = "/api/workflows/instances/{id}/replay",
    responses(
        (status = 200, body = ReplayDeduplicatedResponse),
        (status = 202, body = ReplayAcceptedResponse),
        (status = 400),
        (status = 404, body = ReplayVersionUnresolvableResponse),
        (status = 408),
        (status = 409),
        (status = 500)
    )
)]
async fn replay_instance_handler(
    State(state): State<Arc<AppState>>,
    Path(instance_id): Path<String>,
    body: Option<Json<ReplayBody>>,
) -> Response {
    // An absent body is a bare replay (resume from every failed HyperNode, no
    // name, no shadow inputs, no idempotency key) — the one-click Resume shape.
    let req = body.map(|Json(b)| b).unwrap_or(ReplayBody {
        resume_from: Vec::new(),
        name: None,
        inputs: HashMap::new(),
        idempotency_key: None,
    });

    if let Some(name) = req.name.as_deref() {
        if !run_name_within_cap(name) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("`name` exceeds {RUN_NAME_MAX_CHARS} characters")
                })),
            )
                .into_response();
        }
    }

    // The inputs shadow rides the command bus as a `map<string, string>` whose
    // values are JSON-encoded — the same wire convention as Wakeup captures, so
    // a value's structure round-trips intact through the bus.
    let inputs = req
        .inputs
        .into_iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::Replay(api::ReplayRequest {
            source_instance_id: instance_id,
            resume_from: req.resume_from,
            name: req.name,
            idempotency_key: req.idempotency_key,
            inputs,
        })),
    };
    match state
        .command_bus
        .send(request, state.deadlines.replay)
        .await
    {
        Ok(resp) => render_replay(resp),
        Err(e) => bus_error_response(e),
    }
}

/// Handler for `GET /api/workflows/instances/{id}/replays` — the reverse link
/// from a terminal source run to the replays spawned from it. Served from the
/// `workflow_replays` pipeline row **indexed by `source_instance_id`** — never
/// a unbounded live-state scan of all instances (the priced-out `get_all_instances` path).
/// Newest first. An unknown source id is an empty list, not a 404: a run with
/// no replays is a valid, common state.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", get, path = "/api/workflows/instances/{id}/replays", responses((status = 200, body = Vec<super::dto::ReplayRowResponse>), (status = 400), (status = 500)))]
async fn list_instance_replays_handler(
    Path(instance_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let id = match Uuid::parse_str(&instance_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid workflow instance id"})),
            )
                .into_response();
        }
    };
    match state.repositories.replays_for_source(id).await {
        Ok(rows) => {
            let replays: Vec<super::dto::ReplayRowResponse> = rows
                .into_iter()
                .map(|r| super::dto::ReplayRowResponse {
                    replay_instance_id: r.replay_instance_id.to_string(),
                    replay_instance_code: typed_code("WI", r.replay_instance_id),
                    source_instance_id: r.source_instance_id.to_string(),
                    source_instance_code: typed_code("WI", r.source_instance_id),
                    status: r.status,
                    name: r.name,
                    resume_from: r
                        .resume_from
                        .iter()
                        .map(|node_id| super::dto::IdentityRefResponse {
                            id: node_id.to_string(),
                            code: tickr_proto::identity_code(node_id),
                        })
                        .collect(),
                    shadowed_keys: r.shadowed_keys,
                    created_at: r.created_at.to_rfc3339(),
                })
                .collect();
            (StatusCode::OK, Json(replays)).into_response()
        }
        Err(e) => {
            eprintln!(
                "list_instance_replays_handler: replay list read failed for {id} ({}): {e}",
                typed_code("WI", id)
            );
            public_http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("replay list read: {e}"),
            )
        }
    }
}

/// Render a replay `ApiCommandResponse` into an HTTP body. Accepted → 202 with
/// the `replay_instance_id` (and any `doomed` HyperNodes to warn about);
/// Deduplicated → 200 with the existing id; VersionUnresolvable → 404; a
/// conductor error rides its own status.
fn render_replay(resp: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::replay_payload::Outcome;

    let status =
        StatusCode::from_u16(resp.status_code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match resp.payload {
        Some(Payload::Replay(rp)) => match rp.outcome {
            Some(Outcome::Accepted(accepted)) => (
                status,
                Json(ReplayAcceptedResponse {
                    replay_instance_code: typed_code_str("WI", &accepted.replay_instance_id),
                    replay_instance_id: accepted.replay_instance_id,
                    status: ReplayAcceptedStatus::Accepted,
                    doomed: accepted.doomed,
                }),
            )
                .into_response(),
            Some(Outcome::Deduplicated(deduplicated)) => (
                status,
                Json(ReplayDeduplicatedResponse {
                    replay_instance_code: typed_code_str("WI", &deduplicated.replay_instance_id),
                    replay_instance_id: deduplicated.replay_instance_id,
                    status: ReplayDeduplicatedStatus::Deduplicated,
                }),
            )
                .into_response(),
            Some(Outcome::VersionUnresolvable(unresolvable)) => (
                status,
                Json(ReplayVersionUnresolvableResponse {
                    replay_instance_code: typed_code_str("WI", &unresolvable.replay_instance_id),
                    replay_instance_id: unresolvable.replay_instance_id,
                    status: ReplayVersionUnresolvableStatus::VersionUnresolvable,
                    error: "source run's archived blob absent — nothing to replay".to_owned(),
                }),
            )
                .into_response(),
            None => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(ep)) => (
            status,
            Json(serde_json::json!({"error": public_error_message(status, ep.message)})),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

/// Render a patch `ApiCommandResponse` into an HTTP body. Accepted → 202 with
/// the `patch_id` to poll; Rejected (one-at-a-time) → 409 with its reason and
/// still-open `patch_id`; a conductor error rides its own status.
fn render_patch(resp: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::patch_payload::Outcome;

    let status =
        StatusCode::from_u16(resp.status_code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match resp.payload {
        Some(Payload::Patch(pp)) => match pp.outcome {
            Some(Outcome::Accepted(a)) => (
                status,
                Json(PatchAcceptedResponse {
                    patch_id: a.patch_id,
                    patch_key: a.patch_key,
                    status: PatchAcceptedStatus::Accepted,
                }),
            )
                .into_response(),
            Some(Outcome::Rejected(r)) => (
                status,
                Json(PatchRejectedResponse {
                    patch_id: r.patch_id,
                    reason: r.reason,
                    status: PatchRejectedStatus::Rejected,
                }),
            )
                .into_response(),
            None => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(ep)) => (
            status,
            Json(serde_json::json!({"error": public_error_message(status, ep.message)})),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

/// Render a wakeup `ApiCommandResponse` into today's HTTP body shape.
fn render_wakeup(resp: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::wakeup_payload::Outcome;

    let status =
        StatusCode::from_u16(resp.status_code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match resp.payload {
        Some(Payload::Wakeup(wp)) => match wp.outcome {
            Some(Outcome::Fresh(f)) => (
                status,
                Json(WakeupResponse {
                    signal_id: Uuid::parse_str(&f.signal_id).unwrap_or_default(),
                    matched_workflows: Some(f.matched_workflows),
                    gates_matched: Some(f.gates_matched),
                    deduplicated: None,
                }),
            )
                .into_response(),
            Some(Outcome::Deduplicated(d)) => (
                status,
                Json(WakeupResponse {
                    signal_id: Uuid::parse_str(&d.original_signal_id).unwrap_or_default(),
                    matched_workflows: None,
                    gates_matched: None,
                    deduplicated: Some(true),
                }),
            )
                .into_response(),
            Some(Outcome::Conflict(c)) => (
                status,
                Json(serde_json::json!({
                    "error": "idempotency key reused with a different payload",
                    "original_signal_id": c.original_signal_id,
                    "original_input_hash": c.original_input_hash,
                    "your_input_hash": c.your_input_hash,
                })),
            )
                .into_response(),
            None => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(ep)) => (
            status,
            Json(serde_json::json!({"error": public_error_message(status, ep.message)})),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

/// Cancel target as it arrives in the canonical request body. Same serde shape
/// the conductor's HTTP route accepts; translated into the proto `CancelTarget`
/// before forwarding.
#[derive(Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CancelTargetBody {
    Instance {
        workflow_instance_id: Uuid,
        #[serde(default)]
        node_id: Option<Uuid>,
    },
    ByTag {
        filter: std::collections::HashMap<String, String>,
    },
}

/// Body of the canonical `POST /api/signals/cancel`.
#[derive(Deserialize, Default, ToSchema)]
struct GenericCancelBody {
    #[serde(default)]
    target: Option<CancelTargetBody>,
    #[serde(default)]
    note: Option<String>,
}

/// Body of the two path-encoded sugar routes — the target comes from the URL,
/// so only `note` is read from the body.
#[derive(Deserialize, Default, ToSchema)]
struct PathCancelBody {
    #[serde(default)]
    note: Option<String>,
}

/// Discriminated cancel response. Byte-identical to the conductor's
/// `CancelResponse`; the `skip_serializing_if` set is what differentiates the
/// Instance / ByTag / Deduplicated bodies.
#[derive(Serialize, ToSchema)]
struct CancelResponse {
    signal_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    applied: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instances_matched: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deduplicated: Option<bool>,
}

/// Translate a parsed body target into the proto `CancelTarget`.
fn to_proto_target(target: CancelTargetBody) -> api::CancelTarget {
    let inner = match target {
        CancelTargetBody::Instance {
            workflow_instance_id,
            node_id,
        } => api::cancel_target::Target::Instance(api::cancel_target::Instance {
            workflow_instance_id: workflow_instance_id.to_string(),
            node_id: node_id.map(|n| n.to_string()),
        }),
        CancelTargetBody::ByTag { filter } => {
            api::cancel_target::Target::ByTag(api::cancel_target::ByTag { filter })
        }
    };
    api::CancelTarget {
        target: Some(inner),
    }
}

/// Shared command-bus call for all three cancel routes.
async fn run_cancel(
    state: &AppState,
    target: api::CancelTarget,
    note: Option<String>,
    idempotency_key: Option<String>,
) -> Response {
    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::Cancel(api::CancelRequest {
            target: Some(target),
            note,
            idempotency_key,
        })),
    };
    match state
        .command_bus
        .send(request, state.deadlines.cancel)
        .await
    {
        Ok(resp) => render_cancel(resp),
        Err(e) => bus_error_response(e),
    }
}

fn idempotency_key(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get("Idempotency-Key")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string())
}

/// `POST /api/signals/cancel` — canonical cancel. Missing `target` is a 400,
/// matching today's handler, before any bus round-trip.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", post, path = "/api/signals/cancel", responses((status = 200, body = CancelResponse), (status = 202), (status = 400), (status = 408), (status = 409), (status = 500)))]
async fn cancel_signal_handler(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Option<Json<GenericCancelBody>>,
) -> Response {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let Some(target) = req.target else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "missing `target`"})),
        )
            .into_response();
    };
    run_cancel(
        &state,
        to_proto_target(target),
        req.note,
        idempotency_key(&headers),
    )
    .await
}

/// `POST /api/workflows/instances/{id}/cancel` (sugar) — the URL supplies an
/// Instance target with no node narrowing.
#[utoipa::path(summary = "API operation", description = "Public HTTP operation.", post, path = "/api/workflows/instances/{id}/cancel", responses((status = 200, body = CancelResponse), (status = 202), (status = 400), (status = 408), (status = 409), (status = 500)))]
async fn cancel_workflow_instance_handler(
    Path(workflow_instance_id): Path<String>,
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Option<Json<PathCancelBody>>,
) -> Response {
    if Uuid::parse_str(&workflow_instance_id).is_err() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid workflow_instance_id"})),
        )
            .into_response();
    }
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let target = api::CancelTarget {
        target: Some(api::cancel_target::Target::Instance(
            api::cancel_target::Instance {
                workflow_instance_id,
                node_id: None,
            },
        )),
    };
    run_cancel(&state, target, req.note, idempotency_key(&headers)).await
}

/// `POST /api/workflows/instances/{id}/tasks/{task_id}/cancel` (sugar) — the
/// URL narrows the Instance target to one node.
#[utoipa::path(
    summary = "API operation",
    description = "Public HTTP operation.",
    post,
    path = "/api/workflows/instances/{id}/tasks/{task_id}/cancel",
    params((
        "Idempotency-Key" = String,
        Header,
        description = "Optional caller-supplied Task Cancel idempotency key"
    )),
    responses(
        (status = 200, body = CancelResponse),
        (status = 202),
        (status = 400),
        (status = 408),
        (status = 409),
        (status = 500)
    )
)]
async fn cancel_task_handler(
    Path((workflow_instance_id, task_id)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Option<Json<PathCancelBody>>,
) -> Response {
    if Uuid::parse_str(&workflow_instance_id).is_err() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid workflow_instance_id"})),
        )
            .into_response();
    }
    if Uuid::parse_str(&task_id).is_err() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid task_id"})),
        )
            .into_response();
    }
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let target = api::CancelTarget {
        target: Some(api::cancel_target::Target::Instance(
            api::cancel_target::Instance {
                workflow_instance_id,
                node_id: Some(task_id),
            },
        )),
    };
    run_cancel(&state, target, req.note, idempotency_key(&headers)).await
}

/// Render a cancel `ApiCommandResponse` into today's HTTP body shape.
fn render_cancel(resp: api::ApiCommandResponse) -> Response {
    use api::api_command_response::Payload;
    use api::cancel_payload::Outcome;

    let status =
        StatusCode::from_u16(resp.status_code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match resp.payload {
        Some(Payload::Cancel(cp)) => match cp.outcome {
            Some(Outcome::Instance(i)) => (
                status,
                Json(CancelResponse {
                    signal_id: Uuid::parse_str(&i.signal_id).unwrap_or_default(),
                    applied: Some(true),
                    instances_matched: None,
                    deduplicated: None,
                }),
            )
                .into_response(),
            Some(Outcome::ByTag(b)) => (
                status,
                Json(CancelResponse {
                    signal_id: Uuid::parse_str(&b.signal_id).unwrap_or_default(),
                    applied: None,
                    instances_matched: Some(b.instances_matched),
                    deduplicated: None,
                }),
            )
                .into_response(),
            Some(Outcome::Deduplicated(d)) => (
                status,
                Json(CancelResponse {
                    signal_id: Uuid::parse_str(&d.original_signal_id).unwrap_or_default(),
                    applied: None,
                    instances_matched: None,
                    deduplicated: Some(true),
                }),
            )
                .into_response(),
            Some(Outcome::Conflict(c)) => (
                status,
                Json(serde_json::json!({
                    "error": "idempotency key reused with a different payload",
                    "original_signal_id": c.original_signal_id,
                    "original_input_hash": c.original_input_hash,
                    "your_input_hash": c.your_input_hash,
                })),
            )
                .into_response(),
            None => bus_error_response(BusError::Malformed),
        },
        Some(Payload::Error(ep)) => (
            status,
            Json(serde_json::json!({"error": public_error_message(status, ep.message)})),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityTransport {
    Http,
    Nats,
    Redis,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityEventState {
    Received,
    Translating,
    Settled,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityEventResult {
    Translated,
    Unmatched,
    PartiallyTranslated,
    Rejected,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityRejectionReason {
    WorkflowNotFound,
    InputValidation,
    CaptureExtraction,
    TranslationRejected,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityPayloadAvailability {
    Available,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivitySignalVariant {
    Trigger,
    Wakeup,
    Cancel,
    Resume,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivitySignalSourceKind {
    ExternalEvent,
    OperatorCommand,
    Internal,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivitySignalState {
    Minted,
    Dispatching,
    Settled,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivitySignalResult {
    Applied,
    NoEffect,
    PartiallyApplied,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivityEventResponse {
    event_id: Uuid,
    event_code: String,
    received_at: String,
    transport: ActivityTransport,
    workflow_id: Option<Uuid>,
    trigger_name: Option<String>,
    state: ActivityEventState,
    result: Option<ActivityEventResult>,
    rejection_reason: Option<ActivityRejectionReason>,
    idempotency_key: Option<String>,
    payload_availability: ActivityPayloadAvailability,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivitySignalResponse {
    signal_id: Uuid,
    signal_code: String,
    event_id: Option<Uuid>,
    event_code: Option<String>,
    minted_at: String,
    variant: ActivitySignalVariant,
    source_kind: ActivitySignalSourceKind,
    state: ActivitySignalState,
    result: Option<ActivitySignalResult>,
    expected_effect_count: Option<i64>,
    applied_effect_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivitySignalRefResponse {
    signal_id: Uuid,
    signal_code: String,
    state: ActivitySignalState,
    result: Option<ActivitySignalResult>,
    variant: ActivitySignalVariant,
    source_kind: ActivitySignalSourceKind,
    expected_effect_count: Option<i64>,
    applied_effect_count: i64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityEffectKind {
    Trigger,
    GateOutcome,
    Cancel,
    ReplayTrigger,
    ReplayResume,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
enum ActivityEffectTargetKind {
    Workflow,
    WorkflowInstance,
    Edge,
    ByTag,
    ReplayRun,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivityEffectResponse {
    kind: ActivityEffectKind,
    target: Option<String>,
    target_kind: Option<ActivityEffectTargetKind>,
    target_id: Option<Uuid>,
    workflow_instance_id: Option<Uuid>,
    workflow_instance_code: Option<String>,
    workflow_id: Option<Uuid>,
    edge_id: Option<Uuid>,
    server_event_id: Option<Uuid>,
    server_event_code: Option<String>,
    server_event_occurred_at: Option<String>,
    authoritative_evidence_count: Option<i64>,
    observed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivityEventDetailResponse {
    event: ActivityEventResponse,
    signals: Vec<ActivitySignalRefResponse>,
    payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivitySignalDetailResponse {
    signal: ActivitySignalResponse,
    effects: Vec<ActivityEffectResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivityEventsPageResponse {
    items: Vec<ActivityEventResponse>,
    matching_count: i64,
    next_cursor: Option<String>,
    history_started_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
struct ActivitySignalsPageResponse {
    items: Vec<ActivitySignalResponse>,
    matching_count: i64,
    next_cursor: Option<String>,
    history_started_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct ActivityEventPageQuery {
    cursor: Option<String>,
    occurred_after: Option<DateTime<Utc>>,
    occurred_before: Option<DateTime<Utc>>,
    #[serde(default)]
    state: Vec<ActivityEventState>,
    #[serde(default)]
    result: Vec<ActivityEventResult>,
    #[serde(default)]
    transport: Vec<ActivityTransport>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct ActivitySignalPageQuery {
    cursor: Option<String>,
    occurred_after: Option<DateTime<Utc>>,
    occurred_before: Option<DateTime<Utc>>,
    #[serde(default)]
    state: Vec<ActivitySignalState>,
    #[serde(default)]
    result: Vec<ActivitySignalResult>,
    #[serde(default)]
    variant: Vec<ActivitySignalVariant>,
    #[serde(default)]
    source_kind: Vec<ActivitySignalSourceKind>,
}

fn invalid_activity_query() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({"error": "invalid activity query"})),
    )
        .into_response()
}

fn decode_form_component(value: &str) -> Option<String> {
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }

    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' => {
                let high = nibble(*bytes.get(index + 1)?)?;
                let low = nibble(*bytes.get(index + 2)?)?;
                decoded.push((high << 4) | low);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).ok()
}

fn activity_query_pairs(raw: Option<String>) -> Result<Vec<(String, String)>, Response> {
    raw.unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            Some((decode_form_component(key)?, decode_form_component(value)?))
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(invalid_activity_query)
}

fn set_activity_query_value<T>(slot: &mut Option<T>, value: T) -> Result<(), Response> {
    if slot.is_some() {
        return Err(invalid_activity_query());
    }
    *slot = Some(value);
    Ok(())
}

fn parse_activity_time(value: &str) -> Result<DateTime<Utc>, Response> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| invalid_activity_query())
}

fn parse_activity_event_query(raw: Option<String>) -> Result<ActivityEventPageQuery, Response> {
    let mut query = ActivityEventPageQuery::default();
    for (key, value) in activity_query_pairs(raw)? {
        match key.as_str() {
            "cursor" => set_activity_query_value(&mut query.cursor, value)?,
            "occurred_after" => {
                set_activity_query_value(&mut query.occurred_after, parse_activity_time(&value)?)?
            }
            "occurred_before" => {
                set_activity_query_value(&mut query.occurred_before, parse_activity_time(&value)?)?
            }
            "state" => query.state.push(match value.as_str() {
                "Received" => ActivityEventState::Received,
                "Translating" => ActivityEventState::Translating,
                "Settled" => ActivityEventState::Settled,
                _ => return Err(invalid_activity_query()),
            }),
            "result" => query.result.push(match value.as_str() {
                "Translated" => ActivityEventResult::Translated,
                "Unmatched" => ActivityEventResult::Unmatched,
                "PartiallyTranslated" => ActivityEventResult::PartiallyTranslated,
                "Rejected" => ActivityEventResult::Rejected,
                _ => return Err(invalid_activity_query()),
            }),
            "transport" => query.transport.push(match value.as_str() {
                "Http" => ActivityTransport::Http,
                "Nats" => ActivityTransport::Nats,
                "Redis" => ActivityTransport::Redis,
                _ => return Err(invalid_activity_query()),
            }),
            _ => {}
        }
    }
    Ok(query)
}

fn parse_activity_signal_query(raw: Option<String>) -> Result<ActivitySignalPageQuery, Response> {
    let mut query = ActivitySignalPageQuery::default();
    for (key, value) in activity_query_pairs(raw)? {
        match key.as_str() {
            "cursor" => set_activity_query_value(&mut query.cursor, value)?,
            "occurred_after" => {
                set_activity_query_value(&mut query.occurred_after, parse_activity_time(&value)?)?
            }
            "occurred_before" => {
                set_activity_query_value(&mut query.occurred_before, parse_activity_time(&value)?)?
            }
            "state" => query.state.push(match value.as_str() {
                "Minted" => ActivitySignalState::Minted,
                "Dispatching" => ActivitySignalState::Dispatching,
                "Settled" => ActivitySignalState::Settled,
                _ => return Err(invalid_activity_query()),
            }),
            "result" => query.result.push(match value.as_str() {
                "Applied" => ActivitySignalResult::Applied,
                "NoEffect" => ActivitySignalResult::NoEffect,
                "PartiallyApplied" => ActivitySignalResult::PartiallyApplied,
                "Failed" => ActivitySignalResult::Failed,
                _ => return Err(invalid_activity_query()),
            }),
            "variant" => query.variant.push(match value.as_str() {
                "Trigger" => ActivitySignalVariant::Trigger,
                "Wakeup" => ActivitySignalVariant::Wakeup,
                "Cancel" => ActivitySignalVariant::Cancel,
                "Resume" => ActivitySignalVariant::Resume,
                _ => return Err(invalid_activity_query()),
            }),
            "source_kind" => query.source_kind.push(match value.as_str() {
                "ExternalEvent" => ActivitySignalSourceKind::ExternalEvent,
                "OperatorCommand" => ActivitySignalSourceKind::OperatorCommand,
                "Internal" => ActivitySignalSourceKind::Internal,
                _ => return Err(invalid_activity_query()),
            }),
            _ => {}
        }
    }
    Ok(query)
}

#[derive(Debug, Serialize, Deserialize)]
struct ActivityCursor {
    high_water: i64,
    before: i64,
    filter: String,
}

const ACTIVITY_PAGE_SIZE: i64 = 200;

fn decode_activity_cursor(
    cursor: Option<&str>,
    expected_filter: &str,
) -> Result<(Option<i64>, Option<i64>), Response> {
    let Some(cursor) = cursor else {
        return Ok((None, None));
    };
    let bytes = hex::decode(cursor).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid activity cursor"})),
        )
            .into_response()
    })?;
    let cursor: ActivityCursor = serde_json::from_slice(&bytes).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid activity cursor"})),
        )
            .into_response()
    })?;
    if cursor.high_water < 1 || cursor.before < 1 || cursor.filter != expected_filter {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "activity cursor does not match filters"})),
        )
            .into_response());
    }
    Ok((Some(cursor.high_water), Some(cursor.before)))
}

fn encode_activity_cursor(
    high_water: Option<i64>,
    last_seq: Option<i64>,
    has_more: bool,
    filter: &str,
) -> Option<String> {
    if !has_more {
        return None;
    }
    let cursor = ActivityCursor {
        high_water: high_water?,
        before: last_seq?,
        filter: filter.to_owned(),
    };
    serde_json::to_vec(&cursor).ok().map(hex::encode)
}

fn activity_event_response(
    row: &tickr_migrations::activity_repository::ActivityEventRecord,
) -> Option<ActivityEventResponse> {
    Some(ActivityEventResponse {
        event_id: row.event_id,
        event_code: typed_code("EV", row.event_id),
        received_at: row.received_at.to_rfc3339(),
        transport: match row.transport.as_str() {
            "Http" => ActivityTransport::Http,
            "Nats" => ActivityTransport::Nats,
            "Redis" => ActivityTransport::Redis,
            _ => return None,
        },
        workflow_id: row.workflow_id,
        trigger_name: row.trigger_name.clone(),
        state: match row.state.as_str() {
            "Received" => ActivityEventState::Received,
            "Translating" => ActivityEventState::Translating,
            "Settled" => ActivityEventState::Settled,
            _ => return None,
        },
        result: match row.result.as_deref() {
            None => None,
            Some("Translated") => Some(ActivityEventResult::Translated),
            Some("Unmatched") => Some(ActivityEventResult::Unmatched),
            Some("PartiallyTranslated") => Some(ActivityEventResult::PartiallyTranslated),
            Some("Rejected") => Some(ActivityEventResult::Rejected),
            Some(_) => return None,
        },
        rejection_reason: match row.rejection_reason.as_deref() {
            None => None,
            Some("WorkflowNotFound") => Some(ActivityRejectionReason::WorkflowNotFound),
            Some("InputValidation") => Some(ActivityRejectionReason::InputValidation),
            Some("CaptureExtraction") => Some(ActivityRejectionReason::CaptureExtraction),
            Some("TranslationRejected") => Some(ActivityRejectionReason::TranslationRejected),
            Some(_) => return None,
        },
        idempotency_key: row.idempotency_key.clone(),
        payload_availability: match row.payload_availability.as_str() {
            "Available" => ActivityPayloadAvailability::Available,
            "Unavailable" => ActivityPayloadAvailability::Unavailable,
            _ => return None,
        },
    })
}

fn activity_signal_response(
    row: &tickr_migrations::activity_repository::ActivitySignalRecord,
) -> Option<ActivitySignalResponse> {
    Some(ActivitySignalResponse {
        signal_id: row.signal_id,
        signal_code: typed_code("SG", row.signal_id),
        event_id: row.event_id,
        event_code: row.event_id.map(|id| typed_code("EV", id)),
        minted_at: row.minted_at.to_rfc3339(),
        variant: match row.variant.as_str() {
            "Trigger" => ActivitySignalVariant::Trigger,
            "Wakeup" => ActivitySignalVariant::Wakeup,
            "Cancel" => ActivitySignalVariant::Cancel,
            "Resume" => ActivitySignalVariant::Resume,
            _ => return None,
        },
        source_kind: match row.source_kind.as_str() {
            "ExternalEvent" => ActivitySignalSourceKind::ExternalEvent,
            "OperatorCommand" => ActivitySignalSourceKind::OperatorCommand,
            "Internal" => ActivitySignalSourceKind::Internal,
            _ => return None,
        },
        state: match row.state.as_str() {
            "Minted" => ActivitySignalState::Minted,
            "Dispatching" => ActivitySignalState::Dispatching,
            "Settled" => ActivitySignalState::Settled,
            _ => return None,
        },
        result: match row.result.as_deref() {
            None => None,
            Some("Applied") => Some(ActivitySignalResult::Applied),
            Some("NoEffect") => Some(ActivitySignalResult::NoEffect),
            Some("PartiallyApplied") => Some(ActivitySignalResult::PartiallyApplied),
            Some("Failed") => Some(ActivitySignalResult::Failed),
            Some(_) => return None,
        },
        expected_effect_count: row.expected_effect_count,
        applied_effect_count: row.applied_effect_count,
    })
}

fn activity_projection_error() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({"error": "activity history unavailable"})),
    )
        .into_response()
}

fn activity_event_filter(
    query: &ActivityEventPageQuery,
) -> tickr_migrations::activity_repository::ActivityEventFilter {
    let mut states = query
        .state
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    let mut results = query
        .result
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    let mut transports = query
        .transport
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    states.sort();
    states.dedup();
    results.sort();
    results.dedup();
    transports.sort();
    transports.dedup();
    tickr_migrations::activity_repository::ActivityEventFilter {
        occurred_after: query.occurred_after,
        occurred_before: query.occurred_before,
        states,
        results,
        transports,
    }
}

fn activity_signal_filter(
    query: &ActivitySignalPageQuery,
) -> tickr_migrations::activity_repository::ActivitySignalFilter {
    let mut states = query
        .state
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    let mut results = query
        .result
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    let mut variants = query
        .variant
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    let mut source_kinds = query
        .source_kind
        .iter()
        .map(|value| format!("{value:?}"))
        .collect::<Vec<_>>();
    states.sort();
    states.dedup();
    results.sort();
    results.dedup();
    variants.sort();
    variants.dedup();
    source_kinds.sort();
    source_kinds.dedup();
    tickr_migrations::activity_repository::ActivitySignalFilter {
        occurred_after: query.occurred_after,
        occurred_before: query.occurred_before,
        states,
        results,
        variants,
        source_kinds,
    }
}

#[utoipa::path(summary = "List Activity Events", description = "Public HTTP operation.", get, path = "/api/activity/events", params(ActivityEventPageQuery), responses((status = 200, body = ActivityEventsPageResponse), (status = 400), (status = 500)))]
async fn list_activity_events_handler(
    RawQuery(raw_query): RawQuery,
    State(state): State<Arc<AppState>>,
) -> Response {
    let query = match parse_activity_event_query(raw_query) {
        Ok(query) => query,
        Err(response) => return response,
    };
    let filter = activity_event_filter(&query);
    let filter_fingerprint = format!("{filter:?}");
    let (high_water, before) =
        match decode_activity_cursor(query.cursor.as_deref(), &filter_fingerprint) {
            Ok(cursor) => cursor,
            Err(response) => return response,
        };
    match state
        .repositories
        .activity_events_page_filtered(&filter, high_water, before, ACTIVITY_PAGE_SIZE + 1)
        .await
    {
        Ok(mut page) => {
            let has_more = page.items.len() > ACTIVITY_PAGE_SIZE as usize;
            page.items.truncate(ACTIVITY_PAGE_SIZE as usize);
            let last_seq = page.items.last().map(|row| row.seq);
            let Some(items) = page
                .items
                .iter()
                .map(activity_event_response)
                .collect::<Option<Vec<_>>>()
            else {
                return activity_projection_error();
            };
            Json(ActivityEventsPageResponse {
                items,
                matching_count: page.matching_count,
                next_cursor: encode_activity_cursor(
                    page.high_water,
                    last_seq,
                    has_more,
                    &filter_fingerprint,
                ),
                history_started_at: page.history_started_at.to_rfc3339(),
            })
            .into_response()
        }
        Err(error) => {
            eprintln!("list_activity_events_handler: {error}");
            activity_projection_error()
        }
    }
}

#[utoipa::path(summary = "Get Activity Event", description = "Public HTTP operation.", get, path = "/api/activity/events/{event_id}", responses((status = 200, body = ActivityEventDetailResponse), (status = 400), (status = 404), (status = 500)))]
async fn get_activity_event_handler(
    Path(event_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let event_id = match Uuid::parse_str(&event_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid activity event id"})),
            )
                .into_response()
        }
    };
    let event = match state.repositories.activity_event(event_id).await {
        Ok(Some(event)) => event,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            eprintln!("get_activity_event_handler: {error}");
            return activity_projection_error();
        }
    };
    let signals = match state
        .repositories
        .activity_signals_for_event(event_id)
        .await
    {
        Ok(signals) => signals,
        Err(error) => {
            eprintln!("get_activity_event_handler: {error}");
            return activity_projection_error();
        }
    };
    let Some(event) = activity_event_response(&event) else {
        return activity_projection_error();
    };
    let Some(signals) = signals
        .iter()
        .map(|row| {
            activity_signal_response(row).map(|signal| ActivitySignalRefResponse {
                signal_id: signal.signal_id,
                signal_code: signal.signal_code,
                variant: signal.variant,
                source_kind: signal.source_kind,
                state: signal.state,
                result: signal.result,
                expected_effect_count: signal.expected_effect_count,
                applied_effect_count: signal.applied_effect_count,
            })
        })
        .collect::<Option<Vec<_>>>()
    else {
        return activity_projection_error();
    };
    Json(ActivityEventDetailResponse {
        event,
        signals,
        payload: None,
    })
    .into_response()
}

#[utoipa::path(summary = "List Activity Signals", description = "Public HTTP operation.", get, path = "/api/activity/signals", params(ActivitySignalPageQuery), responses((status = 200, body = ActivitySignalsPageResponse), (status = 400), (status = 500)))]
async fn list_activity_signals_handler(
    RawQuery(raw_query): RawQuery,
    State(state): State<Arc<AppState>>,
) -> Response {
    let query = match parse_activity_signal_query(raw_query) {
        Ok(query) => query,
        Err(response) => return response,
    };
    let filter = activity_signal_filter(&query);
    let filter_fingerprint = format!("{filter:?}");
    let (high_water, before) =
        match decode_activity_cursor(query.cursor.as_deref(), &filter_fingerprint) {
            Ok(cursor) => cursor,
            Err(response) => return response,
        };
    match state
        .repositories
        .activity_signals_page_filtered(&filter, high_water, before, ACTIVITY_PAGE_SIZE + 1)
        .await
    {
        Ok(mut page) => {
            let has_more = page.items.len() > ACTIVITY_PAGE_SIZE as usize;
            page.items.truncate(ACTIVITY_PAGE_SIZE as usize);
            let last_seq = page.items.last().map(|row| row.seq);
            let Some(items) = page
                .items
                .iter()
                .map(activity_signal_response)
                .collect::<Option<Vec<_>>>()
            else {
                return activity_projection_error();
            };
            Json(ActivitySignalsPageResponse {
                items,
                matching_count: page.matching_count,
                next_cursor: encode_activity_cursor(
                    page.high_water,
                    last_seq,
                    has_more,
                    &filter_fingerprint,
                ),
                history_started_at: page.history_started_at.to_rfc3339(),
            })
            .into_response()
        }
        Err(error) => {
            eprintln!("list_activity_signals_handler: {error}");
            activity_projection_error()
        }
    }
}

#[utoipa::path(summary = "Get Activity Signal", description = "Public HTTP operation.", get, path = "/api/activity/signals/{signal_id}", responses((status = 200, body = ActivitySignalDetailResponse), (status = 400), (status = 404), (status = 500)))]
async fn get_activity_signal_handler(
    Path(signal_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let signal_id = match Uuid::parse_str(&signal_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid activity signal id"})),
            )
                .into_response()
        }
    };
    let signal = match state.repositories.activity_signal(signal_id).await {
        Ok(Some(signal)) => signal,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            eprintln!("get_activity_signal_handler: {error}");
            return activity_projection_error();
        }
    };
    let effects = match state.repositories.activity_effects(signal_id).await {
        Ok(effects) => effects,
        Err(error) => {
            eprintln!("get_activity_signal_handler: {error}");
            return activity_projection_error();
        }
    };
    let Some(signal) = activity_signal_response(&signal) else {
        return activity_projection_error();
    };
    let Some(effects) = effects
        .into_iter()
        .map(|effect| {
            let kind = match effect.kind.as_str() {
                "Trigger" => ActivityEffectKind::Trigger,
                "GateOutcome" => ActivityEffectKind::GateOutcome,
                "Cancel" => ActivityEffectKind::Cancel,
                "ReplayTrigger" => ActivityEffectKind::ReplayTrigger,
                "ReplayResume" => ActivityEffectKind::ReplayResume,
                _ => return None,
            };
            let target_kind = match effect.target_kind.as_deref() {
                None => None,
                Some("Workflow") => Some(ActivityEffectTargetKind::Workflow),
                Some("WorkflowInstance") => Some(ActivityEffectTargetKind::WorkflowInstance),
                Some("Edge") => Some(ActivityEffectTargetKind::Edge),
                Some("ByTag") => Some(ActivityEffectTargetKind::ByTag),
                Some("ReplayRun") => Some(ActivityEffectTargetKind::ReplayRun),
                Some(_) => return None,
            };
            let target = match (effect.target_kind.as_deref(), effect.target_id) {
                (Some(kind), Some(id)) => Some(format!("{kind}:{id}")),
                (Some(kind), None) => Some(kind.to_owned()),
                (None, Some(id)) => Some(id.to_string()),
                (None, None) => None,
            };
            Some(ActivityEffectResponse {
                kind,
                target,
                target_kind,
                target_id: effect.target_id,
                workflow_instance_id: effect.workflow_instance_id,
                workflow_instance_code: effect.workflow_instance_id.map(|id| typed_code("WI", id)),
                workflow_id: effect.workflow_id,
                edge_id: effect.edge_id,
                server_event_id: effect.server_event_id,
                server_event_code: effect.server_event_id.map(|id| typed_code("SE", id)),
                server_event_occurred_at: effect.server_event_occurred_at.map(|at| at.to_rfc3339()),
                authoritative_evidence_count: effect.authoritative_evidence_count,
                observed_at: effect.observed_at.to_rfc3339(),
            })
        })
        .collect::<Option<Vec<_>>>()
    else {
        return activity_projection_error();
    };
    Json(ActivitySignalDetailResponse { signal, effects }).into_response()
}

/// Complete-history Event query. Repeated enum parameters use OpenAPI form
/// arrays (`category=Workflow&category=Task`); exact identifiers remain UUIDs.
#[derive(Debug, Deserialize, ToSchema, IntoParams)]
#[into_params(parameter_in = Query)]
struct EventsQuery {
    occurred_after: Option<String>,
    occurred_before: Option<String>,
    category: Option<Vec<super::dto::EventCategory>>,
    event_type: Option<Vec<super::dto::EventType>>,
    attention: Option<Vec<super::dto::EventAttention>>,
    workflow_id: Option<String>,
    workflow_instance_id: Option<String>,
    task_instance_id: Option<String>,
    edge_id: Option<String>,
    signal_id: Option<String>,
    patch_id: Option<String>,
    cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct EventCursorEnvelope {
    version: u8,
    filter_fingerprint: u64,
    snapshot_high_water: i64,
    boundary: i64,
    direction: EventCursorDirection,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum EventCursorDirection {
    Older,
    Newer,
}

struct ParsedEventsQuery {
    filter: tickr_migrations::event_repository::EventHistoryFilter,
    cursor: Option<String>,
}

fn invalid_events_query(detail: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({"error": format!("invalid events query: {detail}")})),
    )
        .into_response()
}

fn decode_query_component(value: &str) -> Result<String, &'static str> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let pair = std::str::from_utf8(&bytes[index + 1..index + 3])
                    .map_err(|_| "invalid percent encoding")?;
                decoded.push(u8::from_str_radix(pair, 16).map_err(|_| "invalid percent encoding")?);
                index += 3;
            }
            b'%' => return Err("invalid percent encoding"),
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| "query is not UTF-8")
}

fn parse_event_category(
    value: &str,
) -> Result<tickr_migrations::event_repository::EventCategory, &'static str> {
    match value {
        "Workflow" => Ok(tickr_migrations::event_repository::EventCategory::Workflow),
        "Task" => Ok(tickr_migrations::event_repository::EventCategory::Task),
        "Gate" => Ok(tickr_migrations::event_repository::EventCategory::Gate),
        "Loop" => Ok(tickr_migrations::event_repository::EventCategory::Loop),
        _ => Err("unknown category"),
    }
}

fn parse_event_attention(
    value: &str,
) -> Result<tickr_migrations::event_repository::EventAttention, &'static str> {
    match value {
        "Success" => Ok(tickr_migrations::event_repository::EventAttention::Success),
        "Failure" => Ok(tickr_migrations::event_repository::EventAttention::Failure),
        "Cancellation" => Ok(tickr_migrations::event_repository::EventAttention::Cancellation),
        "Waiting" => Ok(tickr_migrations::event_repository::EventAttention::Waiting),
        _ => Err("unknown attention"),
    }
}

fn parse_event_type(value: &str) -> Result<&'static str, &'static str> {
    use super::dto::EventType;
    let value = match value {
        "CreateWorkflowInstance" => EventType::CreateWorkflowInstance,
        "CancelWorkflowInstance" => EventType::CancelWorkflowInstance,
        "WorkflowSubmitted" => EventType::WorkflowSubmitted,
        "WorkflowActive" => EventType::WorkflowActive,
        "WorkflowInactive" => EventType::WorkflowInactive,
        "WorkflowInstanceCreated" => EventType::WorkflowInstanceCreated,
        "WorkflowTriggered" => EventType::WorkflowTriggered,
        "WorkflowCompleted" => EventType::WorkflowCompleted,
        "WorkflowFailed" => EventType::WorkflowFailed,
        "WorkflowCancelled" => EventType::WorkflowCancelled,
        "WorkflowInstancePatched" => EventType::WorkflowInstancePatched,
        "TaskInstanceCreated" => EventType::TaskInstanceCreated,
        "TaskQueued" => EventType::TaskQueued,
        "TaskDelivered" => EventType::TaskDelivered,
        "TaskAssigned" => EventType::TaskAssigned,
        "TaskStarted" => EventType::TaskStarted,
        "TaskCompleted" => EventType::TaskCompleted,
        "TaskFailed" => EventType::TaskFailed,
        "TaskParked" => EventType::TaskParked,
        "TaskCancelled" => EventType::TaskCancelled,
        "GateDispatched" => EventType::GateDispatched,
        "GateOutcome" => EventType::GateOutcome,
        "GateTimeoutFired" => EventType::GateTimeoutFired,
        "LoopActivated" => EventType::LoopActivated,
        "LoopIterationAdvanced" => EventType::LoopIterationAdvanced,
        "LoopEntryCoalesced" => EventType::LoopEntryCoalesced,
        "LoopSucceeded" => EventType::LoopSucceeded,
        "LoopFailed" => EventType::LoopFailed,
        "LoopExhausted" => EventType::LoopExhausted,
        "LoopCancelled" => EventType::LoopCancelled,
        "LoopControlIgnored" => EventType::LoopControlIgnored,
        _ => return Err("unknown event_type"),
    };
    Ok(value.as_str())
}

fn parse_query_uuid(value: &str, field: &'static str) -> Result<Uuid, String> {
    Uuid::parse_str(value).map_err(|_| format!("{field} must be a UUID"))
}

fn parse_events_query(raw: Option<&str>) -> Result<ParsedEventsQuery, String> {
    let mut filter = tickr_migrations::event_repository::EventHistoryFilter::default();
    let mut cursor = None;
    for pair in raw
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
    {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode_query_component(raw_key).map_err(str::to_owned)?;
        let value = decode_query_component(raw_value).map_err(str::to_owned)?;
        let repeated = value.split(',').filter(|value| !value.is_empty());
        match key.as_str() {
            "occurred_after" => {
                filter.occurred_after = Some(
                    DateTime::parse_from_rfc3339(&value)
                        .map_err(|_| "occurred_after must be RFC3339".to_owned())?
                        .with_timezone(&Utc),
                );
            }
            "occurred_before" => {
                filter.occurred_before = Some(
                    DateTime::parse_from_rfc3339(&value)
                        .map_err(|_| "occurred_before must be RFC3339".to_owned())?
                        .with_timezone(&Utc),
                );
            }
            "category" => {
                for value in repeated {
                    filter
                        .categories
                        .push(parse_event_category(value).map_err(str::to_owned)?);
                }
            }
            "event_type" => {
                for value in repeated {
                    filter
                        .event_types
                        .push(parse_event_type(value).map_err(str::to_owned)?.to_owned());
                }
            }
            "attention" => {
                for value in repeated {
                    filter
                        .attention
                        .push(parse_event_attention(value).map_err(str::to_owned)?);
                }
            }
            "workflow_id" => {
                filter.workflow_id = Some(parse_query_uuid(&value, "workflow_id")?);
            }
            "workflow_instance_id" => {
                filter.workflow_instance_id =
                    Some(parse_query_uuid(&value, "workflow_instance_id")?);
            }
            "task_instance_id" => {
                filter.task_instance_id = Some(parse_query_uuid(&value, "task_instance_id")?);
            }
            "edge_id" => filter.edge_id = Some(parse_query_uuid(&value, "edge_id")?),
            "signal_id" => filter.signal_id = Some(parse_query_uuid(&value, "signal_id")?),
            "patch_id" => filter.patch_id = Some(parse_query_uuid(&value, "patch_id")?),
            "cursor" => {
                if cursor.replace(value).is_some() {
                    return Err("cursor may appear only once".to_owned());
                }
            }
            _ => {}
        }
    }
    filter.categories.sort_unstable();
    filter.categories.dedup();
    filter.event_types.sort();
    filter.event_types.dedup();
    filter.attention.sort_unstable();
    filter.attention.dedup();
    Ok(ParsedEventsQuery { filter, cursor })
}

fn event_filter_fingerprint(
    filter: &tickr_migrations::event_repository::EventHistoryFilter,
) -> u64 {
    let canonical = serde_json::json!({
        "occurred_after": filter.occurred_after.map(|value| value.to_rfc3339()),
        "occurred_before": filter.occurred_before.map(|value| value.to_rfc3339()),
        "category": filter.categories.iter().map(|value| match value {
            tickr_migrations::event_repository::EventCategory::Workflow => "Workflow",
            tickr_migrations::event_repository::EventCategory::Task => "Task",
            tickr_migrations::event_repository::EventCategory::Gate => "Gate",
            tickr_migrations::event_repository::EventCategory::Loop => "Loop",
        }).collect::<Vec<_>>(),
        "event_type": filter.event_types,
        "attention": filter.attention.iter().map(|value| match value {
            tickr_migrations::event_repository::EventAttention::Success => "Success",
            tickr_migrations::event_repository::EventAttention::Failure => "Failure",
            tickr_migrations::event_repository::EventAttention::Cancellation => "Cancellation",
            tickr_migrations::event_repository::EventAttention::Waiting => "Waiting",
        }).collect::<Vec<_>>(),
        "workflow_id": filter.workflow_id,
        "workflow_instance_id": filter.workflow_instance_id,
        "task_instance_id": filter.task_instance_id,
        "edge_id": filter.edge_id,
        "signal_id": filter.signal_id,
        "patch_id": filter.patch_id,
    });
    fnv1a64(&serde_json::to_vec(&canonical).expect("Event filter serializes"))
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

fn encode_event_cursor(
    fingerprint: u64,
    snapshot_high_water: i64,
    boundary: i64,
    direction: EventCursorDirection,
) -> String {
    let envelope = EventCursorEnvelope {
        version: 1,
        filter_fingerprint: fingerprint,
        snapshot_high_water,
        boundary,
        direction,
    };
    let body = serde_json::to_vec(&envelope).expect("Event cursor serializes");
    let checksum = fnv1a64(&[b"tickr-event-cursor-v1:", body.as_slice()].concat());
    format!("ev1.{}.{checksum:016x}", hex::encode(body))
}

fn decode_event_cursor(
    value: &str,
    fingerprint: u64,
) -> Result<tickr_migrations::event_repository::EventPageCursor, String> {
    let mut parts = value.split('.');
    if parts.next() != Some("ev1") {
        return Err("cursor version is unsupported".to_owned());
    }
    let encoded = parts
        .next()
        .ok_or_else(|| "cursor is malformed".to_owned())?;
    let checksum = parts
        .next()
        .and_then(|value| u64::from_str_radix(value, 16).ok())
        .ok_or_else(|| "cursor is malformed".to_owned())?;
    if parts.next().is_some() {
        return Err("cursor is malformed".to_owned());
    }
    let body = hex::decode(encoded).map_err(|_| "cursor is malformed".to_owned())?;
    if fnv1a64(&[b"tickr-event-cursor-v1:", body.as_slice()].concat()) != checksum {
        return Err("cursor failed integrity validation".to_owned());
    }
    let envelope: EventCursorEnvelope =
        serde_json::from_slice(&body).map_err(|_| "cursor is malformed".to_owned())?;
    if envelope.version != 1 {
        return Err("cursor version is unsupported".to_owned());
    }
    if envelope.filter_fingerprint != fingerprint {
        return Err("cursor does not match the active filters".to_owned());
    }
    if envelope.boundary <= 0 || envelope.snapshot_high_water < envelope.boundary {
        return Err("cursor boundary is invalid".to_owned());
    }
    Ok(tickr_migrations::event_repository::EventPageCursor {
        snapshot_high_water: envelope.snapshot_high_water,
        boundary: envelope.boundary,
        direction: match envelope.direction {
            EventCursorDirection::Older => {
                tickr_migrations::event_repository::EventPageDirection::Older
            }
            EventCursorDirection::Newer => {
                tickr_migrations::event_repository::EventPageDirection::Newer
            }
        },
    })
}

async fn event_history_response(
    state: &AppState,
    parsed: ParsedEventsQuery,
    operation: &'static str,
) -> Response {
    let fingerprint = event_filter_fingerprint(&parsed.filter);
    let cursor = match parsed.cursor.as_deref() {
        Some(value) => match decode_event_cursor(value, fingerprint) {
            Ok(cursor) => Some(cursor),
            Err(error) => return invalid_events_query(&error),
        },
        None => None,
    };
    match state
        .repositories
        .event_history_page(&parsed.filter, cursor)
        .await
    {
        Ok(page) => {
            let older_cursor = page.has_older.then(|| {
                encode_event_cursor(
                    fingerprint,
                    page.snapshot_high_water,
                    page.rows.last().expect("older page has rows").seq,
                    EventCursorDirection::Older,
                )
            });
            let newer_cursor = page.has_newer.then(|| {
                encode_event_cursor(
                    fingerprint,
                    page.snapshot_high_water,
                    page.rows.first().expect("newer page has rows").seq,
                    EventCursorDirection::Newer,
                )
            });
            let at_live_head = newer_cursor.is_none();
            let rows = match project_event_rows_with_activity(
                page.rows,
                state.repositories.as_ref(),
            )
            .await
            {
                Ok(rows) => rows,
                Err(error) => {
                    eprintln!("{operation}: Event normalization failed: {error}");
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({"error": "events projection unavailable"})),
                    )
                        .into_response();
                }
            };
            (
                StatusCode::OK,
                Json(super::dto::EventPageResponse {
                    items: rows,
                    matching_count: page.matching_count,
                    snapshot_high_water: page.snapshot_high_water,
                    older_cursor,
                    newer_cursor,
                    at_live_head,
                }),
            )
                .into_response()
        }
        Err(error) => {
            eprintln!("{operation}: projection read failed: {error}");
            let status =
                if error.kind() == tickr_migrations::backend::RepositoryErrorKind::Unavailable {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                };
            (
                status,
                Json(serde_json::json!({"error": "events projection unavailable"})),
            )
                .into_response()
        }
    }
}

/// Handler for the Tenant's newest matching Event snapshot and opaque
/// bidirectional history cursors.
#[utoipa::path(summary = "List Event history", description = "Returns a fixed 200-row snapshot page. Repeated filter values are ORed within a dimension and dimensions are ANDed.", get, path = "/api/events", params(EventsQuery), responses((status = 200, body = super::dto::EventPageResponse), (status = 400), (status = 503), (status = 500)))]
async fn list_events_handler(
    RawQuery(raw): RawQuery,
    State(state): State<Arc<AppState>>,
) -> Response {
    let parsed = match parse_events_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(error) => return invalid_events_query(&error),
    };
    event_history_response(&state, parsed, "list_events_handler").await
}

/// Project repository Event rows into the shared Event wire shape.
async fn project_event_rows(
    rows: Vec<tickr_migrations::event_repository::EventProjectionRow>,
    repositories: &tickr_migrations::backend::ReadOnlyRepositoryBundle,
) -> Result<Vec<super::dto::EventResponse>> {
    let mut normalized = super::event_enrichment::normalized_rows(&rows)?;
    let (workflow_instance_ids, task_instance_ids) =
        super::event_enrichment::decoration_ids(&normalized);
    let decorations = repositories
        .event_decorations(&workflow_instance_ids, &task_instance_ids)
        .await?;
    super::event_enrichment::enrich_events(&mut normalized, &decorations);
    Ok(project_normalized_event_rows(rows, normalized))
}

fn project_normalized_event_rows(
    rows: Vec<tickr_migrations::event_repository::EventProjectionRow>,
    normalized: Vec<super::event_normalization::NormalizedEvent>,
) -> Vec<super::dto::EventResponse> {
    rows.into_iter()
        .zip(normalized)
        .map(|(r, normalized)| super::dto::EventResponse {
            seq: r.seq,
            id: r.id.to_string(),
            server_event_code: typed_code("SE", r.id),
            ts: r.ts.to_rfc3339(),
            event_type: r.event_type,
            payload: r.payload,
            normalized,
        })
        .collect()
}

async fn project_event_rows_with_activity(
    rows: Vec<tickr_migrations::event_repository::EventProjectionRow>,
    repositories: &tickr_migrations::backend::ReadOnlyRepositoryBundle,
) -> Result<Vec<super::dto::EventResponse>> {
    let mut projected = project_event_rows(rows, repositories).await?;
    let ids = projected
        .iter()
        .filter_map(|row| Uuid::parse_str(&row.id).ok())
        .collect::<Vec<_>>();
    let relations = repositories
        .activity_external_events_for_server_events(&ids)
        .await?
        .into_iter()
        .collect::<HashMap<_, _>>();

    for row in &mut projected {
        let Ok(server_event_id) = Uuid::parse_str(&row.id) else {
            continue;
        };
        let Some(event_id) = relations.get(&server_event_id) else {
            continue;
        };
        row.normalized
            .references
            .push(super::event_normalization::EventReference {
                kind: super::event_normalization::EventEntityKind::ExternalEvent,
                id: *event_id,
                code: Some(typed_code("EV", *event_id)),
                name: None,
                workflow_id: None,
                workflow_instance_id: None,
            });
    }

    Ok(projected)
}

#[utoipa::path(summary = "Get Server Event", description = "Public HTTP operation.", get, path = "/api/events/{server_event_id}", responses((status = 200, body = super::dto::EventResponse), (status = 400), (status = 404), (status = 500)))]
async fn get_event_handler(
    Path(server_event_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let server_event_id = match Uuid::parse_str(&server_event_id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid server event id"})),
            )
                .into_response()
        }
    };
    match state.repositories.event(server_event_id).await {
        Ok(Some(row)) => {
            match project_event_rows_with_activity(vec![row], state.repositories.as_ref()).await {
                Ok(mut rows) => Json(rows.remove(0)).into_response(),
                Err(error) => {
                    eprintln!("get_event_handler: Event projection failed: {error}");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({"error": "events projection unavailable"})),
                    )
                        .into_response()
                }
            }
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            eprintln!("get_event_handler: projection read failed: {error}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "events projection unavailable"})),
            )
                .into_response()
        }
    }
}

#[utoipa::path(summary = "List Workflow-instance Event history", get, path = "/api/workflows/instances/{id}/events", params(EventsQuery), responses((status = 200, body = super::dto::EventPageResponse), (status = 400), (status = 503), (status = 500)))]
async fn list_workflow_instance_events_handler(
    Path(instance_id): Path<String>,
    RawQuery(raw): RawQuery,
    State(state): State<Arc<AppState>>,
) -> Response {
    let id = match Uuid::parse_str(&instance_id) {
        Ok(id) => id,
        Err(_) => return invalid_events_query("invalid workflow instance id"),
    };
    let mut parsed = match parse_events_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(error) => return invalid_events_query(&error),
    };
    parsed.filter.workflow_instance_id = Some(id);
    event_history_response(&state, parsed, "list_workflow_instance_events_handler").await
}

#[utoipa::path(
    summary = "List Task-instance Event history",
    get,
    path = "/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events",
    params(
        EventsQuery,
        ("workflow_instance_id" = Uuid, Path, description = "Workflow instance UUID"),
        ("task_instance_id" = Uuid, Path, description = "Task instance UUID")
    ),
    responses(
        (status = 200, body = super::dto::EventPageResponse),
        (status = 400),
        (status = 503),
        (status = 500)
    )
)]
async fn list_task_instance_events_handler(
    Path((workflow_instance_id, task_instance_id)): Path<(String, String)>,
    RawQuery(raw): RawQuery,
    State(state): State<Arc<AppState>>,
) -> Response {
    let workflow_instance_id = match Uuid::parse_str(&workflow_instance_id) {
        Ok(id) => id,
        Err(_) => return invalid_events_query("invalid workflow instance id"),
    };
    let task_instance_id = match Uuid::parse_str(&task_instance_id) {
        Ok(id) => id,
        Err(_) => return invalid_events_query("invalid task instance id"),
    };
    let mut parsed = match parse_events_query(raw.as_deref()) {
        Ok(parsed) => parsed,
        Err(error) => return invalid_events_query(&error),
    };
    // Parent scope is authoritative: the repository applies both exact identities with AND semantics.
    parsed.filter.workflow_instance_id = Some(workflow_instance_id);
    parsed.filter.task_instance_id = Some(task_instance_id);
    event_history_response(&state, parsed, "list_task_instance_events_handler").await
}
#[utoipa::path(
    summary = "List terminal Workflow runs",
    get,
    path = "/api/runs",
    params(TerminalRunsQuery),
    responses((status = 200, body = TerminalRunsPageResponse), (status = 400), (status = 500))
)]
async fn list_terminal_runs_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<TerminalRunsQuery>,
) -> Response {
    use chrono::{DateTime, Utc};
    use tickr_migrations::archive_repository::TerminalRunFilter;

    let parse_uuid = |value: Option<String>, name: &str| -> Result<Option<Uuid>, Response> {
        value
            .map(|value| {
                Uuid::parse_str(&value).map_err(|_| {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({"error": format!("invalid {name}")})),
                    )
                        .into_response()
                })
            })
            .transpose()
    };
    let parse_time =
        |value: Option<String>, name: &str| -> Result<Option<DateTime<Utc>>, Response> {
            value
                .map(|value| {
                    DateTime::parse_from_rfc3339(&value)
                        .map(|time| time.with_timezone(&Utc))
                        .map_err(|_| {
                            (
                                StatusCode::BAD_REQUEST,
                                Json(serde_json::json!({"error": format!("invalid {name}")})),
                            )
                                .into_response()
                        })
                })
                .transpose()
        };

    let workflow_id = match parse_uuid(query.workflow_id, "workflow id") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let cursor = match parse_uuid(query.cursor, "terminal run cursor") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let scheduled_from = match parse_time(query.scheduled_from, "scheduled_from") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let scheduled_to = match parse_time(query.scheduled_to, "scheduled_to") {
        Ok(value) => value,
        Err(response) => return response,
    };
    if query
        .state
        .as_deref()
        .is_some_and(|state| !matches!(state, "Completed" | "Failed" | "Cancelled"))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "state must be Completed, Failed, or Cancelled"})),
        )
            .into_response();
    }
    if scheduled_from
        .zip(scheduled_to)
        .is_some_and(|(from, to)| from > to)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "scheduled_from must not exceed scheduled_to"})),
        )
            .into_response();
    }
    let limit = query.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "terminal run limit must be 1..=100"})),
        )
            .into_response();
    }

    match state
        .repositories
        .terminal_runs(TerminalRunFilter {
            workflow_id,
            state: query.state,
            scheduled_from,
            scheduled_to,
            cursor,
            limit,
        })
        .await
    {
        Ok(page) => {
            let items = page
                .records
                .into_iter()
                .map(|record| TerminalRunResponse {
                    workflow_instance_code: typed_code_str("WI", &record.instance.id),
                    id: record.instance.id,
                    workflow_id: record.instance.workflow_id,
                    workflow_version: record.instance.workflow_version,
                    name: record.instance.name,
                    state: record.instance.state,
                    scheduled_at: record.instance.scheduled_at,
                    archived_at: record.archived_at.to_rfc3339(),
                    task_count: record.instance.task_count as usize,
                })
                .collect();
            (
                StatusCode::OK,
                Json(TerminalRunsPageResponse {
                    items,
                    next_cursor: page.next_cursor.map(|cursor| cursor.to_string()),
                }),
            )
                .into_response()
        }
        Err(error) => {
            eprintln!("list_terminal_runs_handler: archive read failed: {error}");
            internal_error("list terminal runs")
        }
    }
}

#[utoipa::path(
    summary = "List tenant-scoped Compaction quarantine records",
    get,
    path = "/api/compaction/quarantine",
    params(CompactionQuarantineQuery),
    responses((status = 200, body = CompactionQuarantinePageResponse), (status = 400))
)]
async fn list_compaction_quarantine_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<CompactionQuarantineQuery>,
) -> Response {
    use tickr_migrations::compaction_quarantine_repository::CompactionQuarantineState;

    let filter = match query.state.as_deref() {
        None => None,
        Some("quarantined") => Some(CompactionQuarantineState::Quarantined),
        Some("redrive-pending") => Some(CompactionQuarantineState::RedrivePending),
        Some("redriving") => Some(CompactionQuarantineState::Redriving),
        Some("recovered") => Some(CompactionQuarantineState::Recovered),
        Some("redrive-failed") => Some(CompactionQuarantineState::RedriveFailed),
        Some(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid Compaction quarantine state"})),
            )
                .into_response()
        }
    };
    let cursor = match query.cursor.as_deref().map(Uuid::parse_str).transpose() {
        Ok(cursor) => cursor,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid Compaction quarantine cursor"})),
            )
                .into_response()
        }
    };
    let limit = query.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "Compaction quarantine limit must be 1..=100"})),
        )
            .into_response();
    }
    let tenant_id = tickr_proto::TenantId::from_env();
    match state
        .repositories
        .list_compaction_quarantine(tenant_id, filter, cursor, limit)
        .await
    {
        Ok(page) => {
            let items = page
                .records
                .into_iter()
                .map(|record| {
                    let record_state = record.state.as_str().to_owned();
                    let workflow_instance_code =
                        record.workflow_instance_id.map(|id| typed_code("WI", id));
                    CompactionQuarantineResponse {
                        id: record.id.to_string(),
                        tenant_id: record.tenant_id.to_string(),
                        workflow_instance_id: record.workflow_instance_id.map(|id| id.to_string()),
                        workflow_instance_code,
                        payload_digest: record.payload_digest,
                        source: record.source,
                        source_reference: record.source_reference,
                        state: record_state,
                        failure_class: record.failure_class,
                        error_fingerprint: record.error_fingerprint,
                        latest_error: record.reason,
                        attempts: record.attempts,
                        first_seen_at: record.first_seen_at.to_rfc3339(),
                        last_seen_at: record.last_seen_at.to_rfc3339(),
                        redrive_id: record.redrive_id.map(|id| id.to_string()),
                        redrive_requested_at: record
                            .redrive_requested_at
                            .map(|time| time.to_rfc3339()),
                        redrive_started_at: record.redrive_started_at.map(|time| time.to_rfc3339()),
                        redrive_completed_at: record
                            .redrive_completed_at
                            .map(|time| time.to_rfc3339()),
                        redrive_error: record.redrive_error,
                    }
                })
                .collect();
            (
                StatusCode::OK,
                Json(CompactionQuarantinePageResponse {
                    items,
                    next_cursor: page.next_cursor.map(|cursor| cursor.to_string()),
                }),
            )
                .into_response()
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": format!("Compaction quarantine read: {error}")})),
        )
            .into_response(),
    }
}

#[utoipa::path(
    summary = "Idempotently request redrive of one quarantined Compaction delivery",
    post,
    path = "/api/compaction/quarantine/{id}/redrive",
    params(
        ("id" = String, Path, description = "Compaction quarantine UUID"),
        (
            "Idempotency-Key" = String,
            Header,
            description = "Required caller-supplied Compaction redrive idempotency key",
            min_length = 1,
            max_length = 200
        )
    ),
    responses(
        (status = 200, body = CompactionRedriveResponse),
        (status = 202, body = CompactionRedriveResponse),
        (status = 400),
        (status = 404),
        (status = 409),
        (status = 503)
    )
)]
async fn redrive_compaction_quarantine_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "invalid Compaction quarantine id"})),
            )
                .into_response()
        }
    };
    let idempotency_key =
        match headers
            .get("idempotency-key")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
        {
            Some(key) if !key.is_empty() && key.len() <= 200 => key,
            _ => return (
                StatusCode::BAD_REQUEST,
                Json(
                    serde_json::json!({"error": "a non-empty Idempotency-Key header is required"}),
                ),
            )
                .into_response(),
        };
    let request = api::ApiCommandRequest {
        body: Some(api::api_command_request::Body::CompactionRedrive(
            api::CompactionRedriveRequest {
                quarantine_id: id.to_string(),
                idempotency_key: idempotency_key.to_owned(),
            },
        )),
    };
    match state
        .command_bus
        .send(request, state.deadlines.compaction_redrive)
        .await
    {
        Ok(response) => render_compaction_redrive(response, id),
        Err(error) => bus_error_response(error),
    }
}

fn render_compaction_redrive(response: api::ApiCommandResponse, id: Uuid) -> Response {
    use api::api_command_response::Payload;

    let status = StatusCode::from_u16(response.status_code as u16)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match response.payload {
        Some(Payload::CompactionRedrive(payload)) if payload.requested => (
            status,
            Json(CompactionRedriveResponse {
                id: id.to_string(),
                redrive_id: payload.redrive_id,
                state: payload.state,
            }),
        )
            .into_response(),
        Some(Payload::CompactionRedrive(_)) => (
            status,
            Json(serde_json::json!({"error": "Compaction quarantine redrive was not requested"})),
        )
            .into_response(),
        Some(Payload::Error(error)) => (
            status,
            Json(serde_json::json!({
                "error": public_error_message(status, error.message),
            })),
        )
            .into_response(),
        _ => bus_error_response(BusError::Malformed),
    }
}

/// Top-level hello and readiness routes.
pub fn meta_router() -> Router {
    Router::new()
        .route(
            "/",
            get(|| async {
                Json(HelloResponse {
                    message: "Hello from Tickr API".to_owned(),
                })
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(ReadinessResponse {
                    status: "ok".to_owned(),
                })
            }),
        )
}

/// Build the documented router before application state is supplied. Each
/// `routes!` entry contributes both the Axum route and its OpenAPI operation,
/// making this the single topology source for runtime and generated artifacts.
fn documented_router() -> OpenApiRouter<Arc<AppState>> {
    OpenApiRouter::new()
        .routes(routes!(hello_handler))
        .routes(routes!(health_handler))
        .routes(routes!(api_health_handler))
        .routes(routes!(list_compaction_quarantine_handler))
        .routes(routes!(redrive_compaction_quarantine_handler))
        .routes(routes!(list_workflows_handler))
        .routes(routes!(register_handler))
        .routes(routes!(activate_workflow_handler))
        .routes(routes!(deactivate_workflow_handler))
        .routes(routes!(get_workflow_detail_handler))
        .routes(routes!(trigger_handler))
        .routes(routes!(loop_control_handler))
        .routes(routes!(patch_instance_handler))
        .routes(routes!(replay_instance_handler))
        .routes(routes!(list_instance_replays_handler))
        .routes(routes!(get_patch_status_handler))
        .routes(routes!(get_patch_source_handler))
        .routes(routes!(cancel_signal_handler))
        .routes(routes!(cancel_workflow_instance_handler))
        .routes(routes!(cancel_task_handler))
        .routes(routes!(wakeup_handler))
        .routes(routes!(get_signal_status_handler))
        .routes(routes!(list_workflow_instances_handler))
        .routes(routes!(workflow_calendar_handler))
        .routes(routes!(get_workflow_instance_handler))
        .routes(routes!(get_loop_history_handler))
        .routes(routes!(list_task_instances_handler))
        .routes(routes!(get_instance_context_handler))
        .routes(routes!(list_workflow_instance_events_handler))
        .routes(routes!(list_task_instance_events_handler))
        .routes(routes!(tenant_handler))
        .routes(routes!(dashboard_clock_handler))
        .routes(routes!(dashboard_upcoming_handler))
        .routes(routes!(list_events_handler))
        .routes(routes!(get_event_handler))
        .routes(routes!(list_activity_events_handler))
        .routes(routes!(get_activity_event_handler))
        .routes(routes!(list_activity_signals_handler))
        .routes(routes!(get_activity_signal_handler))
        .routes(routes!(get_task_logs_handler))
        .routes(routes!(list_terminal_runs_handler))
}

/// Generate the exact OpenAPI document paired with the runtime router without
/// constructing repositories, NATS, or other live dependencies.
pub fn openapi_document() -> utoipa::openapi::OpenApi {
    let (_, openapi) = documented_router().split_for_parts();
    customize_openapi(openapi)
}

fn customize_openapi(mut openapi: utoipa::openapi::OpenApi) -> utoipa::openapi::OpenApi {
    openapi.info.title = "Tickr API".to_string();
    openapi.info.version = "0.2.0".to_string();
    openapi.info.description =
        Some("HTTP contract generated from the API component's registered routes.".to_string());
    openapi.info.contact = None;
    openapi.info.license = None;
    // Utoipa infers optionality from `Option<T>` but also makes the header
    // nullable. HTTP headers are omitted or string-valued, never JSON null.
    if let Some(parameter) = openapi
        .paths
        .paths
        .get_mut("/api/workflows/instances/{id}/tasks/{task_id}/cancel")
        .and_then(|path| path.post.as_mut())
        .and_then(|operation| operation.parameters.as_mut())
        .and_then(|parameters| {
            parameters
                .iter_mut()
                .find(|parameter| parameter.name == "Idempotency-Key")
        })
    {
        parameter.required = utoipa::openapi::Required::False;
    }
    let components = openapi.components.get_or_insert_with(Default::default);
    components.schemas.insert(
        super::dto::EventCategory::name().into_owned(),
        super::dto::EventCategory::schema(),
    );
    components.schemas.insert(
        super::dto::EventType::name().into_owned(),
        super::dto::EventType::schema(),
    );
    components.schemas.insert(
        super::dto::EventAttention::name().into_owned(),
        super::dto::EventAttention::schema(),
    );
    openapi
}

fn openapi_value(openapi: utoipa::openapi::OpenApi) -> serde_json::Value {
    // Rust doc comments remain useful beside handlers and DTOs, but many name
    // implementation details that are not part of the public contract. Keep
    // generated descriptions deliberately neutral at every level.
    let mut value = serde_json::to_value(openapi).expect("OpenAPI serializes");
    neutralize_descriptions(&mut value);
    value
}

fn neutralize_descriptions(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(description) = map.get_mut("description") {
                *description = serde_json::Value::String("Public API contract.".to_string());
            }
            for child in map.values_mut() {
                neutralize_descriptions(child);
            }
        }
        serde_json::Value::Array(items) => {
            for child in items {
                neutralize_descriptions(child);
            }
        }
        _ => {}
    }
}

fn serve_console_asset(resolve: ConsoleAssetResolver, requested: &str) -> Response {
    let requested = std::path::Path::new(requested);
    if requested.components().any(|component| {
        matches!(
            component,
            std::path::Component::ParentDir
                | std::path::Component::RootDir
                | std::path::Component::Prefix(_)
        )
    }) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let key = requested.to_string_lossy();
    let Some(asset) = resolve(&key).or_else(|| resolve("index.html")) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = Response::new(axum::body::Body::from(asset.bytes()));
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static(asset.content_type()),
    );
    response
}

/// Serialize the generated document deterministically for the committed
/// Console input. Exactly one trailing newline is retained.
pub fn openapi_yaml() -> Result<String> {
    let mut yaml = serde_yaml::to_string(&openapi_value(openapi_document()))?;
    while yaml.ends_with("\n\n") {
        yaml.pop();
    }
    if !yaml.ends_with('\n') {
        yaml.push('\n');
    }
    Ok(yaml)
}

/// Construct distributed `AppState` with the existing NATS Core Command path.
pub fn build_app_state(
    nats: Arc<Client>,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    control_plane: Arc<super::control_plane_client::ControlPlaneClient>,
    logs: Arc<super::logs_resolver::LogsResolver>,
) -> Arc<AppState> {
    let command_bus = CommandBus::nats(nats.as_ref().clone());
    build_app_state_with_command_bus(nats, command_bus, repositories, control_plane, logs)
}

/// Construct `AppState` with an explicitly selected Command bus.
///
/// Tickr Lite supplies a bounded local bus here while retaining the verified
/// read-only repository role for public queries.
pub fn build_app_state_with_command_bus(
    nats: Arc<Client>,
    command_bus: CommandBus,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    control_plane: Arc<super::control_plane_client::ControlPlaneClient>,
    logs: Arc<super::logs_resolver::LogsResolver>,
) -> Arc<AppState> {
    let fleet_status = Arc::new(
        tickr_executor::component_liveness::NatsExecutorFleetStatus::new(
            nats.as_ref().clone(),
            tickr_executor::task_liveness::LivenessConfig::from_env().timeout,
        ),
    );
    build_app_state_with_fleet_status(
        Some(nats),
        command_bus,
        repositories,
        control_plane,
        logs,
        fleet_status,
    )
}

/// Construct distributed state from formation-selected observational roles.
pub fn build_app_state_with_fleet_status(
    nats: Option<Arc<Client>>,
    command_bus: CommandBus,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    control_plane: Arc<super::control_plane_client::ControlPlaneClient>,
    logs: Arc<super::logs_resolver::LogsResolver>,
    executor_fleet: Arc<dyn tickr_executor::local_pickup::ExecutorFleetStatus>,
) -> Arc<AppState> {
    let scope_reader: Arc<dyn tickr_migrations::scope_repository::ScopeReader> = match nats.as_ref()
    {
        Some(client) => Arc::new(super::ctx_reader::NatsScopeReader::new(
            client.as_ref().clone(),
        )),
        None => repositories.clone(),
    };
    build_app_state_with_runtime_readiness(
        nats,
        command_bus,
        repositories,
        scope_reader,
        control_plane,
        logs,
        executor_fleet,
        None,
        None,
    )
}

pub fn build_app_state_with_runtime_readiness(
    nats: Option<Arc<Client>>,
    command_bus: CommandBus,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    scope_reader: Arc<dyn tickr_migrations::scope_repository::ScopeReader>,
    control_plane: Arc<super::control_plane_client::ControlPlaneClient>,
    logs: Arc<super::logs_resolver::LogsResolver>,
    executor_fleet: Arc<dyn tickr_executor::local_pickup::ExecutorFleetStatus>,
    distributed_ready: Option<FormationReadiness>,
    distributed_diagnostics: Option<FormationDiagnostics>,
) -> Arc<AppState> {
    Arc::new(AppState {
        nats,
        command_bus,
        repositories,
        scope_reader,
        control_plane,
        logs,
        deadlines: CommandDeadlines::default(),
        lite_ready: None,
        distributed_ready,
        distributed_diagnostics,
        lite_event_pull: None,
        console_assets: None,
        executor_fleet,
        lite_formation: None,
    })
}

/// Construct Tickr Lite `AppState` without a distributed coordination client.
pub fn build_lite_app_state(
    command_bus: CommandBus,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    control_plane: Arc<super::control_plane_client::ControlPlaneClient>,
    logs: Arc<super::logs_resolver::LogsResolver>,
    ready: Arc<std::sync::atomic::AtomicBool>,
    console_assets: ConsoleAssetResolver,
    executor_fleet: tickr_executor::local_pickup::LocalExecutorFleetStatus,
    formation: super::health::ResolvedFormationHealth,
    event_pull: EventPullDiagnostics,
) -> Arc<AppState> {
    Arc::new(AppState {
        nats: None,
        command_bus,
        repositories: repositories.clone(),
        scope_reader: repositories.clone(),
        control_plane,
        logs,
        deadlines: CommandDeadlines::default(),
        lite_ready: Some(ready),
        distributed_ready: None,
        distributed_diagnostics: None,
        lite_event_pull: Some(event_pull),
        console_assets: Some(console_assets),
        executor_fleet: Arc::new(executor_fleet),
        lite_formation: Some(formation),
    })
}

/// Build the API's HTTP router around a fully-constructed `AppState`. Factored
/// out of `start_http_server` so integration tests can drive the routes against
/// an in-process `axum::serve` on an ephemeral port.
pub fn build_router(state: Arc<AppState>) -> Router {
    let (router, openapi) = documented_router().with_state(state).split_for_parts();
    let runtime_document = Arc::new(openapi_value(customize_openapi(openapi)));
    router.route(
        "/api-docs/openapi.json",
        get(move || {
            let document = runtime_document.clone();
            async move { Json((*document).clone()) }
        }),
    )
}

/// Add the Console's client-side routes without changing the documented API
/// surface. Unknown paths fall back to `index.html` for SPA navigation.
pub fn build_lite_router(state: Arc<AppState>) -> Router {
    let console_assets = state
        .console_assets
        .expect("Tickr Lite AppState carries embedded Console assets");
    let ready = state
        .lite_ready
        .clone()
        .expect("Tickr Lite AppState carries its readiness gate");
    build_router(state)
        .fallback(get(move |OriginalUri(uri): OriginalUri| async move {
            serve_console_asset(console_assets, uri.path().trim_start_matches('/'))
        }))
        .layer(from_fn_with_state(ready, lite_admission_guard))
}

/// All-NATS compatibility composer.
#[cfg(not(madsim))]
pub async fn start_http_server(
    shutdown_rx: watch::Receiver<bool>,
    nats: Client,
    log_streams: Arc<dyn LogStreamProvider>,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    command_bus: CommandBus,
) -> Result<()> {
    let fleet_status = Arc::new(
        tickr_executor::component_liveness::NatsExecutorFleetStatus::new(
            nats.clone(),
            tickr_executor::task_liveness::LivenessConfig::from_env().timeout,
        ),
    );
    start_http_server_with_fleet_status(
        shutdown_rx,
        Some(nats),
        log_streams,
        repositories,
        command_bus,
        fleet_status,
    )
    .await
}

/// Start the API HTTP server with formation-selected fleet observation.
#[cfg(not(madsim))]
pub async fn start_http_server_with_fleet_status(
    shutdown_rx: watch::Receiver<bool>,
    nats: Option<Client>,
    log_streams: Arc<dyn LogStreamProvider>,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    command_bus: CommandBus,
    executor_fleet: Arc<dyn tickr_executor::local_pickup::ExecutorFleetStatus>,
) -> Result<()> {
    let scope_reader: Arc<dyn tickr_migrations::scope_repository::ScopeReader> = match nats.as_ref()
    {
        Some(client) => Arc::new(super::ctx_reader::NatsScopeReader::new(client.clone())),
        None => repositories.clone(),
    };
    start_http_server_with_runtime_readiness(
        shutdown_rx,
        nats,
        log_streams,
        repositories,
        scope_reader,
        command_bus,
        executor_fleet,
        None,
        None,
    )
    .await
}

#[cfg(not(madsim))]
pub async fn start_http_server_with_runtime_readiness(
    shutdown_rx: watch::Receiver<bool>,
    nats: Option<Client>,
    log_streams: Arc<dyn LogStreamProvider>,
    repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    scope_reader: Arc<dyn tickr_migrations::scope_repository::ScopeReader>,
    command_bus: CommandBus,
    executor_fleet: Arc<dyn tickr_executor::local_pickup::ExecutorFleetStatus>,
    readiness: Option<FormationReadiness>,
    diagnostics: Option<FormationDiagnostics>,
) -> Result<()> {
    let control_plane = Arc::new(super::control_plane_client::ControlPlaneClient::try_new(
        tickr_proto::config::ctrl_http_url(),
    )?);
    let storage = crate::config::LogStorageConfig::from_env()?;
    let minio = storage.operator()?;
    let logs = Arc::new(super::logs_resolver::LogsResolver::new(minio, log_streams));
    let state = build_app_state_with_runtime_readiness(
        nats.map(Arc::new),
        command_bus,
        repositories,
        scope_reader,
        control_plane,
        logs,
        executor_fleet,
        readiness.clone(),
        diagnostics,
    );
    let app = match readiness {
        Some(readiness) => {
            build_router(state).layer(from_fn_with_state(readiness, formation_admission_guard))
        }
        None => build_router(state),
    };

    let addr = crate::config::api_bind_addr()?;
    println!("Starting tickr API HTTP server on {}", addr);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let mut shutdown_rx_clone = shutdown_rx.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_rx_clone.changed().await.ok();
            println!("API HTTP server received shutdown signal");
        })
        .await?;
    println!("API HTTP server stopped gracefully");
    Ok(())
}

/// The simulator compiles the API contract but does not provide Axum's TCP
/// listener integration, so the HTTP process cannot run in that harness.
#[cfg(madsim)]
pub async fn start_http_server(
    _shutdown_rx: watch::Receiver<bool>,
    _nats: Client,
    _log_streams: Arc<dyn LogStreamProvider>,
    _repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    _command_bus: CommandBus,
) -> Result<()> {
    anyhow::bail!("the API HTTP server is unavailable under madsim")
}

#[cfg(madsim)]
pub async fn start_http_server_with_fleet_status(
    _shutdown_rx: watch::Receiver<bool>,
    _nats: Option<Client>,
    _log_streams: Arc<dyn LogStreamProvider>,
    _repositories: Arc<tickr_migrations::backend::ReadOnlyRepositoryBundle>,
    _command_bus: CommandBus,
    _executor_fleet: Arc<dyn tickr_executor::local_pickup::ExecutorFleetStatus>,
) -> Result<()> {
    anyhow::bail!("the API HTTP server is unavailable under madsim")
}

#[cfg(test)]
mod tests {
    use super::{
        build_loop_control_request_for_tenant, decode_event_cursor, encode_event_cursor,
        event_filter_fingerprint, lite_admits_request, logs_error_response, order_upcoming,
        parse_events_query, project_normalized_event_rows, public_http_error, readiness_status,
        render_loop_control, render_trigger, run_name_within_cap, EventCursorDirection,
        GuestLifecycleResponse, LoopControlBody, LoopControlCommandBody, MutationAdmissionResponse,
        PatchAcceptedResponse, PatchAcceptedStatus, PatchRejectedResponse, PatchRejectedStatus,
        PatchStatusResponse, RegisterQueuedResponse, RegisterQueuedStatus, RegisterSettledResponse,
        RegisterSettledStatus, ReplayBody, TenantInfoResponse, TriggerBody, RUN_NAME_MAX_CHARS,
    };
    use crate::http::{
        dto::UpcomingInstanceResponse, event_enrichment::normalized_rows, logs_resolver::LogsError,
    };
    use axum::{
        body::to_bytes,
        http::{HeaderMap, HeaderValue, StatusCode},
    };
    use chrono::{DateTime, Utc};
    use tickr_proto::tickr_api as api;
    use uuid::Uuid;
    #[test]
    fn event_query_grammar_and_cursor_filter_binding_are_stable() {
        let parsed = parse_events_query(Some(
            "category=Workflow&category=Task&event_type=TaskCompleted&attention=Success&workflow_id=00000000-0000-0000-0000-000000000001",
        ))
        .unwrap();
        assert_eq!(parsed.filter.categories.len(), 2);
        assert_eq!(parsed.filter.event_types, vec!["TaskCompleted"]);
        assert_eq!(parsed.filter.attention.len(), 1);
        let fingerprint = event_filter_fingerprint(&parsed.filter);
        let encoded = encode_event_cursor(fingerprint, 400, 201, EventCursorDirection::Older);
        let decoded = decode_event_cursor(&encoded, fingerprint).unwrap();
        assert_eq!(decoded.snapshot_high_water, 400);
        assert_eq!(decoded.boundary, 201);
        assert!(matches!(
            decoded.direction,
            tickr_migrations::event_repository::EventPageDirection::Older
        ));
        let changed = parse_events_query(Some("category=Gate")).unwrap();
        assert!(decode_event_cursor(&encoded, event_filter_fingerprint(&changed.filter)).is_err());
        let loops = parse_events_query(Some(
            "category=Loop&event_type=LoopActivated&event_type=LoopControlIgnored",
        ))
        .unwrap();
        assert_eq!(
            loops.filter.categories,
            vec![tickr_migrations::event_repository::EventCategory::Loop]
        );
        assert_eq!(
            loops.filter.event_types,
            vec!["LoopActivated", "LoopControlIgnored"]
        );
    }

    #[derive(Clone, Copy)]
    enum SchemaShape {
        Bool,
        DateTimeNullable,
        I64,
        I64Nullable,
        U32,
        String,
        StringNullable,
        StringArray,
        Uuid,
        UuidNullable,
        UuidArray,
        CancelReason,
        FailureReason,
        TriggerProvenance,
    }

    fn schema_for(shape: SchemaShape) -> serde_json::Value {
        match shape {
            SchemaShape::Bool => serde_json::json!({"type": "boolean"}),
            SchemaShape::DateTimeNullable => {
                serde_json::json!({"format": "date-time", "type": ["string", "null"]})
            }
            SchemaShape::I64 => serde_json::json!({"format": "int64", "type": "integer"}),
            SchemaShape::I64Nullable => {
                serde_json::json!({"format": "int64", "type": ["integer", "null"]})
            }
            SchemaShape::U32 => {
                serde_json::json!({"format": "int32", "minimum": 0, "type": "integer"})
            }
            SchemaShape::String => serde_json::json!({"type": "string"}),
            SchemaShape::StringNullable => {
                serde_json::json!({"type": ["string", "null"]})
            }
            SchemaShape::StringArray => {
                serde_json::json!({"items": {"type": "string"}, "type": "array"})
            }
            SchemaShape::UuidArray => {
                serde_json::json!({
                    "items": {"format": "uuid", "type": "string"},
                    "type": "array"
                })
            }
            SchemaShape::Uuid => serde_json::json!({"format": "uuid", "type": "string"}),
            SchemaShape::UuidNullable => {
                serde_json::json!({"format": "uuid", "type": ["string", "null"]})
            }
            SchemaShape::CancelReason => {
                serde_json::json!({"$ref": "#/components/schemas/EventCancelReason"})
            }
            SchemaShape::FailureReason => {
                serde_json::json!({"$ref": "#/components/schemas/EventTaskFailureReason"})
            }
            SchemaShape::TriggerProvenance => {
                serde_json::json!({"$ref": "#/components/schemas/EventTriggerProvenance"})
            }
        }
    }

    fn tagged_schema(kind: &str, fields: &[(&str, SchemaShape, bool)]) -> serde_json::Value {
        let mut properties = serde_json::Map::new();
        properties.insert(
            "kind".to_owned(),
            serde_json::json!({"enum": [kind], "type": "string"}),
        );
        let mut required = Vec::new();
        for (name, shape, is_required) in fields {
            properties.insert((*name).to_owned(), schema_for(*shape));
            if *is_required {
                required.push(serde_json::Value::String((*name).to_owned()));
            }
        }
        required.push(serde_json::Value::String("kind".to_owned()));
        serde_json::json!({
            "properties": properties,
            "required": required,
            "type": "object",
        })
    }

    #[test]
    fn event_projection_discloses_colliding_uuids_without_changing_codes() {
        let first = Uuid::parse_str("00000000-0000-0000-0000-000000001d0c").unwrap();
        let second = Uuid::parse_str("00000000-0000-0000-0000-0000000024be").unwrap();
        let row = |seq, id| tickr_migrations::event_repository::EventProjectionRow {
            seq,
            id,
            ts: "2026-08-23T00:00:00Z".parse().unwrap(),
            event_type: "SomeFutureEvent".to_string(),
            payload: serde_json::json!({"SomeFutureEvent": {"evidence": seq}}),
        };

        let rows = vec![row(1, first), row(2, second)];
        let normalized = normalized_rows(&rows).unwrap();
        let projected = project_normalized_event_rows(rows, normalized);
        assert_eq!(projected[0].server_event_code, "SE-CX8BJJ");
        assert_eq!(projected[1].server_event_code, "SE-CX8BJJ");
        assert_eq!(projected[0].id, first.to_string());
        assert_eq!(projected[1].id, second.to_string());
        assert_eq!(
            projected[0].payload,
            serde_json::json!({"SomeFutureEvent": {"evidence": 1}})
        );
    }

    #[test]
    fn compaction_quarantine_operator_routes_are_documented() {
        let document = serde_json::to_value(super::openapi_document()).unwrap();
        let paths = document["paths"].as_object().unwrap();
        assert!(paths.contains_key("/api/compaction/quarantine"));
        assert!(paths.contains_key("/api/compaction/quarantine/{id}/redrive"));
        assert!(paths.contains_key("/api/runs"));
        let parameters = document["paths"]["/api/compaction/quarantine"]["get"]["parameters"]
            .as_array()
            .unwrap();
        assert!(parameters.iter().any(|parameter| {
            parameter["name"] == "limit" && parameter["schema"]["maximum"] == serde_json::json!(100)
        }));
        assert!(
            document["paths"]["/api/compaction/quarantine/{id}/redrive"]["post"]["responses"]
                .get("202")
                .is_some()
        );
    }

    #[test]
    fn event_openapi_exposes_the_exact_normalized_union_shapes() {
        use SchemaShape::{
            Bool, CancelReason, DateTimeNullable, FailureReason, I64Nullable, String, StringArray,
            StringNullable, TriggerProvenance, Uuid, UuidArray, UuidNullable, I64, U32,
        };

        let document = serde_json::to_value(super::openapi_document()).unwrap();
        let schemas = &document["components"]["schemas"];
        assert_eq!(
            schemas["Event"]["properties"]["normalized"]["$ref"],
            "#/components/schemas/NormalizedEvent"
        );
        assert_eq!(
            schemas["NormalizedEvent"],
            serde_json::json!({
                "properties": {
                    "facts": {"$ref": "#/components/schemas/EventFacts"},
                    "references": {
                        "items": {"$ref": "#/components/schemas/EventReference"},
                        "type": "array"
                    },
                    "subject": {
                        "oneOf": [
                            {"type": "null"},
                            {"$ref": "#/components/schemas/EventSubject"}
                        ]
                    }
                },
                "required": ["references", "facts"],
                "type": "object"
            })
        );
        let entity_schema = serde_json::json!({
            "properties": {
                "code": {"type": ["string", "null"]},
                "id": {"format": "uuid", "type": "string"},
                "kind": {"$ref": "#/components/schemas/EventEntityKind"},
                "name": {"type": ["string", "null"]},
                "workflow_id": {"format": "uuid", "type": ["string", "null"]},
                "workflow_instance_id": {"format": "uuid", "type": ["string", "null"]}
            },
            "required": ["kind", "id"],
            "type": "object"
        });
        assert_eq!(schemas["EventSubject"], entity_schema);
        assert_eq!(schemas["EventReference"], entity_schema);

        let loop_fact_schema = |kind| {
            tagged_schema(
                kind,
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("activation_id", Uuid, true),
                    ("iteration", U32, true),
                    ("parent_activation_id", UuidNullable, false),
                    ("command", StringNullable, false),
                    ("cause", StringNullable, false),
                ],
            )
        };

        let expected_facts = vec![
            tagged_schema(
                "create_workflow_instance",
                &[
                    ("workflow_id", Uuid, true),
                    ("scheduled_at", DateTimeNullable, false),
                    ("trigger_provenance", TriggerProvenance, true),
                    ("requested_workflow_instance_id", UuidNullable, false),
                    ("replay_seed_present", Bool, true),
                ],
            ),
            tagged_schema(
                "cancel_workflow_instance",
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("node_id", UuidNullable, false),
                    ("reason", CancelReason, true),
                ],
            ),
            tagged_schema(
                "workflow_submitted",
                &[("workflow_id", Uuid, true), ("workflow_version", I64, true)],
            ),
            tagged_schema(
                "workflow_active",
                &[("workflow_id", Uuid, true), ("workflow_version", I64, true)],
            ),
            tagged_schema(
                "workflow_inactive",
                &[("workflow_id", Uuid, true), ("workflow_version", I64, true)],
            ),
            tagged_schema(
                "workflow_instance_created",
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("originating_signal_id", UuidNullable, false),
                ],
            ),
            tagged_schema(
                "workflow_triggered",
                &[("workflow_instance_id", Uuid, true)],
            ),
            tagged_schema(
                "workflow_completed",
                &[("workflow_instance_id", Uuid, true)],
            ),
            tagged_schema("workflow_failed", &[("workflow_instance_id", Uuid, true)]),
            tagged_schema(
                "workflow_cancelled",
                &[("workflow_instance_id", Uuid, true)],
            ),
            tagged_schema(
                "workflow_instance_patched",
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("patch_id", Uuid, true),
                    ("resulting_version", U32, true),
                ],
            ),
            tagged_schema("task_instance_created", &[("task_instance_id", Uuid, true)]),
            tagged_schema("task_queued", &[("task_instance_id", Uuid, true)]),
            tagged_schema(
                "task_delivered",
                &[
                    ("task_instance_id", Uuid, true),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                ],
            ),
            tagged_schema(
                "task_assigned",
                &[
                    ("task_instance_id", Uuid, true),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                    ("executor_id", Uuid, true),
                ],
            ),
            tagged_schema(
                "task_started",
                &[
                    ("task_instance_id", Uuid, true),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                    ("executor_id", Uuid, true),
                ],
            ),
            tagged_schema(
                "task_completed",
                &[
                    ("task_instance_id", Uuid, true),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                    ("executor_id", Uuid, true),
                    ("routing_variable_names", StringArray, true),
                    ("self_patch_id", UuidNullable, false),
                    ("self_patch_stall_ttl_seconds", I64Nullable, false),
                ],
            ),
            tagged_schema(
                "task_failed",
                &[
                    ("task_instance_id", Uuid, true),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                    ("executor_id", Uuid, true),
                    ("reason", FailureReason, true),
                ],
            ),
            tagged_schema(
                "task_parked",
                &[
                    ("task_instance_id", Uuid, true),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                    ("executor_id", Uuid, true),
                    ("routing_variable_names", StringArray, true),
                ],
            ),
            tagged_schema(
                "task_cancelled",
                &[
                    ("task_instance_id", UuidNullable, false),
                    ("workflow_instance_id", Uuid, true),
                    ("task_id", Uuid, true),
                    ("reason", CancelReason, true),
                ],
            ),
            tagged_schema(
                "gate_dispatched",
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("edge_id", Uuid, true),
                ],
            ),
            tagged_schema(
                "gate_outcome",
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("edge_id", Uuid, true),
                    ("signal_id", Uuid, true),
                ],
            ),
            tagged_schema(
                "gate_timeout_fired",
                &[
                    ("workflow_instance_id", Uuid, true),
                    ("edge_id", Uuid, true),
                ],
            ),
            loop_fact_schema("loop_activated"),
            loop_fact_schema("loop_iteration_advanced"),
            loop_fact_schema("loop_entry_coalesced"),
            loop_fact_schema("loop_succeeded"),
            loop_fact_schema("loop_failed"),
            loop_fact_schema("loop_exhausted"),
            loop_fact_schema("loop_cancelled"),
            loop_fact_schema("loop_control_ignored"),
            tagged_schema("unknown", &[("raw_event_type", String, true)]),
        ];
        assert_eq!(
            schemas["EventFacts"]["oneOf"],
            serde_json::Value::Array(expected_facts)
        );

        let expected_provenance = vec![
            tagged_schema("cron", &[]),
            tagged_schema("manual", &[("signal_id", Uuid, true)]),
            tagged_schema("external", &[("signal_id", Uuid, true)]),
            tagged_schema(
                "wakeup",
                &[("signal_id", Uuid, true), ("name", String, true)],
            ),
            tagged_schema(
                "replay",
                &[
                    ("signal_id", Uuid, true),
                    ("source_instance_id", Uuid, true),
                    ("resume_from", UuidArray, true),
                    ("pre_grounded", UuidArray, true),
                ],
            ),
        ];
        assert_eq!(
            schemas["EventTriggerProvenance"]["oneOf"],
            serde_json::Value::Array(expected_provenance)
        );
        assert_eq!(
            schemas["EventEntityKind"]["enum"],
            serde_json::json!([
                "Tenant",
                "Workflow",
                "WorkflowInstance",
                "Task",
                "TaskInstance",
                "Edge",
                "Signal",
                "Executor",
                "Patch",
                "ExternalEvent",
                "Loop"
            ])
        );
        assert_eq!(
            schemas["EventCancelReason"]["enum"],
            serde_json::json!(["User", "Timeout", "External", "Dependency", "Executor"])
        );
        assert_eq!(
            schemas["EventTaskFailureReason"]["enum"],
            serde_json::json!(["ExecutorReported", "ExecutionTimeout", "LivenessTimeout"])
        );
    }

    #[test]
    fn lite_readiness_blocks_api_work_until_admission() {
        assert_eq!(readiness_status(false), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!lite_admits_request("/api/workflows/register", false));
        assert!(!lite_admits_request("/api/workflows/id/trigger", false));
        assert!(lite_admits_request("/health", false));
        assert!(lite_admits_request("/api/health", false));
        assert!(lite_admits_request("/", false));
        assert!(lite_admits_request("/api/workflows/register", true));
        assert_eq!(readiness_status(true), StatusCode::OK);
    }

    #[tokio::test]
    async fn compaction_redrive_response_preserves_requested_identity() {
        let id = Uuid::new_v4();
        let redrive_id = Uuid::new_v4();
        let response = super::render_compaction_redrive(
            api::ApiCommandResponse {
                status_code: 202,
                payload: Some(api::api_command_response::Payload::CompactionRedrive(
                    api::CompactionRedrivePayload {
                        requested: true,
                        redrive_id: redrive_id.to_string(),
                        state: "redrive-pending".to_owned(),
                    },
                )),
            },
            id,
        );
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["id"], id.to_string());
        assert_eq!(json["redrive_id"], redrive_id.to_string());
        assert_eq!(json["state"], "redrive-pending");
    }

    #[tokio::test]
    async fn patch_acceptance_exposes_durable_source_key() {
        let patch_id = Uuid::new_v4();
        let patch_key = Uuid::new_v4();
        let response = super::render_patch(api::ApiCommandResponse {
            status_code: 202,
            payload: Some(api::api_command_response::Payload::Patch(
                api::PatchPayload {
                    outcome: Some(api::patch_payload::Outcome::Accepted(
                        api::patch_payload::Accepted {
                            patch_id: patch_id.to_string(),
                            patch_key: patch_key.to_string(),
                        },
                    )),
                },
            )),
        });

        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["patch_id"], patch_id.to_string());
        assert_eq!(body["patch_key"], patch_key.to_string());
        assert_eq!(body["status"], "accepted");
    }

    #[tokio::test]
    async fn public_http_errors_redact_5xx_and_preserve_4xx_detail() {
        let secret = "postgres://user:secret@host/db";
        let server = public_http_error(StatusCode::INTERNAL_SERVER_ERROR, secret);
        let server_body = to_bytes(server.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&server_body).unwrap()["error"],
            "internal server error"
        );
        assert!(!String::from_utf8_lossy(&server_body).contains(secret));

        let client = public_http_error(StatusCode::BAD_REQUEST, secret);
        let client_body = to_bytes(client.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&client_body).unwrap()["error"],
            secret
        );
    }

    /// Wire-contract guard: `TenantInfoResponse` stays snake-case while exposing
    /// the local Guest lifecycle without adding identity to Health.
    #[test]
    fn tenant_info_response_serializes_guest_lifecycle() {
        let lease_deadline = "2030-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let drain_deadline = "2030-01-01T00:05:00Z".parse::<DateTime<Utc>>().unwrap();
        let json = serde_json::to_value(TenantInfoResponse {
            slug: "gentle-comet".to_string(),
            id: "4f1c0000-0000-5000-8000-000000000000".to_string(),
            workflow_count: 12,
            tier: Some("guest".to_owned()),
            lease_deadline: Some(lease_deadline),
            drain_deadline: Some(drain_deadline),
            lifecycle: Some(GuestLifecycleResponse::Draining),
            mutation_admission: MutationAdmissionResponse::Closed,
            guest_frontend_url: Some("https://guest.tickr.io".to_owned()),
        })
        .expect("serialize");
        assert_eq!(json["slug"], "gentle-comet");
        assert_eq!(json["workflow_count"], 12);
        assert_eq!(json["tier"], "guest");
        assert_eq!(json["lease_deadline"], "2030-01-01T00:00:00Z");
        assert_eq!(json["drain_deadline"], "2030-01-01T00:05:00Z");
        assert_eq!(json["lifecycle"], "draining");
        assert_eq!(json["mutation_admission"], "closed");
        assert_eq!(json["guest_frontend_url"], "https://guest.tickr.io");
        assert!(json.get("workflowCount").is_none());
    }

    #[test]
    fn register_outcome_dtos_preserve_exact_json_bytes() {
        let no_op = RegisterSettledResponse {
            message: "unchanged".to_string(),
            status: RegisterSettledStatus::NoOp,
            workflow_id: "wf-1".to_string(),
            workflow_version: 7,
        };
        assert_eq!(
            serde_json::to_string(&no_op).expect("serialize NoOp"),
            r#"{"message":"unchanged","status":"NoOp","workflow_id":"wf-1","workflow_version":7}"#
        );

        let refreshed = RegisterSettledResponse {
            message: "refreshed".to_string(),
            status: RegisterSettledStatus::Refreshed,
            workflow_id: "wf-1".to_string(),
            workflow_version: 7,
        };
        assert_eq!(
            serde_json::to_string(&refreshed).expect("serialize Refreshed"),
            r#"{"message":"refreshed","status":"Refreshed","workflow_id":"wf-1","workflow_version":7}"#
        );

        let inserted = RegisterQueuedResponse {
            message: "inserted".to_string(),
            status: RegisterQueuedStatus::Building,
            task_count: 3,
            workflow_id: "wf-2".to_string(),
            workflow_version: 8,
        };
        assert_eq!(
            serde_json::to_string(&inserted).expect("serialize Inserted"),
            r#"{"message":"inserted","status":"Building","task_count":3,"workflow_id":"wf-2","workflow_version":8}"#
        );

        let requeued = RegisterQueuedResponse {
            message: "requeued".to_string(),
            status: RegisterQueuedStatus::BuildRequeued,
            task_count: 2,
            workflow_id: "wf-2".to_string(),
            workflow_version: 8,
        };
        assert_eq!(
            serde_json::to_string(&requeued).expect("serialize BuildRequeued"),
            r#"{"message":"requeued","status":"BuildRequeued","task_count":2,"workflow_id":"wf-2","workflow_version":8}"#
        );
    }

    #[test]
    fn patch_outcome_and_status_dtos_preserve_exact_json_bytes() {
        let accepted = PatchAcceptedResponse {
            patch_id: "patch-1".to_string(),
            patch_key: "key-1".to_string(),
            status: PatchAcceptedStatus::Accepted,
        };
        assert_eq!(
            serde_json::to_string(&accepted).expect("serialize accepted"),
            r#"{"patch_id":"patch-1","patch_key":"key-1","status":"accepted"}"#
        );

        let rejected = PatchRejectedResponse {
            patch_id: "patch-2".to_string(),
            reason: "already unsettled".to_string(),
            status: PatchRejectedStatus::Rejected,
        };
        assert_eq!(
            serde_json::to_string(&rejected).expect("serialize rejected"),
            r#"{"patch_id":"patch-2","reason":"already unsettled","status":"rejected"}"#
        );

        let status = PatchStatusResponse {
            applied_version: None,
            outcome: Some("awaiting build".to_string()),
            patch_id: uuid::Uuid::parse_str("11111111-1111-4111-8111-111111111111")
                .expect("patch uuid"),
            patch_key: uuid::Uuid::parse_str("33333333-3333-4333-8333-333333333333")
                .expect("patch key uuid"),
            reason: None,
            status: "Building".to_string(),
            updated_at: "2026-01-02T03:04:05+00:00".to_string(),
            workflow_instance_id: uuid::Uuid::parse_str("22222222-2222-4222-8222-222222222222")
                .expect("instance uuid"),
            workflow_instance_code: "WI-Z5HYGB".to_string(),
        };
        assert_eq!(
            serde_json::to_string(&status).expect("serialize patch status"),
            r#"{"applied_version":null,"outcome":"awaiting build","patch_id":"11111111-1111-4111-8111-111111111111","patch_key":"33333333-3333-4333-8333-333333333333","reason":null,"status":"Building","updated_at":"2026-01-02T03:04:05+00:00","workflow_instance_id":"22222222-2222-4222-8222-222222222222","workflow_instance_code":"WI-Z5HYGB"}"#
        );
    }

    /// No-smuggle tripwire (permanent), the replay-ingress sibling of the
    /// trigger-body tripwire below. The replay body is `{ resume_from?, name?,
    /// idempotency_key? }` — it has NO field able to carry a `ReplaySeed`, so a
    /// client-supplied `replay` / `seed` field is silently dropped and cannot
    /// smuggle forged coordination state into the run. If a future change adds a
    /// pass-through seed field to `ReplayBody`, this test must be revisited —
    /// that is the tripwire.
    #[test]
    fn http_replay_body_ignores_client_supplied_replay_seed() {
        let forged = serde_json::json!({
            "resume_from": [uuid::Uuid::new_v4().to_string()],
            "name": "recover",
            "idempotency_key": "k-1",
            // A malicious client tries to inject seeded state.
            "replay": {
                "replay_instance_id": uuid::Uuid::new_v4().to_string(),
                "pre_grounded": [uuid::Uuid::new_v4().to_string()],
            },
            "seed": { "pre_grounded": [uuid::Uuid::new_v4().to_string()] },
            "pre_grounded": [uuid::Uuid::new_v4().to_string()],
            "seeded_graph": { "nodes": {} },
        });
        let body: ReplayBody =
            serde_json::from_value(forged).expect("unknown fields ignored, not fatal");
        // Only the declared fields survive; ReplayBody structurally has no
        // seed/replay/pre_grounded field, so the forged bytes went nowhere.
        assert_eq!(body.name.as_deref(), Some("recover"));
        assert_eq!(body.idempotency_key.as_deref(), Some("k-1"));
        assert_eq!(body.resume_from.len(), 1);
    }

    /// No-smuggle tripwire (permanent). A replay's carried state is minted
    /// conductor-side from the archive, never accepted from a client. The HTTP
    /// trigger body hand-extracts only its declared fields, so a client-supplied
    /// `replay` / `seed` field is silently dropped — a caller cannot smuggle a
    /// `ReplaySeed` into a run through the trigger endpoint. If a future change
    /// adds a pass-through seed field to `TriggerBody`, this test must be
    /// revisited — that is the tripwire.
    #[test]
    fn http_trigger_body_ignores_client_supplied_replay_seed() {
        let forged = serde_json::json!({
            "inputs": { "x": 1 },
            "name": "recover",
            // A malicious client tries to inject replay state.
            "replay": {
                "replay_instance_id": uuid::Uuid::new_v4().to_string(),
                "pre_grounded": [uuid::Uuid::new_v4().to_string()],
            },
            "seed": { "pre_grounded": [uuid::Uuid::new_v4().to_string()] },
            "source_instance_id": uuid::Uuid::new_v4().to_string(),
            "resume_from": [uuid::Uuid::new_v4().to_string()],
        });
        let body: TriggerBody =
            serde_json::from_value(forged).expect("unknown fields ignored, not fatal");
        // Only the declared fields survive; TriggerBody structurally has no
        // seed/replay field, so the forged bytes went nowhere.
        assert_eq!(body.name.as_deref(), Some("recover"));
        assert!(body.inputs.is_some());
        assert!(body.scheduled_at.is_none());
    }

    #[test]
    fn run_name_cap_is_measured_in_chars_at_the_boundary() {
        // At the cap and below pass; one char over is rejected (the trigger
        // endpoint turns a false here into a 400 — no silent truncation).
        assert!(run_name_within_cap(""));
        assert!(run_name_within_cap(&"a".repeat(RUN_NAME_MAX_CHARS)));
        assert!(!run_name_within_cap(&"a".repeat(RUN_NAME_MAX_CHARS + 1)));
        // Multibyte chars count once each, not by byte length.
        assert!(run_name_within_cap(&"é".repeat(RUN_NAME_MAX_CHARS)));
        assert!(!run_name_within_cap(&"😀".repeat(RUN_NAME_MAX_CHARS + 1)));
    }

    fn row(name: &str, at: Option<&str>) -> UpcomingInstanceResponse {
        UpcomingInstanceResponse {
            workflow_instance_id: format!("inst-{name}"),
            workflow_instance_code: String::new(),
            workflow_id: format!("wf-{name}"),
            workflow_name: name.to_string(),
            name: format!("run-{name}"),
            next_run_at: at.map(|s| s.to_string()),
        }
    }

    #[test]
    fn order_upcoming_sorts_ascending_and_trims() {
        let rows = vec![
            row("c", Some("2026-06-05T11:00:00+00:00")),
            row("a", Some("2026-06-05T09:00:00+00:00")),
            row("b", Some("2026-06-05T10:00:00+00:00")),
        ];
        let out = order_upcoming(rows, 2);
        let names: Vec<_> = out.iter().map(|r| r.workflow_name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"]);
    }

    #[tokio::test]
    async fn logs_server_errors_do_not_disclose_backend_details() {
        let response = logs_error_response(
            LogsError::Minio("postgres://user:secret@host/db logs.private.subject".into()),
            Uuid::nil(),
        );
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(body.as_ref(), br#"{"error":"logs unavailable"}"#);
    }

    #[test]
    fn order_upcoming_sorts_missing_times_last() {
        let rows = vec![
            row("none", None),
            row("later", Some("2026-06-05T10:00:00+00:00")),
            row("soon", Some("2026-06-05T09:00:00+00:00")),
        ];
        let out = order_upcoming(rows, 10);
        let names: Vec<_> = out.iter().map(|r| r.workflow_name.as_str()).collect();
        assert_eq!(names, vec!["soon", "later", "none"]);
    }

    #[test]
    fn loop_control_http_builds_one_tenant_scoped_command() {
        let workflow_instance_id = Uuid::new_v4();
        let activation_id = Uuid::new_v4();
        let command_id = Uuid::new_v4();
        let mut headers = HeaderMap::new();
        headers.insert(
            "Idempotency-Key",
            HeaderValue::from_str(&command_id.to_string()).unwrap(),
        );

        let tenant_id = tickr_proto::TenantId::from_slug("test");
        let request = build_loop_control_request_for_tenant(
            &workflow_instance_id.to_string(),
            "review",
            &headers,
            LoopControlBody {
                expected_activation_id: activation_id,
                command: LoopControlCommandBody::Done,
            },
            tenant_id,
        )
        .expect("valid Loop-control request");

        let Some(api::api_command_request::Body::LoopControl(request)) = request.body else {
            panic!("Loop-control command body");
        };
        assert_eq!(request.tenant_id, tenant_id.to_string());
        assert_eq!(
            request.workflow_instance_id,
            workflow_instance_id.to_string()
        );
        assert_eq!(request.loop_name, "review");
        assert_eq!(request.expected_activation_id, activation_id.to_string());
        assert_eq!(request.command, api::LoopControlCommand::Done as i32);
        assert_eq!(request.idempotency_key, command_id.to_string());
    }

    #[test]
    fn loop_control_http_rejects_missing_duplicate_or_invalid_input() {
        let workflow_instance_id = Uuid::new_v4().to_string();
        let activation_id = Uuid::new_v4();
        let body = || LoopControlBody {
            expected_activation_id: activation_id,
            command: LoopControlCommandBody::Cancel,
        };

        assert!(build_loop_control_request_for_tenant(
            &workflow_instance_id,
            "review",
            &HeaderMap::new(),
            body(),
            tickr_proto::TenantId::from_slug("test"),
        )
        .is_err());

        let command_id = Uuid::new_v4().to_string();
        let mut duplicate = HeaderMap::new();
        duplicate.append(
            "Idempotency-Key",
            HeaderValue::from_str(&command_id).unwrap(),
        );
        duplicate.append(
            "Idempotency-Key",
            HeaderValue::from_str(&Uuid::new_v4().to_string()).unwrap(),
        );
        assert!(build_loop_control_request_for_tenant(
            &workflow_instance_id,
            "review",
            &duplicate,
            body(),
            tickr_proto::TenantId::from_slug("test"),
        )
        .is_err());

        let invalid_command = serde_json::from_value::<LoopControlBody>(serde_json::json!({
            "expected_activation_id": activation_id,
            "command": "continue"
        }));
        assert!(invalid_command.is_err());
        assert!(build_loop_control_request_for_tenant(
            "not-a-uuid",
            "review",
            &duplicate,
            body(),
            tickr_proto::TenantId::from_slug("test"),
        )
        .is_err());
    }

    #[tokio::test]
    async fn loop_control_http_renders_logical_and_stable_error_outcomes() {
        let command_id = Uuid::new_v4();
        let loop_id = Uuid::new_v4();
        let activation_id = Uuid::new_v4();

        for (status, expected) in [
            (api::LoopControlResultStatus::Applied, "applied"),
            (api::LoopControlResultStatus::Deduplicated, "deduplicated"),
            (api::LoopControlResultStatus::Ignored, "ignored"),
        ] {
            let response = render_loop_control(api::ApiCommandResponse {
                status_code: 200,
                payload: Some(api::api_command_response::Payload::LoopControl(
                    api::LoopControlPayload {
                        outcome: Some(api::loop_control_payload::Outcome::Result(
                            api::loop_control_payload::Result {
                                status: status as i32,
                                command_id: command_id.to_string(),
                                loop_id: loop_id.to_string(),
                                activation_id: activation_id.to_string(),
                                activation_state: api::LoopActivationState::Succeeded as i32,
                                reason: (expected == "ignored")
                                    .then(|| "first_terminal_wins".to_owned()),
                            },
                        )),
                    },
                )),
            });
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = to_bytes(response.into_body(), 2048).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["status"], expected);
            assert_eq!(body["command_id"], command_id.to_string());
            assert_eq!(body["activation_state"], "succeeded");
        }

        let unknown = render_loop_control(api::ApiCommandResponse {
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
        });
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
        let bytes = to_bytes(unknown.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "loop_not_found");

        let conflict = render_loop_control(api::ApiCommandResponse {
            status_code: 409,
            payload: Some(api::api_command_response::Payload::LoopControl(
                api::LoopControlPayload {
                    outcome: Some(api::loop_control_payload::Outcome::IdempotencyConflict(
                        api::loop_control_payload::IdempotencyConflict {
                            message: "Idempotency-Key conflict".to_owned(),
                        },
                    )),
                },
            )),
        });
        assert_eq!(conflict.status(), StatusCode::CONFLICT);
        let bytes = to_bytes(conflict.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "idempotency_conflict");
    }
    #[test]
    fn loop_history_http_contract_is_cursor_paginated() {
        let document = super::openapi_value(super::openapi_document());
        let operation = &document["paths"]["/api/workflows/instances/{id}/loops/history"]["get"];
        let parameters = operation["parameters"].as_array().unwrap();
        assert!(parameters
            .iter()
            .any(|parameter| parameter["name"] == "cursor"));
        assert!(parameters
            .iter()
            .any(|parameter| parameter["name"] == "limit"));
        assert_eq!(
            operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/LoopHistoryPage"
        );
    }
    #[tokio::test]
    async fn trigger_admission_error_keeps_typed_code_and_specific_message() {
        let response = render_trigger(
            api::ApiCommandResponse {
                status_code: 409,
                payload: Some(api::api_command_response::Payload::Error(
                    api::ErrorPayload {
                        code: api::CommandErrorCode::GuestLeaseExpired as i32,
                        message: "Guest lease expired at 2030-01-01T00:00:00+00:00".to_owned(),
                    },
                )),
            },
            None,
        );
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "code": "GUEST_LEASE_EXPIRED",
                "error": "Guest lease expired at 2030-01-01T00:00:00+00:00",
            })
        );
    }
}
