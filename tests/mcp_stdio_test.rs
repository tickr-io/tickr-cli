#![cfg(not(madsim))]

use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    fs,
    future::Future,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::Stdio,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    body::{Body, Bytes},
    extract::{Request, State},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE, LOCATION},
        HeaderMap, HeaderValue, Method, StatusCode, Uri,
    },
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures_util::StreamExt;
use prost::Message;
use serde_json::{json, Value};
use sqlx::sqlite::SqlitePoolOptions;
use testcontainers_modules::{
    minio::MinIO,
    nats::{Nats, NatsServerCmd},
    postgres::Postgres,
    testcontainers::{core::ExecCommand, runners::AsyncRunner, ContainerAsync, ImageExt},
};
use tickr::{
    data_directory::DataDirectory,
    formation::{resolve_formation, CoordinationRole, FormationSelection, ALL_COORDINATION_ROLES},
    local_compaction::{LocalCompactionDrain, LocalCompactionStager},
    redis_acl_admission::{canonical_redis_operation_manifests, RedisCanonicalAclPolicy},
    redis_capacity::{calibrated_role_capacity, ROLE_MEMORY_LIMIT_NAME},
    redis_formation_identity::{
        RedisDurabilityConfiguration, RedisFormationAdmissionCandidate, RedisNamespaceIdentity,
        RedisRoleLimits,
    },
};
use tickr_migrations::backend::RepositoryFactory;
use tickr_migrations::compaction_quarantine_repository::QuarantineCompactionInput;
use tickr_migrations::sqlite_writer_options;
use tickr_proto::config::DataPlaneSql;
use tickr_proto::installation::installation_bootstrap::Variant as InstallationVariant;
use tickr_proto::installation::{
    AuthenticatedBootstrap, AuthenticationMode, ControlPlaneEndpoints, FormationProfile,
    InstallationBootstrap, InstallationCredential, TenantTier, TickrLiteCompatibility,
    INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
};
use tickr_proto::{
    archive as ap, patch as pp, signal as sp, task as tc, workflow as wf, ConductorRelayMessage,
    EntityType, RelayDelivery, RelaySettlement, RelaySettlementState,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::watch,
    task::JoinHandle,
    time::{timeout, Instant},
};
use tokio_util::sync::CancellationToken;

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const OPENAPI_ROUTE: &str = "/api-docs/openapi.json";
const REGISTER_ROUTE: &str = "/api/workflows/register";
const WORKFLOW_LIST_ROUTE: &str = "/api/workflows";
const WORKFLOW_DETAIL_ROUTE: &str = "/api/workflows/{workflow_id}";
const SIGNAL_STATUS_ROUTE: &str = "/api/signals/{signal_id}";
const TRIGGER_ROUTE: &str = "/api/workflows/{workflow_id}/trigger";
const WORKFLOW_INSTANCE_LIST_ROUTE: &str = "/api/workflows/{workflow_id}/instances";
const WORKFLOW_INSTANCE_ROUTE: &str = "/api/workflows/instances/{workflow_instance_id}";
const WORKFLOW_INSTANCE_CONTEXT_ROUTE: &str = "/api/workflows/instances/{id}/context";
const WORKFLOW_INSTANCE_EVENTS_ROUTE: &str = "/api/workflows/instances/{id}/events";
const TASK_INSTANCE_EVENTS_ROUTE: &str =
    "/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events";
const TASK_INSTANCE_LIST_ROUTE: &str = "/api/workflows/instances/{workflow_instance_id}/tasks";
const TASK_LOGS_ROUTE: &str =
    "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs";
const CANCEL_WORKFLOW_INSTANCE_ROUTE: &str =
    "/api/workflows/instances/{workflow_instance_id}/cancel";
const TASK_CANCEL_ROUTE: &str =
    "/api/workflows/instances/{workflow_instance_id}/tasks/{task_id}/cancel";
const TASK_CANCEL_OPENAPI_ROUTE: &str = "/api/workflows/instances/{id}/tasks/{task_id}/cancel";
const REPLAY_ROUTE: &str = "/api/workflows/instances/{source_workflow_instance_id}/replay";
const REPLAY_LIST_ROUTE: &str = "/api/workflows/instances/{source_workflow_instance_id}/replays";
const REPLAY_OPENAPI_ROUTE: &str = "/api/workflows/instances/{id}/replay";
const REPLAY_LIST_OPENAPI_ROUTE: &str = "/api/workflows/instances/{id}/replays";
const PATCH_ROUTE: &str = "/api/workflows/instances/{workflow_instance_id}/patch";
const PATCH_STATUS_ROUTE: &str = "/api/patches/{patch_id}";
const PATCH_SOURCE_ROUTE: &str = "/api/patches/{patch_key}/source";
const PATCH_OPENAPI_ROUTE: &str = "/api/workflows/instances/{id}/patch";
const PATCH_STATUS_OPENAPI_ROUTE: &str = "/api/patches/{patch_id}";
const PATCH_SOURCE_OPENAPI_ROUTE: &str = "/api/patches/{patch_key}/source";
const WORKFLOW_CALENDAR_ROUTE: &str = "/api/workflows/{workflow_id}/calendar";
const WORKFLOW_ACTIVATE_ROUTE: &str = "/api/workflows/{workflow_id}/activate";
const WORKFLOW_DEACTIVATE_ROUTE: &str = "/api/workflows/{workflow_id}/deactivate";
const TERMINAL_WORKFLOW_INSTANCES_ROUTE: &str = "/api/runs";
const COMPACTION_QUARANTINE_ROUTE: &str = "/api/compaction/quarantine";
const COMPACTION_REDRIVE_ROUTE: &str = "/api/compaction/quarantine/{quarantine_id}/redrive";
const COMPACTION_REDRIVE_OPENAPI_ROUTE: &str = "/api/compaction/quarantine/{id}/redrive";
const RESULT_TRUNCATED_HEADER: &str = "x-tickr-result-truncated";
const LIVE_DATA_AVAILABLE_HEADER: &str = "x-live-data-available";
const API_ENDPOINT_ENV: &str = "TICKR_MCP_API_ENDPOINT";
const API_BEARER_TOKEN_ENV: &str = "TICKR_MCP_API_BEARER_TOKEN";

async fn write_frame(stdin: &mut ChildStdin, frame: Value) {
    let mut encoded = serde_json::to_vec(&frame).expect("encode MCP request");
    encoded.push(b'\n');
    timeout(IO_TIMEOUT, stdin.write_all(&encoded))
        .await
        .expect("MCP request write timed out")
        .expect("write MCP request");
}

async fn read_frame(stdout: &mut BufReader<ChildStdout>) -> Value {
    let mut line = String::new();
    let bytes = timeout(IO_TIMEOUT, stdout.read_line(&mut line))
        .await
        .expect("MCP response read timed out")
        .expect("read MCP response");
    assert_ne!(bytes, 0, "MCP process closed stdout before responding");
    let frame: Value = serde_json::from_str(&line).expect("stdout must contain JSON frames only");
    assert_eq!(frame["jsonrpc"], "2.0");
    frame
}

async fn read_tool_frame(stdout: &mut BufReader<ChildStdout>, name: &str) -> Value {
    let mut line = String::new();
    let bytes = timeout(IO_TIMEOUT, stdout.read_line(&mut line))
        .await
        .unwrap_or_else(|_| panic!("MCP response read timed out for `{name}`"))
        .expect("read MCP tool response");
    assert_ne!(
        bytes, 0,
        "MCP process closed stdout before `{name}` responded"
    );
    let frame: Value = serde_json::from_str(&line).expect("stdout must contain JSON frames only");
    assert_eq!(frame["jsonrpc"], "2.0");
    frame
}

#[derive(Clone, Debug)]
struct CapturedRequest {
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Value,
}

enum FakeBody {
    Json(Value),
    Raw(Vec<u8>),
    Abort,
}

struct FakeResponse {
    status: StatusCode,
    body: FakeBody,
    location: Option<String>,
    truncated_header: Option<&'static str>,
    live_data_available_header: Option<&'static str>,
}

impl FakeResponse {
    fn json(status: StatusCode, body: Value) -> Self {
        Self {
            status,
            body: FakeBody::Json(body),
            location: None,
            truncated_header: None,
            live_data_available_header: None,
        }
    }

    fn raw(status: StatusCode, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            body: FakeBody::Raw(body.into()),
            location: None,
            truncated_header: None,
            live_data_available_header: None,
        }
    }

    fn abort(status: StatusCode) -> Self {
        Self {
            status,
            body: FakeBody::Abort,
            location: None,
            truncated_header: None,
            live_data_available_header: None,
        }
    }

    fn redirect(location: String, body: Value) -> Self {
        Self {
            status: StatusCode::TEMPORARY_REDIRECT,
            body: FakeBody::Json(body),
            location: Some(location),
            truncated_header: None,
            live_data_available_header: None,
        }
    }

    fn with_truncated_header(mut self, value: &'static str) -> Self {
        self.truncated_header = Some(value);
        self
    }

    fn with_live_data_available_header(mut self, value: &'static str) -> Self {
        self.live_data_available_header = Some(value);
        self
    }
}

fn compatible_openapi() -> Value {
    json!({
        "info": {"version": "0.2.0"},
        "components": {"schemas": {
            "WorkflowDefinitionStatus": {
                "type": "string",
                "enum": ["Active", "Inactive"]
            },
            "WorkflowStatusApplication": {
                "oneOf": [
                    {
                        "type": "object",
                        "properties": {"kind": {"type": "string", "enum": ["Applied"]}},
                        "required": ["kind"]
                    },
                    {
                        "type": "object",
                        "properties": {
                            "kind": {"type": "string", "enum": ["Superseded"]},
                            "current_version": {"type": "integer", "format": "int64"}
                        },
                        "required": ["current_version", "kind"]
                    }
                ]
            },
            "WorkflowStatusResponse": {
                "type": "object",
                "properties": {
                    "application": {"$ref": "#/components/schemas/WorkflowStatusApplication"},
                    "created": {"type": "boolean"},
                    "effect_id": {"type": "string"},
                    "status": {"$ref": "#/components/schemas/WorkflowDefinitionStatus"},
                    "workflow_id": {"type": "string"},
                    "workflow_version": {"type": "integer", "format": "int64"}
                },
                "required": [
                    "application",
                    "created",
                    "effect_id",
                    "status",
                    "workflow_id",
                    "workflow_version"
                ]
            }
        }},
        "paths": {
            "/api/workflows": {
                "get": {"parameters": [{"in": "query", "name": "limit"}]}
            },
            "/api/workflows/{workflow_id}": {
                "get": {"parameters": [{"in": "query", "name": "version"}]}
            },
            "/api/signals/{signal_id}": {"get": {}},
            "/api/workflows/register": {"post": {}},
            "/api/workflows/{workflow_id}/trigger": {"post": {}},
            WORKFLOW_ACTIVATE_ROUTE: {
                "post": {"responses": {"200": {"content": {
                    "application/json": {"schema": {
                        "$ref": "#/components/schemas/WorkflowStatusResponse"
                    }}
                }}}}
            },
            WORKFLOW_DEACTIVATE_ROUTE: {
                "post": {"responses": {"200": {"content": {
                    "application/json": {"schema": {
                        "$ref": "#/components/schemas/WorkflowStatusResponse"
                    }}
                }}}}
            },
            "/api/workflows/{id}/instances": {
                "get": {"parameters": [{"in": "query", "name": "limit"}]}
            },
            "/api/workflows/instances/{id}": {"get": {}},
        "/api/workflows/instances/{id}/context": {"get": {}},
            "/api/workflows/instances/{id}/events": {
                "get": {"parameters": [
                    {"in": "query", "name": "occurred_after"},
                    {"in": "query", "name": "occurred_before"},
                    {"in": "query", "name": "category"},
                    {"in": "query", "name": "event_type"},
                    {"in": "query", "name": "attention"},
                    {"in": "query", "name": "workflow_id"},
                    {"in": "query", "name": "task_instance_id"},
                    {"in": "query", "name": "edge_id"},
                    {"in": "query", "name": "signal_id"},
                    {"in": "query", "name": "patch_id"},
                    {"in": "query", "name": "cursor"}
                ]}
            },
            "/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events": {
                "get": {"parameters": [
                    {"in": "query", "name": "occurred_after"},
                    {"in": "query", "name": "occurred_before"},
                    {"in": "query", "name": "category"},
                    {"in": "query", "name": "event_type"},
                    {"in": "query", "name": "attention"},
                    {"in": "query", "name": "workflow_id"},
                    {"in": "query", "name": "edge_id"},
                    {"in": "query", "name": "signal_id"},
                    {"in": "query", "name": "patch_id"},
                    {"in": "query", "name": "cursor"}
                ]}
            },
            "/api/workflows/instances/{id}/tasks": {
                "get": {"parameters": [{"in": "query", "name": "limit"}]}
            },
            "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs": {
                "get": {}
            },
        "/api/workflows/instances/{id}/cancel": {"post": {}},
        TASK_CANCEL_OPENAPI_ROUTE: {
            "post": {"parameters": [{
                "in": "header",
                "name": "Idempotency-Key",
                "required": false,
                "schema": {"type": "string"}
            }]}
        },
        REPLAY_OPENAPI_ROUTE: {"post": {}},
        REPLAY_LIST_OPENAPI_ROUTE: {"get": {}},
        PATCH_OPENAPI_ROUTE: {"post": {}},
        PATCH_STATUS_OPENAPI_ROUTE: {"get": {}},
        PATCH_SOURCE_OPENAPI_ROUTE: {"get": {}},
        "/api/workflows/{id}/calendar": {
            "get": {"parameters": [
                {"in": "query", "name": "year"},
                {"in": "query", "name": "tz"}
            ]}
        },
        "/api/runs": {
            "get": {"parameters": [
                {"in": "query", "name": "workflow_id"},
                {"in": "query", "name": "state"},
                {"in": "query", "name": "scheduled_from"},
                {"in": "query", "name": "scheduled_to"},
                {"in": "query", "name": "cursor"},
                {"in": "query", "name": "limit"}
            ]}
        },
        COMPACTION_QUARANTINE_ROUTE: {
            "get": {"parameters": [
                {"in": "query", "name": "state"},
                {"in": "query", "name": "cursor"},
                {"in": "query", "name": "limit"}
            ]}
        },
        COMPACTION_REDRIVE_OPENAPI_ROUTE: {
            "post": {"parameters": [{
                "in": "header",
                "name": "Idempotency-Key",
                "required": true,
                "schema": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 200
                }
            }]}
        }
        }
    })
}

#[derive(Default)]
struct FakeApiState {
    openapi_responses: VecDeque<FakeResponse>,
    register_responses: VecDeque<FakeResponse>,
    workflow_list_responses: VecDeque<FakeResponse>,
    workflow_detail_responses: VecDeque<FakeResponse>,
    signal_status_responses: VecDeque<FakeResponse>,
    workflow_instance_list_responses: VecDeque<FakeResponse>,
    workflow_instance_responses: VecDeque<FakeResponse>,
    workflow_instance_context_responses: VecDeque<FakeResponse>,
    task_instance_list_responses: VecDeque<FakeResponse>,
    task_log_responses: VecDeque<FakeResponse>,
    trigger_responses: VecDeque<FakeResponse>,
    cancel_responses: VecDeque<FakeResponse>,
    workflow_calendar_responses: VecDeque<FakeResponse>,
    terminal_workflow_instance_responses: VecDeque<FakeResponse>,
    event_history_responses: VecDeque<FakeResponse>,
    replay_responses: VecDeque<FakeResponse>,
    replay_list_responses: VecDeque<FakeResponse>,
    patch_responses: VecDeque<FakeResponse>,
    patch_status_responses: VecDeque<FakeResponse>,
    patch_source_responses: VecDeque<FakeResponse>,
    compaction_quarantine_responses: VecDeque<FakeResponse>,
    compaction_redrive_responses: VecDeque<FakeResponse>,
    workflow_status_responses: VecDeque<FakeResponse>,
    requests: Vec<CapturedRequest>,
}

struct FakeApi {
    endpoint: String,
    state: Arc<Mutex<FakeApiState>>,
    server: JoinHandle<()>,
}

impl FakeApi {
    async fn spawn(register_responses: Vec<FakeResponse>) -> Self {
        Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            register_responses,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    async fn spawn_with_workflow_lists(workflow_list_responses: Vec<FakeResponse>) -> Self {
        Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            workflow_list_responses,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    async fn spawn_with_workflow_details(workflow_detail_responses: Vec<FakeResponse>) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .workflow_detail_responses = workflow_detail_responses.into();
        api
    }

    async fn spawn_with_signal_statuses(signal_status_responses: Vec<FakeResponse>) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .signal_status_responses = signal_status_responses.into();
        api
    }

    async fn spawn_with_workflow_instance_contexts(
        workflow_instance_context_responses: Vec<FakeResponse>,
    ) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .workflow_instance_context_responses = workflow_instance_context_responses.into();
        api
    }

    async fn spawn_with_event_history(event_history_responses: Vec<FakeResponse>) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .event_history_responses = event_history_responses.into();
        api
    }
    async fn spawn_with_operational_reads(
        workflow_calendar_responses: Vec<FakeResponse>,
        terminal_workflow_instance_responses: Vec<FakeResponse>,
    ) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        {
            let mut state = api.state.lock().expect("fake API state lock");
            state.workflow_calendar_responses = workflow_calendar_responses.into();
            state.terminal_workflow_instance_responses =
                terminal_workflow_instance_responses.into();
        }
        api
    }

    async fn spawn_with_workflow_instance_lists(
        workflow_instance_list_responses: Vec<FakeResponse>,
    ) -> Self {
        Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            workflow_instance_list_responses,
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    async fn spawn_with_task_instance_lists(
        task_instance_list_responses: Vec<FakeResponse>,
    ) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .task_instance_list_responses = task_instance_list_responses.into();
        api
    }

    async fn spawn_with_task_logs(task_log_responses: Vec<FakeResponse>) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .task_log_responses = task_log_responses.into();
        api
    }

    async fn spawn_with_triggers(trigger_responses: Vec<FakeResponse>) -> Self {
        Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            trigger_responses,
            Vec::new(),
        )
        .await
    }

    async fn spawn_with_cancels(cancel_responses: Vec<FakeResponse>) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        api.state
            .lock()
            .expect("fake API state lock")
            .cancel_responses = cancel_responses.into();
        api
    }

    async fn spawn_with_replays(
        replay_responses: Vec<FakeResponse>,
        replay_list_responses: Vec<FakeResponse>,
    ) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        {
            let mut state = api.state.lock().expect("fake API state lock");
            state.replay_responses = replay_responses.into();
            state.replay_list_responses = replay_list_responses.into();
        }
        api
    }

    async fn spawn_with_patches(
        patch_responses: Vec<FakeResponse>,
        patch_status_responses: Vec<FakeResponse>,
        patch_source_responses: Vec<FakeResponse>,
    ) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        {
            let mut state = api.state.lock().expect("fake API state lock");
            state.patch_responses = patch_responses.into();
            state.patch_status_responses = patch_status_responses.into();
            state.patch_source_responses = patch_source_responses.into();
        }
        api
    }

    async fn spawn_with_compaction(
        quarantine_responses: Vec<FakeResponse>,
        redrive_responses: Vec<FakeResponse>,
    ) -> Self {
        let api = Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        {
            let mut state = api.state.lock().expect("fake API state lock");
            state.compaction_quarantine_responses = quarantine_responses.into();
            state.compaction_redrive_responses = redrive_responses.into();
        }
        api
    }

    async fn spawn_with_openapi(
        openapi_responses: Vec<FakeResponse>,
        register_responses: Vec<FakeResponse>,
    ) -> Self {
        Self::spawn_with_routes(
            openapi_responses,
            register_responses,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    async fn spawn_with_workflow_instances(workflow_instance_responses: Vec<FakeResponse>) -> Self {
        Self::spawn_with_routes(
            vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            workflow_instance_responses,
        )
        .await
    }

    async fn spawn_with_routes(
        openapi_responses: Vec<FakeResponse>,
        register_responses: Vec<FakeResponse>,
        workflow_list_responses: Vec<FakeResponse>,
        workflow_instance_list_responses: Vec<FakeResponse>,
        trigger_responses: Vec<FakeResponse>,
        workflow_instance_responses: Vec<FakeResponse>,
    ) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind fake API");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("fake API local address")
        );
        let state = Arc::new(Mutex::new(FakeApiState {
            openapi_responses: openapi_responses.into(),
            register_responses: register_responses.into(),
            workflow_list_responses: workflow_list_responses.into(),
            workflow_detail_responses: VecDeque::new(),
            signal_status_responses: VecDeque::new(),
            workflow_instance_list_responses: workflow_instance_list_responses.into(),
            trigger_responses: trigger_responses.into(),
            workflow_instance_responses: workflow_instance_responses.into(),
            workflow_instance_context_responses: VecDeque::new(),
            event_history_responses: VecDeque::new(),
            task_instance_list_responses: VecDeque::new(),
            task_log_responses: VecDeque::new(),
            cancel_responses: VecDeque::new(),
            workflow_calendar_responses: VecDeque::new(),
            terminal_workflow_instance_responses: VecDeque::new(),
            replay_responses: VecDeque::new(),
            replay_list_responses: VecDeque::new(),
            patch_responses: VecDeque::new(),
            patch_status_responses: VecDeque::new(),
            patch_source_responses: VecDeque::new(),
            compaction_quarantine_responses: VecDeque::new(),
            compaction_redrive_responses: VecDeque::new(),
            workflow_status_responses: VecDeque::new(),
            requests: Vec::new(),
        }));
        let app = Router::new()
            .route(OPENAPI_ROUTE, get(fake_openapi))
            .route(REGISTER_ROUTE, post(fake_register))
            .route(WORKFLOW_LIST_ROUTE, get(fake_list_workflows))
            .route(WORKFLOW_DETAIL_ROUTE, get(fake_get_workflow))
            .route(SIGNAL_STATUS_ROUTE, get(fake_get_signal_status))
            .route(
                WORKFLOW_INSTANCE_LIST_ROUTE,
                get(fake_list_workflow_instances),
            )
            .route(TASK_INSTANCE_LIST_ROUTE, get(fake_list_task_instances))
            .route(TASK_LOGS_ROUTE, get(fake_get_task_logs))
            .route(TRIGGER_ROUTE, post(fake_trigger))
            .route(WORKFLOW_ACTIVATE_ROUTE, post(fake_workflow_status))
            .route(WORKFLOW_DEACTIVATE_ROUTE, post(fake_workflow_status))
            .route(WORKFLOW_INSTANCE_ROUTE, get(fake_get_workflow_instance))
            .route(
                WORKFLOW_INSTANCE_CONTEXT_ROUTE,
                get(fake_get_workflow_instance_context),
            )
            .route(WORKFLOW_INSTANCE_EVENTS_ROUTE, get(fake_list_scoped_events))
            .route(TASK_INSTANCE_EVENTS_ROUTE, get(fake_list_scoped_events))
            .route(CANCEL_WORKFLOW_INSTANCE_ROUTE, post(fake_cancel))
            .route(TASK_CANCEL_ROUTE, post(fake_cancel))
            .route(REPLAY_ROUTE, post(fake_replay))
            .route(REPLAY_LIST_ROUTE, get(fake_list_replays))
            .route(PATCH_ROUTE, post(fake_patch))
            .route(PATCH_STATUS_ROUTE, get(fake_get_patch_status))
            .route(PATCH_SOURCE_ROUTE, get(fake_get_patch_source))
            .route(WORKFLOW_CALENDAR_ROUTE, get(fake_get_workflow_calendar))
            .route(
                TERMINAL_WORKFLOW_INSTANCES_ROUTE,
                get(fake_list_terminal_workflow_instances),
            )
            .route(
                COMPACTION_QUARANTINE_ROUTE,
                get(fake_list_compaction_quarantine),
            )
            .route(
                COMPACTION_REDRIVE_ROUTE,
                post(fake_redrive_compaction_quarantine),
            )
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve fake API");
        });
        Self {
            endpoint,
            state,
            server,
        }
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        self.state
            .lock()
            .expect("fake API state lock")
            .requests
            .clone()
    }
}

impl Drop for FakeApi {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn fake_openapi(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state.openapi_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra OpenAPI request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_register(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = serde_json::from_slice(&body).expect("Register request JSON");
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state.register_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Register request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_trigger(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = serde_json::from_slice(&body).expect("Trigger request JSON");
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state.trigger_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Trigger request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_cancel(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = serde_json::from_slice(&body).expect("Cancel request JSON");
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state.cancel_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Cancel request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_replay(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = serde_json::from_slice(&body).expect("Replay request JSON");
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state.replay_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "unexpected extra replay request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_list_replays(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state.replay_list_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "unexpected extra replay reverse-link request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_patch(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = serde_json::from_slice(&body).expect("Patch request JSON");
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state.patch_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "unexpected extra Patch submission request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_get_patch_status(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state.patch_status_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "unexpected extra Patch status request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_get_patch_source(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state.patch_source_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "unexpected extra Patch source request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_list_compaction_quarantine(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state
            .compaction_quarantine_responses
            .pop_front()
            .unwrap_or_else(|| {
                FakeResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error": "unexpected extra Compaction-quarantine list request"}),
                )
            })
    };
    render_fake_response(response)
}

async fn fake_redrive_compaction_quarantine(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).expect("Compaction-quarantine redrive request JSON")
    };
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state
            .compaction_redrive_responses
            .pop_front()
            .unwrap_or_else(|| {
                FakeResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error": "unexpected extra Compaction-quarantine redrive request"}),
                )
            })
    };
    render_fake_response(response)
}

async fn fake_workflow_status(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = if body.is_empty() {
        Value::Null
    } else {
        Value::String(String::from_utf8_lossy(&body).into_owned())
    };
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body,
        });
        state
            .workflow_status_responses
            .pop_front()
            .unwrap_or_else(|| {
                FakeResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error": "unexpected extra Workflow status request"}),
                )
            })
    };
    render_fake_response(response)
}

async fn fake_list_workflows(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .workflow_list_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Workflow list request"}),
            )
        });
    render_fake_response(response)
}

async fn fake_get_workflow(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .workflow_detail_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Workflow detail request"}),
            )
        });
    render_fake_response(response)
}

async fn fake_get_signal_status(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .signal_status_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Signal status request"}),
            )
        });
    render_fake_response(response)
}

async fn fake_get_workflow_instance_context(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .workflow_instance_context_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Workflow-instance context request"}),
            )
        });
    render_fake_response(response)
}

async fn fake_list_scoped_events(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .event_history_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra scoped Server event request"}),
            )
        });
    render_fake_response(response)
}
async fn fake_get_workflow_calendar(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .workflow_calendar_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Workflow calendar request"}),
            )
        });
    render_fake_response(response)
}

async fn fake_list_terminal_workflow_instances(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut state = state.lock().expect("fake API state lock");
    state.requests.push(CapturedRequest {
        method,
        uri,
        headers,
        body: Value::Null,
    });
    let response = state
        .terminal_workflow_instance_responses
        .pop_front()
        .unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra terminal Workflow-instance request"}),
            )
        });
    render_fake_response(response)
}

async fn fake_list_workflow_instances(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state
            .workflow_instance_list_responses
            .pop_front()
            .unwrap_or_else(|| {
                FakeResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"message": "unexpected extra Workflow-instance list request"}),
                )
            })
    };
    render_fake_response(response)
}

async fn fake_list_task_instances(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state
            .task_instance_list_responses
            .pop_front()
            .unwrap_or_else(|| {
                FakeResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"message": "unexpected extra Task-instance list request"}),
                )
            })
    };
    render_fake_response(response)
}

async fn fake_get_task_logs(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state.task_log_responses.pop_front().unwrap_or_else(|| {
            FakeResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"message": "unexpected extra Task-instance Log request"}),
            )
        })
    };
    render_fake_response(response)
}

async fn fake_get_workflow_instance(
    State(state): State<Arc<Mutex<FakeApiState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = {
        let mut state = state.lock().expect("fake API state lock");
        state.requests.push(CapturedRequest {
            method,
            uri,
            headers,
            body: Value::Null,
        });
        state
            .workflow_instance_responses
            .pop_front()
            .unwrap_or_else(|| {
                FakeResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"message": "unexpected extra Workflow-instance detail request"}),
                )
            })
    };
    render_fake_response(response)
}

fn render_fake_response(response: FakeResponse) -> Response {
    let FakeResponse {
        status,
        body,
        location,
        truncated_header,
        live_data_available_header,
    } = response;
    let mut rendered = match body {
        FakeBody::Json(body) => (status, Json(body)).into_response(),
        FakeBody::Raw(body) => (status, body).into_response(),
        FakeBody::Abort => {
            let stream = futures_util::stream::once(async {
                Err::<Bytes, std::io::Error>(std::io::Error::other(
                    "fake API aborted response body",
                ))
            });
            let mut response = Response::new(Body::from_stream(stream));
            *response.status_mut() = status;
            response
        }
    };
    if let Some(location) = location {
        rendered.headers_mut().insert(
            LOCATION,
            HeaderValue::from_str(&location).expect("valid fake redirect location"),
        );
    }
    if let Some(value) = truncated_header {
        rendered
            .headers_mut()
            .insert(RESULT_TRUNCATED_HEADER, HeaderValue::from_static(value));
    }
    if let Some(value) = live_data_available_header {
        rendered
            .headers_mut()
            .insert(LIVE_DATA_AVAILABLE_HEADER, HeaderValue::from_static(value));
    }
    rendered
}

struct McpChild {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: ChildStderr,
    launch_arguments: Vec<String>,
    launch_environment: Vec<&'static str>,
}

impl McpChild {
    async fn spawn(
        cli_endpoint: Option<&str>,
        environment_endpoint: Option<&str>,
        bearer_token: Option<&str>,
    ) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        let mut launch_arguments = vec!["mcp".to_owned()];
        let mut launch_environment = Vec::new();
        command
            .arg("mcp")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(endpoint) = cli_endpoint {
            command.arg("--api-endpoint").arg(endpoint);
            launch_arguments.extend(["--api-endpoint".to_owned(), endpoint.to_owned()]);
        }
        if let Some(endpoint) = environment_endpoint {
            command.env(API_ENDPOINT_ENV, endpoint);
            launch_environment.push(API_ENDPOINT_ENV);
        }
        if let Some(bearer_token) = bearer_token {
            command.env(API_BEARER_TOKEN_ENV, bearer_token);
            launch_environment.push(API_BEARER_TOKEN_ENV);
        }

        let mut child = command.spawn().expect("launch tickr-cli MCP facade");
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let stderr = child.stderr.take().expect("piped stderr");
        Self {
            child,
            stdin,
            stdout,
            stderr,
            launch_arguments,
            launch_environment,
        }
    }

    fn assert_facade_only_launch(&self, endpoint: &str) {
        assert_eq!(
            self.launch_arguments,
            ["mcp", "--api-endpoint", endpoint],
            "MCP facade must launch only as an API client"
        );
        assert!(
            self.launch_environment.is_empty(),
            "MCP facade received unexpected process configuration: {:?}",
            self.launch_environment
        );
    }

    async fn initialize(&mut self) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {},
                    "clientInfo": {"name": "tickr-wire-test", "version": "1"}
                }
            }),
        )
        .await;
        let initialized = read_frame(&mut self.stdout).await;
        write_frame(
            &mut self.stdin,
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        )
        .await;
        initialized
    }

    async fn list_tools(&mut self, id: u64) -> Value {
        write_frame(
            &mut self.stdin,
            json!({"jsonrpc": "2.0", "id": id, "method": "tools/list", "params": {}}),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn call_tool(&mut self, id: u64, name: &str, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": name,
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_tool_frame(&mut self.stdout, name).await
    }

    async fn register_workflow(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "register_workflow",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn trigger_workflow(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "trigger_workflow",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn cancel_workflow_instance(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "cancel_workflow_instance",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn cancel_task(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "cancel_task", arguments).await
    }

    async fn replay_workflow_instance(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "replay_workflow_instance", arguments)
            .await
    }

    async fn list_workflow_instance_replays(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "list_workflow_instance_replays", arguments)
            .await
    }

    async fn patch_workflow_instance(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "patch_workflow_instance", arguments)
            .await
    }

    async fn get_patch_status(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "get_patch_status", arguments).await
    }

    async fn get_patch_source(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "get_patch_source", arguments).await
    }

    async fn list_workflows(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "list_workflows",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn get_workflow(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "get_workflow", arguments).await
    }

    async fn get_signal(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "get_signal", arguments).await
    }

    async fn get_workflow_instance_context(&mut self, id: u64, arguments: Value) -> Value {
        self.call_tool(id, "get_workflow_instance_context", arguments)
            .await
    }

    async fn list_workflow_instances(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "list_workflow_instances",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn list_task_instances(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "list_task_instances",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn get_task_logs(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "get_task_logs",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn get_workflow_instance(&mut self, id: u64, arguments: Value) -> Value {
        write_frame(
            &mut self.stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "get_workflow_instance",
                    "arguments": arguments
                }
            }),
        )
        .await;
        read_frame(&mut self.stdout).await
    }

    async fn finish(mut self) -> (String, String) {
        drop(self.stdin);
        let status = timeout(IO_TIMEOUT, self.child.wait())
            .await
            .expect("MCP process did not stop after EOF")
            .expect("wait for MCP process");
        assert!(status.success(), "MCP process exited with {status}");

        let mut remaining_stdout = String::new();
        self.stdout
            .read_to_string(&mut remaining_stdout)
            .await
            .expect("drain stdout");
        for line in remaining_stdout.lines().filter(|line| !line.is_empty()) {
            let frame: Value =
                serde_json::from_str(line).expect("stdout contains only JSON frames");
            assert_eq!(frame["jsonrpc"], "2.0");
        }

        let mut diagnostics = String::new();
        self.stderr
            .read_to_string(&mut diagnostics)
            .await
            .expect("read diagnostics");
        (remaining_stdout, diagnostics)
    }
}

fn assert_register_tool(tool: &Value) {
    assert_eq!(tool["name"], "register_workflow");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("mutates Data-plane state"));
    assert!(description.contains("no Idempotency-Key semantics"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(tool["inputSchema"]["required"], json!(["nickel_source"]));
    assert_eq!(
        tool["inputSchema"]["properties"]["nickel_source"]["type"],
        "string"
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["namespace"]["type"],
        "string"
    );
    assert!(
        tool["inputSchema"]["properties"]["nickel_source"]["description"]
            .as_str()
            .is_some_and(|description| description.contains("512 KiB"))
    );
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], false);
}

fn assert_trigger_workflow_tool(tool: &Value) {
    assert_eq!(tool["name"], "trigger_workflow");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("mutates Data-plane state"));
    assert!(description.contains("caller-supplied Idempotency-Key"));
    assert!(description.contains("never retries automatically"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_id", "idempotency_key"])
    );
    let properties = &tool["inputSchema"]["properties"];
    assert_eq!(properties["workflow_id"]["format"], "uuid");
    assert_eq!(properties["idempotency_key"]["minLength"], 1);
    assert_eq!(properties["scheduled_at"]["format"], "date-time");
    assert_eq!(properties["inputs"]["type"], "object");
    assert_eq!(properties["name"]["maxLength"], 200);
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_cancel_workflow_instance_tool(tool: &Value) {
    assert_eq!(tool["name"], "cancel_workflow_instance");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("mutates Data-plane state"));
    assert!(description.contains("caller-supplied Idempotency-Key"));
    assert!(description.contains("never retries automatically"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_instance_id", "idempotency_key"])
    );
    let properties = &tool["inputSchema"]["properties"];
    assert_eq!(properties["workflow_instance_id"]["format"], "uuid");
    assert_eq!(properties["idempotency_key"]["minLength"], 1);
    assert!(properties["note"]["description"]
        .as_str()
        .is_some_and(|description| description.contains("4 KiB")));
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_cancel_task_tool(tool: &Value) {
    assert_eq!(tool["name"], "cancel_task");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("mutates Data-plane state"));
    assert!(description.contains("Caller-supplied Idempotency-Key"));
    assert!(description.contains("never retries automatically"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_instance_id", "task_id", "idempotency_key"])
    );
    let properties = &tool["inputSchema"]["properties"];
    assert_eq!(properties["workflow_instance_id"]["format"], "uuid");
    assert_eq!(properties["task_id"]["format"], "uuid");
    assert_eq!(properties["idempotency_key"]["minLength"], 1);
    assert!(properties["note"]["description"]
        .as_str()
        .is_some_and(|description| description.contains("4 KiB")));
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_replay_workflow_instance_tool(tool: &Value) {
    assert_eq!(tool["name"], "replay_workflow_instance");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("mutates Data-plane state"));
    assert!(description.contains("Caller-supplied idempotency key"));
    assert!(description.contains("never retries automatically"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["source_workflow_instance_id", "idempotency_key"])
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("Replay properties");
    assert_eq!(properties["source_workflow_instance_id"]["format"], "uuid");
    assert_eq!(properties["idempotency_key"]["minLength"], 1);
    assert_eq!(properties["resume_from"]["items"]["format"], "uuid");
    assert_eq!(properties["name"]["maxLength"], 200);
    assert_eq!(properties["inputs"]["type"], "object");
    assert_eq!(properties["inputs"]["additionalProperties"], true);
    for rejected_property in [
        "replay_seed",
        "ctx_scope",
        "task_outputs",
        "carried_state",
        "workflow_instance_id",
    ] {
        assert!(!properties.contains_key(rejected_property));
    }
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_list_workflow_instance_replays_tool(tool: &Value) {
    assert_eq!(tool["name"], "list_workflow_instance_replays");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("canonical newest-first replay reverse links"));
    assert!(description.contains("read-only"));
    assert!(description.contains("no polling"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["source_workflow_instance_id"])
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["source_workflow_instance_id"]["format"],
        "uuid"
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_patch_workflow_instance_tool(tool: &Value) {
    assert_eq!(tool["name"], "patch_workflow_instance");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("destructive"));
    assert!(description.contains("non-idempotent"));
    assert!(description.contains("no idempotency key"));
    assert!(description.contains("sent exactly once"));
    assert!(description.contains("ambiguous transport failure"));
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_instance_id", "nickel_source"])
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["workflow_instance_id"]["format"],
        "uuid"
    );
    assert!(
        tool["inputSchema"]["properties"]["nickel_source"]["description"]
            .as_str()
            .is_some_and(|description| description.contains("512 KiB"))
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], false);
}

fn assert_get_patch_status_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_patch_status");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("fresh API component GET"));
    assert!(description.contains("read-only"));
    assert!(description.contains("no polling"));
    assert_eq!(tool["inputSchema"]["required"], json!(["patch_id"]));
    assert_eq!(
        tool["inputSchema"]["properties"]["patch_id"]["format"],
        "uuid"
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_get_patch_source_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_patch_source");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("retained authored source"));
    assert!(description.contains("fresh API component GET"));
    assert!(description.contains("never clips"));
    assert_eq!(tool["inputSchema"]["required"], json!(["patch_key"]));
    assert_eq!(
        tool["inputSchema"]["properties"]["patch_key"]["format"],
        "uuid"
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_list_compaction_quarantine_tool(tool: &Value) {
    assert_eq!(tool["name"], "list_compaction_quarantine");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("read-only"));
    assert!(description.contains("opaque continuation"));
    assert!(description.contains("without"));
    assert!(description.contains("CompactionEnvelope bytes"));
    assert_eq!(
        tool["inputSchema"]["properties"]["state"]["enum"],
        json!([
            "quarantined",
            "redrive-pending",
            "redriving",
            "recovered",
            "redrive-failed"
        ])
    );
    assert_eq!(tool["inputSchema"]["properties"]["cursor"]["minLength"], 1);
    assert_eq!(tool["inputSchema"]["properties"]["limit"]["minimum"], 1);
    assert_eq!(tool["inputSchema"]["properties"]["limit"]["maximum"], 100);
    assert_eq!(tool["inputSchema"]["properties"]["limit"]["default"], 50);
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_redrive_compaction_quarantine_tool(tool: &Value) {
    assert_eq!(tool["name"], "redrive_compaction_quarantine");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("destructive"));
    assert!(description.contains("Idempotency-Key"));
    assert!(description.contains("never retried automatically"));
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["quarantine_id", "idempotency_key"])
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["quarantine_id"]["format"],
        "uuid"
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["idempotency_key"]["minLength"],
        1
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["idempotency_key"]["maxLength"],
        200
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], true);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_workflow_status_tool(tool: &Value, expected_name: &str) {
    assert_eq!(tool["name"], expected_name);
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("status-version POST"));
    assert!(description.contains("sends no body or idempotency key"));
    assert!(description.contains("never retries"));
    assert_eq!(tool["inputSchema"]["required"], json!(["workflow_id"]));
    assert_eq!(
        tool["inputSchema"]["properties"]["workflow_id"]["format"],
        "uuid"
    );
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(tool["annotations"]["readOnlyHint"], false);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_list_workflows_tool(tool: &Value) {
    assert_eq!(tool["name"], "list_workflows");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("fresh bounded canonical Workflow projection"));
    assert!(description.contains("read-only"));
    assert!(description.contains("no polling"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(tool["inputSchema"]["required"], json!([]));
    let limit = &tool["inputSchema"]["properties"]["limit"];
    assert_eq!(limit["type"], "integer");
    assert_eq!(limit["minimum"], 1);
    assert_eq!(limit["maximum"], 200);
    assert_eq!(limit["default"], 50);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_get_workflow_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_workflow");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("exact Workflow definition"));
    assert!(description.contains("read-only"));
    assert!(description.contains("fresh detail GET"));
    assert!(description.contains("Nickel source"));
    assert_eq!(tool["inputSchema"]["required"], json!(["workflow_id"]));
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("Workflow detail properties");
    assert_eq!(properties["workflow_id"]["type"], "string");
    assert_eq!(properties["workflow_id"]["format"], "uuid");
    assert_eq!(properties["version"]["type"], "integer");
    assert_eq!(properties["version"]["minimum"], 1);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}
fn assert_get_workflow_calendar_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_workflow_calendar");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("bounded calendar year"));
    assert!(description.contains("read-only"));
    assert!(description.contains("fresh"));
    assert!(description.contains("no polling"));
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_id", "year"])
    );
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("Workflow calendar properties");
    assert_eq!(properties["workflow_id"]["format"], "uuid");
    assert_eq!(properties["year"]["type"], "integer");
    assert_eq!(properties["tz"]["type"], "string");
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
    assert_sealed_input_schema(tool, &["workflow_id", "year", "tz"]);
}

fn assert_list_terminal_workflow_instances_tool(tool: &Value) {
    assert_eq!(tool["name"], "list_terminal_workflow_instances");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("terminal Workflow-instance page"));
    assert!(description.contains("read-only"));
    assert!(description.contains("opaque continuation"));
    assert!(description.contains("complete snapshot-consistent history"));
    assert_eq!(tool["inputSchema"]["required"], json!([]));
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("terminal Workflow-instance properties");
    assert_eq!(properties["workflow_id"]["format"], "uuid");
    assert_eq!(
        properties["state"]["enum"],
        json!(["Completed", "Failed", "Cancelled"])
    );
    assert_eq!(properties["scheduled_from"]["format"], "date-time");
    assert_eq!(properties["scheduled_to"]["format"], "date-time");
    assert_eq!(properties["cursor"]["minLength"], 1);
    assert_eq!(properties["limit"]["minimum"], 1);
    assert_eq!(properties["limit"]["maximum"], 100);
    assert_eq!(properties["limit"]["default"], 50);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
    assert_sealed_input_schema(
        tool,
        &[
            "workflow_id",
            "state",
            "scheduled_from",
            "scheduled_to",
            "cursor",
            "limit",
        ],
    );
}

fn assert_get_signal_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_signal");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("Signal"));
    assert!(description.contains("canonical audit status"));
    assert!(description.contains("fresh"));
    assert!(description.contains("read-only"));
    assert!(description.contains("without polling or follow-up reads"));
    assert_eq!(tool["inputSchema"]["required"], json!(["signal_id"]));
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("Signal status properties");
    assert_eq!(properties["signal_id"]["type"], "string");
    assert_eq!(properties["signal_id"]["format"], "uuid");
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_get_workflow_instance_context_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_workflow_instance_context");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("Workflow instance"));
    assert!(description.contains("tickr-ctx scope projection"));
    assert!(description.contains("fresh"));
    assert!(description.contains("read-only"));
    assert!(description.contains("without polling, caching, or follow-up reads"));
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_instance_id"])
    );
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("Workflow-instance context properties");
    assert_eq!(properties["workflow_instance_id"]["type"], "string");
    assert_eq!(properties["workflow_instance_id"]["format"], "uuid");
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_scoped_events_tool(tool: &Value, name: &str, task_instance_required: bool) {
    assert_eq!(tool["name"], name);
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("Server event page"));
    assert!(description.contains("read-only"));
    assert!(description.contains("client-side post-filtering"));
    let expected_required = if task_instance_required {
        json!(["workflow_instance_id", "task_instance_id"])
    } else {
        json!(["workflow_instance_id"])
    };
    assert_eq!(tool["inputSchema"]["required"], expected_required);
    let properties = tool["inputSchema"]["properties"]
        .as_object()
        .expect("scoped Server event properties");
    for identity in [
        "workflow_instance_id",
        "task_instance_id",
        "workflow_id",
        "edge_id",
        "signal_id",
        "patch_id",
    ] {
        assert_eq!(properties[identity]["type"], "string");
        assert_eq!(properties[identity]["format"], "uuid");
    }
    assert_eq!(properties["occurred_after"]["format"], "date-time");
    assert_eq!(properties["occurred_before"]["format"], "date-time");
    assert_eq!(
        properties["category"]["items"]["enum"],
        json!(["Workflow", "Task", "Gate"])
    );
    assert_eq!(
        properties["event_type"]["items"]["enum"],
        json!([
            "CreateWorkflowInstance",
            "CancelWorkflowInstance",
            "WorkflowSubmitted",
            "WorkflowInstanceCreated",
            "WorkflowTriggered",
            "WorkflowCompleted",
            "WorkflowFailed",
            "WorkflowCancelled",
            "WorkflowInstancePatched",
            "TaskInstanceCreated",
            "TaskQueued",
            "TaskDelivered",
            "TaskAssigned",
            "TaskStarted",
            "TaskCompleted",
            "TaskFailed",
            "TaskParked",
            "TaskCancelled",
            "GateDispatched",
            "GateOutcome",
            "GateTimeoutFired"
        ])
    );
    assert_eq!(
        properties["attention"]["items"]["enum"],
        json!(["Success", "Failure", "Cancellation", "Waiting"])
    );
    assert_eq!(properties["cursor"]["minLength"], 1);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
    assert_sealed_input_schema(
        tool,
        &[
            "workflow_instance_id",
            "task_instance_id",
            "occurred_after",
            "occurred_before",
            "category",
            "event_type",
            "attention",
            "workflow_id",
            "edge_id",
            "signal_id",
            "patch_id",
            "cursor",
        ],
    );
}

fn assert_list_workflow_instances_tool(tool: &Value) {
    assert_eq!(tool["name"], "list_workflow_instances");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("fresh bounded canonical newest-first"));
    assert!(description.contains("read-only"));
    assert!(description.contains("no polling"));
    assert!(description.contains("truncation"));
    assert!(description.contains("live-data availability"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(tool["inputSchema"]["required"], json!(["workflow_id"]));
    assert_eq!(
        tool["inputSchema"]["properties"]["workflow_id"]["format"],
        "uuid"
    );
    let limit = &tool["inputSchema"]["properties"]["limit"];
    assert_eq!(limit["minimum"], 1);
    assert_eq!(limit["maximum"], 200);
    assert_eq!(limit["default"], 50);
    assert_eq!(tool["inputSchema"]["properties"]["date"]["format"], "date");
    assert_eq!(tool["inputSchema"]["properties"]["tz"]["type"], "string");
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_list_task_instances_tool(tool: &Value) {
    assert_eq!(tool["name"], "list_task_instances");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("fresh bounded canonical Task-instance projection"));
    assert!(description.contains("read-only"));
    assert!(description.contains("preserves every Task-instance field"));
    assert!(description.contains("without adapter sorting or polling"));
    assert!(description.contains("truncation independently from live-data availability"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_instance_id"])
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["workflow_instance_id"]["format"],
        "uuid"
    );
    let limit = &tool["inputSchema"]["properties"]["limit"];
    assert_eq!(limit["type"], "integer");
    assert_eq!(limit["minimum"], 1);
    assert_eq!(limit["maximum"], 200);
    assert_eq!(limit["default"], 50);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_get_workflow_instance_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_workflow_instance");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("fresh complete canonical Instance snapshot"));
    assert!(description.contains("read-only"));
    assert!(description.contains("without polling, caching, or graph clipping"));
    assert!(description.contains("oversized snapshots fail explicitly"));
    assert_eq!(tool["inputSchema"]["type"], "object");
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["workflow_instance_id"])
    );
    assert_eq!(
        tool["inputSchema"]["properties"]["workflow_instance_id"]["format"],
        "uuid"
    );
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_get_task_logs_tool(tool: &Value) {
    assert_eq!(tool["name"], "get_task_logs");
    let description = tool["description"].as_str().expect("tool description");
    assert!(description.contains("fresh bounded tail page"));
    assert!(description.contains("read-only"));
    assert!(description.contains("without full-content download"));
    assert!(description.contains("hidden polling"));
    let schema = &tool["inputSchema"];
    assert_eq!(
        schema["required"],
        json!(["workflow_id", "workflow_instance_id", "task_instance_id"])
    );
    for identity in ["workflow_id", "workflow_instance_id", "task_instance_id"] {
        assert_eq!(schema["properties"][identity]["format"], "uuid");
    }
    assert_eq!(schema["properties"]["tail_batches"]["minimum"], 1);
    assert_eq!(schema["properties"]["tail_batches"]["maximum"], 200);
    assert_eq!(schema["properties"]["tail_batches"]["default"], 50);
    assert_eq!(schema["properties"]["before_seq"]["minimum"], 0);
    assert_eq!(tool["annotations"]["readOnlyHint"], true);
    assert_eq!(tool["annotations"]["destructiveHint"], false);
    assert_eq!(tool["annotations"]["idempotentHint"], true);
}

fn assert_sealed_input_schema(tool: &Value, expected_properties: &[&str]) {
    let schema = &tool["inputSchema"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);

    let properties = schema["properties"]
        .as_object()
        .expect("tool inputSchema properties");
    let mut actual_names = properties.keys().map(String::as_str).collect::<Vec<_>>();
    let mut expected_names = expected_properties.to_vec();
    actual_names.sort_unstable();
    expected_names.sort_unstable();
    assert_eq!(actual_names, expected_names, "unexpected tool input fields");

    for (name, property) in properties {
        assert!(
            property["type"].is_string(),
            "{name} must declare a protocol-visible type"
        );
        assert!(
            property["description"]
                .as_str()
                .is_some_and(|description| !description.is_empty()),
            "{name} must declare a protocol-visible description"
        );
    }

    for annotation in ["readOnlyHint", "destructiveHint", "idempotentHint"] {
        assert!(
            tool["annotations"][annotation].is_boolean(),
            "{annotation} must be protocol-visible"
        );
    }
}

fn assert_observation(response: &Value, status: StatusCode, data: &Value) {
    assert!(response.get("error").is_none(), "unexpected protocol error");
    assert_eq!(response["result"]["isError"], false);
    let observation = &response["result"]["structuredContent"];
    assert_eq!(observation["ok"], true);
    assert_eq!(observation["http_status"], status.as_u16());
    assert_eq!(&observation["data"], data);
    chrono::DateTime::parse_from_rfc3339(
        observation["observed_at"]
            .as_str()
            .expect("observation time string"),
    )
    .expect("RFC 3339 observation time");
}

fn assert_error_code(response: &Value, code: &str) {
    assert!(response.get("error").is_none(), "unexpected protocol error");
    assert_eq!(response["result"]["isError"], true);
    assert_eq!(
        response["result"]["structuredContent"]["error"]["code"],
        code
    );
}

fn assert_failure(response: &Value, code: &str, status: Option<StatusCode>, message: &str) {
    assert_error_code(response, code);
    let observation = &response["result"]["structuredContent"];
    assert_eq!(observation["ok"], false);
    assert_eq!(observation["error"]["message"], message);
    assert_eq!(
        observation.get("http_status").and_then(Value::as_u64),
        status.map(|status| u64::from(status.as_u16()))
    );
    assert_eq!(
        observation["error"]
            .as_object()
            .expect("error object")
            .len(),
        2
    );
    chrono::DateTime::parse_from_rfc3339(
        observation["observed_at"]
            .as_str()
            .expect("observation time string"),
    )
    .expect("RFC 3339 observation time");
}

async fn assert_incompatible_document_is_cached(document: Value) {
    let fake_api = FakeApi::spawn_with_openapi(
        vec![FakeResponse::json(StatusCode::OK, document)],
        vec![FakeResponse::json(
            StatusCode::OK,
            json!({"status": "NoOp"}),
        )],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let first = process
        .register_workflow(100, json!({"nickel_source": "42"}))
        .await;
    assert_error_code(&first, "incompatible_api");
    let second = process
        .register_workflow(101, json!({"nickel_source": "42"}))
        .await;
    assert_error_code(&second, "incompatible_api");

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
}

#[tokio::test]
async fn child_process_negotiates_registry_and_survives_malformed_request() {
    let mut process = McpChild::spawn(None, None, None).await;
    let initialized = process.initialize().await;
    assert_eq!(initialized["id"], 1);
    assert_eq!(initialized["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(initialized["result"]["serverInfo"]["name"], "tickr-cli");
    assert_eq!(
        initialized["result"]["serverInfo"]["version"],
        env!("CARGO_PKG_VERSION")
    );
    assert!(initialized["result"]["capabilities"]["tools"].is_object());

    let tools = process.list_tools(2).await;
    assert_eq!(tools["id"], 2);
    let registry = tools["result"]["tools"]
        .as_array()
        .expect("tools/list array");
    assert_eq!(registry.len(), 25);
    assert_register_tool(&registry[0]);
    assert_list_workflows_tool(&registry[1]);
    assert_trigger_workflow_tool(&registry[2]);
    assert_list_workflow_instances_tool(&registry[3]);
    assert_get_workflow_instance_tool(&registry[4]);
    assert_list_task_instances_tool(&registry[5]);
    assert_get_task_logs_tool(&registry[6]);
    assert_cancel_workflow_instance_tool(&registry[7]);
    assert_get_workflow_tool(&registry[8]);
    assert_get_workflow_calendar_tool(&registry[9]);
    assert_list_terminal_workflow_instances_tool(&registry[10]);
    assert_get_signal_tool(&registry[11]);
    assert_get_workflow_instance_context_tool(&registry[12]);
    assert_scoped_events_tool(&registry[13], "list_workflow_instance_events", false);
    assert_scoped_events_tool(&registry[14], "list_task_instance_events", true);
    assert_cancel_task_tool(&registry[15]);
    assert_replay_workflow_instance_tool(&registry[16]);
    assert_list_workflow_instance_replays_tool(&registry[17]);
    assert_patch_workflow_instance_tool(&registry[18]);
    assert_get_patch_status_tool(&registry[19]);
    assert_get_patch_source_tool(&registry[20]);
    assert_list_compaction_quarantine_tool(&registry[21]);
    assert_redrive_compaction_quarantine_tool(&registry[22]);
    assert_workflow_status_tool(&registry[23], "activate_workflow");
    assert_workflow_status_tool(&registry[24], "deactivate_workflow");
    let names = registry
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name"))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            "register_workflow",
            "list_workflows",
            "trigger_workflow",
            "list_workflow_instances",
            "get_workflow_instance",
            "list_task_instances",
            "get_task_logs",
            "cancel_workflow_instance",
            "get_workflow",
            "get_workflow_calendar",
            "list_terminal_workflow_instances",
            "get_signal",
            "get_workflow_instance_context",
            "list_workflow_instance_events",
            "list_task_instance_events",
            "cancel_task",
            "replay_workflow_instance",
            "list_workflow_instance_replays",
            "patch_workflow_instance",
            "get_patch_status",
            "get_patch_source",
            "list_compaction_quarantine",
            "redrive_compaction_quarantine",
            "activate_workflow",
            "deactivate_workflow",
        ]
    );
    assert_sealed_input_schema(&registry[0], &["nickel_source", "namespace"]);
    assert_sealed_input_schema(&registry[1], &["limit"]);
    assert_sealed_input_schema(
        &registry[2],
        &[
            "workflow_id",
            "idempotency_key",
            "scheduled_at",
            "inputs",
            "name",
        ],
    );
    assert_sealed_input_schema(&registry[3], &["workflow_id", "limit", "date", "tz"]);
    assert_sealed_input_schema(&registry[4], &["workflow_instance_id"]);
    assert_sealed_input_schema(&registry[5], &["workflow_instance_id", "limit"]);
    assert_sealed_input_schema(
        &registry[6],
        &[
            "workflow_id",
            "workflow_instance_id",
            "task_instance_id",
            "tail_batches",
            "before_seq",
        ],
    );
    assert_sealed_input_schema(
        &registry[7],
        &["workflow_instance_id", "idempotency_key", "note"],
    );
    assert_sealed_input_schema(&registry[8], &["workflow_id", "version"]);
    assert_sealed_input_schema(&registry[11], &["signal_id"]);
    assert_sealed_input_schema(&registry[12], &["workflow_instance_id"]);
    assert_sealed_input_schema(
        &registry[15],
        &["workflow_instance_id", "task_id", "idempotency_key", "note"],
    );
    assert_sealed_input_schema(
        &registry[16],
        &[
            "source_workflow_instance_id",
            "idempotency_key",
            "resume_from",
            "name",
            "inputs",
        ],
    );
    assert_sealed_input_schema(&registry[17], &["source_workflow_instance_id"]);
    assert_sealed_input_schema(&registry[18], &["workflow_instance_id", "nickel_source"]);
    assert_sealed_input_schema(&registry[19], &["patch_id"]);
    assert_sealed_input_schema(&registry[20], &["patch_key"]);
    assert_sealed_input_schema(&registry[21], &["state", "cursor", "limit"]);
    assert_sealed_input_schema(&registry[22], &["quarantine_id", "idempotency_key"]);
    assert_sealed_input_schema(&registry[23], &["workflow_id"]);
    assert_sealed_input_schema(&registry[24], &["workflow_id"]);
    for deferred_name in [
        "discover_agents",
        "resolve_agent",
        "wakeup",
        "patch",
        "replay",
        "task_message",
        "tickr_ctx",
        "health",
        "start_formation",
        "stop_formation",
        "operator_status",
    ] {
        assert!(!names.contains(&deferred_name));
    }

    write_frame(
        &mut process.stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/list",
            "params": []
        }),
    )
    .await;
    let malformed = read_frame(&mut process.stdout).await;
    assert_eq!(malformed["error"]["code"], -32600);

    let after_error = process.list_tools(4).await;
    assert_eq!(after_error["id"], 4);
    assert_eq!(
        after_error["result"]["tools"].as_array().map(Vec::len),
        Some(25)
    );

    let (_, diagnostics) = process.finish().await;
    assert!(
        diagnostics.contains("MCP facade ready"),
        "expected MCP diagnostics on stderr, got {diagnostics:?}"
    );
}

#[tokio::test]
async fn curated_tool_protocol_maps_each_call_once_and_rejects_pre_http_failures() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let workflow_instance_id = "00000000-0000-4000-8000-000000000100";
    let task_instance_id = "00000000-0000-4000-8000-000000001001";
    let signal_id = "00000000-0000-4000-8000-000000009001";
    let scheduled_at = "2026-08-24T12:00:00Z";
    let register_data = json!({
        "message": "unchanged",
        "status": "NoOp",
        "workflow_id": workflow_id,
        "workflow_version": 7
    });
    let workflow_rows = json!([]);
    let workflow_detail = workflow_detail_fixture(workflow_id, 7, "protocol Nickel source");
    let trigger_data = json!({
        "signal_id": signal_id,
        "scheduled_at": scheduled_at,
        "deduplicated": false
    });
    let workflow_instance_rows = json!([]);
    let snapshot =
        instance_snapshot_fixture(workflow_instance_id, "live", "InProgress", "protocol-suite");
    let task_rows = json!([]);
    let log_page = json!({
        "batches": [{"seq": 49, "text": "protocol sealed\n"}],
        "last_seq": 49,
        "has_earlier": false,
        "marker_present": true,
        "exit_status": 0,
        "exit_reason": "completed"
    });

    let fake_api = FakeApi::spawn_with_routes(
        vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
        vec![FakeResponse::json(StatusCode::OK, register_data.clone())],
        vec![FakeResponse::json(StatusCode::OK, workflow_rows.clone())
            .with_truncated_header("false")],
        vec![
            FakeResponse::json(StatusCode::OK, workflow_instance_rows.clone())
                .with_truncated_header("false")
                .with_live_data_available_header("true"),
        ],
        vec![FakeResponse::json(
            StatusCode::ACCEPTED,
            trigger_data.clone(),
        )],
        vec![FakeResponse::json(StatusCode::OK, snapshot.clone())],
    )
    .await;
    {
        let mut state = fake_api.state.lock().expect("fake API state lock");
        state.task_instance_list_responses =
            vec![FakeResponse::json(StatusCode::OK, task_rows.clone())
                .with_truncated_header("false")
                .with_live_data_available_header("true")]
            .into();
        state.task_log_responses =
            vec![FakeResponse::json(StatusCode::OK, log_page.clone())].into();
        state.workflow_detail_responses =
            vec![FakeResponse::json(StatusCode::OK, workflow_detail.clone())].into();
        state.cancel_responses = vec![FakeResponse::json(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "cancel temporarily unavailable"}),
        )]
        .into();
    }

    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    let initialized = process.initialize().await;
    assert_eq!(initialized["result"]["protocolVersion"], "2025-11-25");

    let listed = process.list_tools(2).await;
    let registry = listed["result"]["tools"]
        .as_array()
        .expect("tools/list array");
    assert_eq!(registry.len(), 25);
    assert_register_tool(&registry[0]);
    assert_list_workflows_tool(&registry[1]);
    assert_trigger_workflow_tool(&registry[2]);
    assert_list_workflow_instances_tool(&registry[3]);
    assert_get_workflow_instance_tool(&registry[4]);
    assert_list_task_instances_tool(&registry[5]);
    assert_get_task_logs_tool(&registry[6]);
    assert_cancel_workflow_instance_tool(&registry[7]);
    assert_get_workflow_tool(&registry[8]);
    assert_get_workflow_calendar_tool(&registry[9]);
    assert_list_terminal_workflow_instances_tool(&registry[10]);
    assert_get_signal_tool(&registry[11]);
    assert_get_workflow_instance_context_tool(&registry[12]);
    assert_scoped_events_tool(&registry[13], "list_workflow_instance_events", false);
    assert_scoped_events_tool(&registry[14], "list_task_instance_events", true);
    assert_cancel_task_tool(&registry[15]);
    assert_replay_workflow_instance_tool(&registry[16]);
    assert_list_workflow_instance_replays_tool(&registry[17]);
    assert_patch_workflow_instance_tool(&registry[18]);
    assert_get_patch_status_tool(&registry[19]);
    assert_get_patch_source_tool(&registry[20]);
    assert_list_compaction_quarantine_tool(&registry[21]);
    assert_redrive_compaction_quarantine_tool(&registry[22]);

    let unknown = process.call_tool(3, "discover_agents", json!({})).await;
    assert_eq!(unknown["error"]["code"], -32601);
    let malformed = process.call_tool(4, "register_workflow", json!({})).await;
    assert_failure(
        &malformed,
        "invalid_input",
        None,
        "register_workflow arguments do not match declared schema",
    );
    let out_of_bounds = process
        .call_tool(5, "list_workflows", json!({"limit": 201}))
        .await;
    assert_failure(
        &out_of_bounds,
        "invalid_input",
        None,
        "limit must be between 1 and 200",
    );
    assert!(
        fake_api.requests().is_empty(),
        "unknown tools and malformed arguments must not issue HTTP"
    );

    let registered = process
        .call_tool(
            10,
            "register_workflow",
            json!({"nickel_source": "42", "namespace": "protocol"}),
        )
        .await;
    assert_observation(&registered, StatusCode::OK, &register_data);
    let workflows = process
        .call_tool(11, "list_workflows", json!({"limit": 7}))
        .await;
    assert_observation(&workflows, StatusCode::OK, &workflow_rows);
    let triggered = process
        .call_tool(
            12,
            "trigger_workflow",
            json!({
                "workflow_id": workflow_id,
                "idempotency_key": "protocol-trigger-key",
                "scheduled_at": scheduled_at,
                "inputs": {"suite": true},
                "name": "protocol seal"
            }),
        )
        .await;
    assert_observation(&triggered, StatusCode::ACCEPTED, &trigger_data);
    let workflow_instances = process
        .call_tool(
            13,
            "list_workflow_instances",
            json!({"workflow_id": workflow_id, "limit": 8}),
        )
        .await;
    assert_observation(&workflow_instances, StatusCode::OK, &workflow_instance_rows);
    let workflow_instance = process
        .call_tool(
            14,
            "get_workflow_instance",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_observation(&workflow_instance, StatusCode::OK, &snapshot);
    let task_instances = process
        .call_tool(
            15,
            "list_task_instances",
            json!({"workflow_instance_id": workflow_instance_id, "limit": 9}),
        )
        .await;
    assert_observation(&task_instances, StatusCode::OK, &task_rows);
    let task_logs = process
        .call_tool(
            16,
            "get_task_logs",
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "tail_batches": 10,
                "before_seq": 50
            }),
        )
        .await;
    assert_observation(&task_logs, StatusCode::OK, &log_page);
    let cancelled = process
        .call_tool(
            17,
            "cancel_workflow_instance",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "idempotency_key": "protocol-cancel-key",
                "note": "protocol suite"
            }),
        )
        .await;
    assert_failure(
        &cancelled,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "cancel temporarily unavailable",
    );
    let detail = process
        .get_workflow(18, json!({"workflow_id": workflow_id, "version": 7}))
        .await;
    assert_observation(&detail, StatusCode::OK, &workflow_detail);

    let (remaining_stdout, diagnostics) = process.finish().await;
    assert!(remaining_stdout.is_empty());
    assert!(diagnostics.contains("MCP facade ready"));

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 10);
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.uri.path() == OPENAPI_ROUTE)
            .count(),
        1,
        "compatibility result must be cached for process lifetime"
    );
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);

    assert_eq!(requests[1].method, Method::POST);
    assert_eq!(requests[1].uri.path(), REGISTER_ROUTE);
    assert_eq!(
        requests[1].body,
        json!({"nickel_source": "42", "namespace": "protocol"})
    );
    assert!(!requests[1].headers.contains_key("Idempotency-Key"));

    assert_eq!(requests[2].method, Method::GET);
    assert_eq!(requests[2].uri.path(), WORKFLOW_LIST_ROUTE);
    assert_eq!(requests[2].uri.query(), Some("limit=7"));

    assert_eq!(requests[3].method, Method::POST);
    assert_eq!(
        requests[3].uri.path(),
        format!("/api/workflows/{workflow_id}/trigger")
    );
    assert_eq!(
        requests[3].headers.get("Idempotency-Key"),
        Some(&HeaderValue::from_static("protocol-trigger-key"))
    );
    assert_eq!(
        requests[3].body,
        json!({
            "scheduled_at": scheduled_at,
            "inputs": {"suite": true},
            "name": "protocol seal"
        })
    );

    assert_eq!(requests[4].method, Method::GET);
    assert_eq!(
        requests[4].uri.path(),
        format!("/api/workflows/{workflow_id}/instances")
    );
    assert_eq!(requests[4].uri.query(), Some("limit=8"));

    assert_eq!(requests[5].method, Method::GET);
    assert_eq!(
        requests[5].uri.path(),
        format!("/api/workflows/instances/{workflow_instance_id}")
    );
    assert!(requests[5].uri.query().is_none());

    assert_eq!(requests[6].method, Method::GET);
    assert_eq!(
        requests[6].uri.path(),
        format!("/api/workflows/instances/{workflow_instance_id}/tasks")
    );
    assert_eq!(requests[6].uri.query(), Some("limit=9"));

    assert_eq!(requests[7].method, Method::GET);
    assert_eq!(
        requests[7].uri.path(),
        format!(
            "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs"
        )
    );
    assert_eq!(
        requests[7].uri.query(),
        Some("tail_batches=10&before_seq=50")
    );

    assert_eq!(requests[8].method, Method::POST);
    assert_eq!(
        requests[8].uri.path(),
        format!("/api/workflows/instances/{workflow_instance_id}/cancel")
    );
    assert_eq!(
        requests[8].headers.get("Idempotency-Key"),
        Some(&HeaderValue::from_static("protocol-cancel-key"))
    );
    assert_eq!(requests[8].body, json!({"note": "protocol suite"}));

    assert_eq!(requests[9].method, Method::GET);
    assert_eq!(
        requests[9].uri.path(),
        format!("/api/workflows/{workflow_id}")
    );
    assert_eq!(requests[9].uri.query(), Some("version=7"));
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == Method::POST)
            .count(),
        3,
        "state-changing calls must never be retried automatically"
    );
}

#[tokio::test]
async fn operational_tools_map_each_call_once_over_stdio() {
    fn assert_query(request: &CapturedRequest, expected: &[(&str, &str)]) {
        let mut actual = decoded_request_query(request);
        actual.sort();
        let mut expected = expected
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(actual, expected, "query mapping for {}", request.uri.path());
    }

    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let workflow_instance_id = "00000000-0000-4000-8000-000000000100";
    let task_instance_id = "00000000-0000-4000-8000-000000001001";
    let task_id = "00000000-0000-4000-8000-000000001002";
    let signal_id = "00000000-0000-4000-8000-000000009001";
    let patch_id = "00000000-0000-4000-8000-000000009002";
    let patch_key = "00000000-0000-4000-8000-000000009003";
    let quarantine_id = "00000000-0000-4000-8000-000000009004";
    let scheduled_at = "2026-08-27T12:00:00Z";
    let bearer_token = "aggregate-protocol-secret";
    let register_data = json!({
        "message": "unchanged",
        "status": "NoOp",
        "workflow_id": workflow_id,
        "workflow_version": 7
    });
    let workflow_rows = json!([]);
    let trigger_data = json!({
        "signal_id": signal_id,
        "scheduled_at": scheduled_at,
        "deduplicated": false
    });
    let workflow_instance_rows = json!([]);
    let snapshot = instance_snapshot_fixture(
        workflow_instance_id,
        "live",
        "InProgress",
        "aggregate-proof",
    );
    let task_rows = json!([]);
    let log_page = json!({
        "batches": [{"seq": 49, "text": "portable evidence\n"}],
        "last_seq": 49,
        "has_earlier": false,
        "marker_present": true,
        "exit_status": 0,
        "exit_reason": "completed"
    });
    let workflow_cancel = json!({
        "signal_id": "00000000-0000-4000-8000-000000009005",
        "applied": true,
        "instances_matched": 1,
        "deduplicated": false
    });
    let workflow_detail =
        workflow_detail_fixture(workflow_id, 7, "aggregate protocol Nickel source");
    let calendar = workflow_calendar_fixture(2026, "UTC", &["2026-08-27"]);
    let terminal_page = json!({"items": [], "next_cursor": null});
    let signal = json!({
        "signal_id": signal_id,
        "signal_code": "SG-00000000000000000000000000009001",
        "status": "materialized",
        "workflow_id": workflow_id,
        "workflow_instance_id": workflow_instance_id,
        "workflow_instance_code": "WI-00000000000000000000000000000100",
        "captures_summary": []
    });
    let context = live_workflow_instance_context_fixture();
    let event_page = scoped_event_page(Vec::new(), 0, 0, None, None, true);
    let task_cancel = json!({
        "signal_id": "00000000-0000-4000-8000-000000009006",
        "applied": true,
        "deduplicated": false
    });
    let replay = json!({
        "replay_instance_id": "00000000-0000-4000-8000-000000009007",
        "replay_instance_code": "WI-REPLAY",
        "status": "accepted",
        "doomed": []
    });
    let replay_rows = json!([]);
    let nickel_patch = "{ ops = [], reason = \"aggregate proof\" }";
    let patch = json!({
        "patch_id": patch_id,
        "patch_key": patch_key,
        "status": "accepted"
    });
    let patch_status = patch_status_fixture(patch_id, patch_key, workflow_instance_id);
    let patch_source = patch_source_fixture(patch_key, workflow_instance_id, nickel_patch);
    let quarantine_page = json!({"items": [], "next_cursor": null});
    let redrive = json!({
        "id": quarantine_id,
        "redrive_id": "00000000-0000-4000-8000-000000009008",
        "state": "redrive-pending"
    });
    let activated = workflow_status_fixture(workflow_id, "Active", json!({"kind": "Applied"}), 8);
    let deactivated =
        workflow_status_fixture(workflow_id, "Inactive", json!({"kind": "Applied"}), 9);

    let fake_api = FakeApi::spawn_with_routes(
        vec![FakeResponse::json(StatusCode::OK, compatible_openapi())],
        vec![FakeResponse::json(StatusCode::OK, register_data.clone())],
        vec![FakeResponse::json(StatusCode::OK, workflow_rows.clone())
            .with_truncated_header("false")],
        vec![
            FakeResponse::json(StatusCode::OK, workflow_instance_rows.clone())
                .with_truncated_header("false")
                .with_live_data_available_header("true"),
        ],
        vec![FakeResponse::json(
            StatusCode::ACCEPTED,
            trigger_data.clone(),
        )],
        vec![FakeResponse::json(StatusCode::OK, snapshot.clone())],
    )
    .await;
    {
        let mut state = fake_api.state.lock().expect("fake API state lock");
        state.workflow_detail_responses =
            vec![FakeResponse::json(StatusCode::OK, workflow_detail.clone())].into();
        state.signal_status_responses =
            vec![FakeResponse::json(StatusCode::OK, signal.clone())].into();
        state.workflow_instance_context_responses =
            vec![FakeResponse::json(StatusCode::OK, context.clone())].into();
        state.task_instance_list_responses =
            vec![FakeResponse::json(StatusCode::OK, task_rows.clone())
                .with_truncated_header("false")
                .with_live_data_available_header("true")]
            .into();
        state.task_log_responses =
            vec![FakeResponse::json(StatusCode::OK, log_page.clone())].into();
        state.cancel_responses = vec![
            FakeResponse::json(StatusCode::OK, workflow_cancel.clone()),
            FakeResponse::json(StatusCode::OK, task_cancel.clone()),
        ]
        .into();
        state.workflow_calendar_responses =
            vec![FakeResponse::json(StatusCode::OK, calendar.clone())].into();
        state.terminal_workflow_instance_responses =
            vec![FakeResponse::json(StatusCode::OK, terminal_page.clone())].into();
        state.event_history_responses = vec![
            FakeResponse::json(StatusCode::OK, event_page.clone()),
            FakeResponse::json(StatusCode::OK, event_page.clone()),
        ]
        .into();
        state.replay_responses =
            vec![FakeResponse::json(StatusCode::ACCEPTED, replay.clone())].into();
        state.replay_list_responses =
            vec![FakeResponse::json(StatusCode::OK, replay_rows.clone())].into();
        state.patch_responses =
            vec![FakeResponse::json(StatusCode::ACCEPTED, patch.clone())].into();
        state.patch_status_responses =
            vec![FakeResponse::json(StatusCode::OK, patch_status.clone())].into();
        state.patch_source_responses =
            vec![FakeResponse::json(StatusCode::OK, patch_source.clone())].into();
        state.compaction_quarantine_responses =
            vec![FakeResponse::json(StatusCode::OK, quarantine_page.clone())].into();
        state.compaction_redrive_responses =
            vec![FakeResponse::json(StatusCode::ACCEPTED, redrive.clone())].into();
        state.workflow_status_responses = vec![
            FakeResponse::json(StatusCode::OK, activated.clone()),
            FakeResponse::json(StatusCode::OK, deactivated.clone()),
        ]
        .into();
    }

    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, Some(bearer_token)).await;
    process.initialize().await;
    let listed = process.list_tools(2).await;
    let listed_names = listed["result"]["tools"]
        .as_array()
        .expect("tools/list array")
        .iter()
        .map(|tool| tool["name"].as_str().expect("listed tool name"))
        .collect::<Vec<_>>();
    let approved: Value = serde_json::from_str(include_str!(
        "fixtures/mcp_operational_tool_inventory_v1.json"
    ))
    .expect("approved operational inventory");
    let approved_names = approved["tools"]
        .as_array()
        .expect("approved operational entries")
        .iter()
        .map(|tool| tool["name"].as_str().expect("approved tool name"))
        .collect::<Vec<_>>();
    assert_eq!(listed_names, approved_names);

    for (offset, name) in [
        "get_health",
        "list_activity_events",
        "list_events",
        "select_tenant",
        "start_formation",
        "send_signal",
        "send_wakeup",
        "cancel_workflows_by_tag",
        "discover_agents",
        "get_resource",
    ]
    .into_iter()
    .enumerate()
    {
        let rejected = process
            .call_tool(
                10 + u64::try_from(offset).expect("small probe index"),
                name,
                json!({}),
            )
            .await;
        assert_eq!(
            rejected["error"]["code"], -32601,
            "{name} must remain outside the operation catalog"
        );
    }
    assert!(
        fake_api.requests().is_empty(),
        "non-catalog tools must fail before compatibility or operation HTTP"
    );

    let registered = process
        .call_tool(
            100,
            "register_workflow",
            json!({"nickel_source": "42", "namespace": "aggregate"}),
        )
        .await;
    assert_observation(&registered, StatusCode::OK, &register_data);
    let workflows = process
        .call_tool(101, "list_workflows", json!({"limit": 7}))
        .await;
    assert_observation(&workflows, StatusCode::OK, &workflow_rows);
    let triggered = process
        .call_tool(
            102,
            "trigger_workflow",
            json!({
                "workflow_id": workflow_id,
                "idempotency_key": "aggregate-trigger-key",
                "scheduled_at": scheduled_at,
                "inputs": {"proof": true},
                "name": "aggregate protocol"
            }),
        )
        .await;
    assert_observation(&triggered, StatusCode::ACCEPTED, &trigger_data);
    let workflow_instances = process
        .call_tool(
            103,
            "list_workflow_instances",
            json!({
                "workflow_id": workflow_id,
                "date": "2026-08-27",
                "tz": "UTC",
                "limit": 8
            }),
        )
        .await;
    assert_observation(&workflow_instances, StatusCode::OK, &workflow_instance_rows);
    let workflow_instance = process
        .call_tool(
            104,
            "get_workflow_instance",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_observation(&workflow_instance, StatusCode::OK, &snapshot);
    let task_instances = process
        .call_tool(
            105,
            "list_task_instances",
            json!({"workflow_instance_id": workflow_instance_id, "limit": 9}),
        )
        .await;
    assert_observation(&task_instances, StatusCode::OK, &task_rows);
    let task_logs = process
        .call_tool(
            106,
            "get_task_logs",
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "tail_batches": 10,
                "before_seq": 50
            }),
        )
        .await;
    assert_observation(&task_logs, StatusCode::OK, &log_page);
    let cancelled = process
        .call_tool(
            107,
            "cancel_workflow_instance",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "idempotency_key": "aggregate-cancel-key",
                "note": "aggregate proof"
            }),
        )
        .await;
    assert_observation(&cancelled, StatusCode::OK, &workflow_cancel);
    let detail = process
        .call_tool(
            108,
            "get_workflow",
            json!({"workflow_id": workflow_id, "version": 7}),
        )
        .await;
    assert_observation(&detail, StatusCode::OK, &workflow_detail);
    let calendar_result = process
        .call_tool(
            109,
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": 2026, "tz": "UTC"}),
        )
        .await;
    assert_observation(&calendar_result, StatusCode::OK, &calendar);
    let terminal = process
        .call_tool(
            110,
            "list_terminal_workflow_instances",
            json!({
                "workflow_id": workflow_id,
                "state": "Completed",
                "scheduled_from": "2026-08-01T00:00:00Z",
                "scheduled_to": "2026-08-31T23:59:59Z",
                "cursor": "terminal+/cursor==",
                "limit": 11
            }),
        )
        .await;
    assert_observation(&terminal, StatusCode::OK, &terminal_page);
    let signal_result = process
        .call_tool(111, "get_signal", json!({"signal_id": signal_id}))
        .await;
    assert_observation(&signal_result, StatusCode::OK, &signal);
    let context_result = process
        .call_tool(
            112,
            "get_workflow_instance_context",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_observation(&context_result, StatusCode::OK, &context);
    let workflow_events = process
        .call_tool(
            113,
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "occurred_after": "2026-08-01T00:00:00Z",
                "occurred_before": "2026-09-01T00:00:00Z",
                "category": ["Workflow", "Task"],
                "event_type": ["TaskStarted", "WorkflowCompleted"],
                "attention": ["Waiting", "Success"],
                "workflow_id": workflow_id,
                "edge_id": task_id,
                "signal_id": signal_id,
                "patch_id": patch_id,
                "cursor": "workflow+/cursor=="
            }),
        )
        .await;
    assert_observation(&workflow_events, StatusCode::OK, &event_page);
    let task_events = process
        .call_tool(
            114,
            "list_task_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "occurred_after": "2026-08-01T00:00:00Z",
                "occurred_before": "2026-09-01T00:00:00Z",
                "category": ["Workflow", "Task"],
                "event_type": ["TaskStarted", "WorkflowCompleted"],
                "attention": ["Waiting", "Success"],
                "workflow_id": workflow_id,
                "edge_id": task_id,
                "signal_id": signal_id,
                "patch_id": patch_id,
                "cursor": "task+/cursor=="
            }),
        )
        .await;
    assert_observation(&task_events, StatusCode::OK, &event_page);
    let task_cancelled = process
        .call_tool(
            115,
            "cancel_task",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_id": task_id,
                "idempotency_key": "aggregate-task-cancel-key",
                "note": "aggregate task proof"
            }),
        )
        .await;
    assert_observation(&task_cancelled, StatusCode::OK, &task_cancel);
    let replayed = process
        .call_tool(
            116,
            "replay_workflow_instance",
            json!({
                "source_workflow_instance_id": workflow_instance_id,
                "idempotency_key": "aggregate-replay-key",
                "resume_from": [task_id],
                "name": "aggregate replay",
                "inputs": {"proof": true}
            }),
        )
        .await;
    assert_observation(&replayed, StatusCode::ACCEPTED, &replay);
    let replays = process
        .call_tool(
            117,
            "list_workflow_instance_replays",
            json!({"source_workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_observation(&replays, StatusCode::OK, &replay_rows);
    let patched = process
        .call_tool(
            118,
            "patch_workflow_instance",
            json!({"workflow_instance_id": workflow_instance_id, "nickel_source": nickel_patch}),
        )
        .await;
    assert_observation(&patched, StatusCode::ACCEPTED, &patch);
    let patch_status_result = process
        .call_tool(119, "get_patch_status", json!({"patch_id": patch_id}))
        .await;
    assert_observation(&patch_status_result, StatusCode::OK, &patch_status);
    let patch_source_result = process
        .call_tool(120, "get_patch_source", json!({"patch_key": patch_key}))
        .await;
    assert_observation(&patch_source_result, StatusCode::OK, &patch_source);
    let quarantine = process
        .call_tool(
            121,
            "list_compaction_quarantine",
            json!({"state": "quarantined", "cursor": "quarantine+/cursor==", "limit": 12}),
        )
        .await;
    assert_observation(&quarantine, StatusCode::OK, &quarantine_page);
    let redriven = process
        .call_tool(
            122,
            "redrive_compaction_quarantine",
            json!({
                "quarantine_id": quarantine_id,
                "idempotency_key": "aggregate-redrive-key"
            }),
        )
        .await;
    assert_observation(&redriven, StatusCode::ACCEPTED, &redrive);
    let activation = process
        .call_tool(
            123,
            "activate_workflow",
            json!({"workflow_id": workflow_id}),
        )
        .await;
    assert_observation(&activation, StatusCode::OK, &activated);
    let deactivation = process
        .call_tool(
            124,
            "deactivate_workflow",
            json!({"workflow_id": workflow_id}),
        )
        .await;
    assert_observation(&deactivation, StatusCode::OK, &deactivated);

    let (remaining_stdout, diagnostics) = process.finish().await;
    assert!(remaining_stdout.is_empty());
    assert!(diagnostics.contains("MCP facade ready"));
    assert!(!diagnostics.contains(bearer_token));

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 26);
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.uri.path() == OPENAPI_ROUTE)
            .count(),
        1,
        "compatibility is checked once for the MCP process lifetime"
    );
    let expected_operations = [
        (Method::GET, OPENAPI_ROUTE.to_owned()),
        (Method::POST, REGISTER_ROUTE.to_owned()),
        (Method::GET, WORKFLOW_LIST_ROUTE.to_owned()),
        (
            Method::POST,
            format!("/api/workflows/{workflow_id}/trigger"),
        ),
        (
            Method::GET,
            format!("/api/workflows/{workflow_id}/instances"),
        ),
        (
            Method::GET,
            format!("/api/workflows/instances/{workflow_instance_id}"),
        ),
        (
            Method::GET,
            format!("/api/workflows/instances/{workflow_instance_id}/tasks"),
        ),
        (
            Method::GET,
            format!(
                "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs"
            ),
        ),
        (
            Method::POST,
            format!("/api/workflows/instances/{workflow_instance_id}/cancel"),
        ),
        (Method::GET, format!("/api/workflows/{workflow_id}")),
        (
            Method::GET,
            format!("/api/workflows/{workflow_id}/calendar"),
        ),
        (Method::GET, TERMINAL_WORKFLOW_INSTANCES_ROUTE.to_owned()),
        (Method::GET, format!("/api/signals/{signal_id}")),
        (
            Method::GET,
            format!("/api/workflows/instances/{workflow_instance_id}/context"),
        ),
        (
            Method::GET,
            format!("/api/workflows/instances/{workflow_instance_id}/events"),
        ),
        (
            Method::GET,
            format!(
                "/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events"
            ),
        ),
        (
            Method::POST,
            format!("/api/workflows/instances/{workflow_instance_id}/tasks/{task_id}/cancel"),
        ),
        (
            Method::POST,
            format!("/api/workflows/instances/{workflow_instance_id}/replay"),
        ),
        (
            Method::GET,
            format!("/api/workflows/instances/{workflow_instance_id}/replays"),
        ),
        (
            Method::POST,
            format!("/api/workflows/instances/{workflow_instance_id}/patch"),
        ),
        (Method::GET, format!("/api/patches/{patch_id}")),
        (Method::GET, format!("/api/patches/{patch_key}/source")),
        (Method::GET, COMPACTION_QUARANTINE_ROUTE.to_owned()),
        (
            Method::POST,
            format!("/api/compaction/quarantine/{quarantine_id}/redrive"),
        ),
        (
            Method::POST,
            format!("/api/workflows/{workflow_id}/activate"),
        ),
        (
            Method::POST,
            format!("/api/workflows/{workflow_id}/deactivate"),
        ),
    ];
    for (request, (method, path)) in requests.iter().zip(expected_operations) {
        assert_eq!(request.method, method, "method for {path}");
        assert_eq!(request.uri.path(), path, "canonical operation path");
        assert_eq!(
            request.headers.get("Authorization"),
            Some(&HeaderValue::from_static(
                "Bearer aggregate-protocol-secret"
            ))
        );
    }

    assert_query(&requests[2], &[("limit", "7")]);
    assert_query(
        &requests[4],
        &[("limit", "8"), ("date", "2026-08-27"), ("tz", "UTC")],
    );
    assert_query(&requests[6], &[("limit", "9")]);
    assert_query(
        &requests[7],
        &[("tail_batches", "10"), ("before_seq", "50")],
    );
    assert_query(&requests[9], &[("version", "7")]);
    assert_query(&requests[10], &[("year", "2026"), ("tz", "UTC")]);
    assert_query(
        &requests[11],
        &[
            ("workflow_id", workflow_id),
            ("state", "Completed"),
            ("scheduled_from", "2026-08-01T00:00:00Z"),
            ("scheduled_to", "2026-08-31T23:59:59Z"),
            ("cursor", "terminal+/cursor=="),
            ("limit", "11"),
        ],
    );
    assert_query(
        &requests[14],
        &[
            ("task_instance_id", task_instance_id),
            ("occurred_after", "2026-08-01T00:00:00Z"),
            ("occurred_before", "2026-09-01T00:00:00Z"),
            ("category", "Workflow"),
            ("category", "Task"),
            ("event_type", "TaskStarted"),
            ("event_type", "WorkflowCompleted"),
            ("attention", "Waiting"),
            ("attention", "Success"),
            ("workflow_id", workflow_id),
            ("edge_id", task_id),
            ("signal_id", signal_id),
            ("patch_id", patch_id),
            ("cursor", "workflow+/cursor=="),
        ],
    );
    assert_query(
        &requests[15],
        &[
            ("occurred_after", "2026-08-01T00:00:00Z"),
            ("occurred_before", "2026-09-01T00:00:00Z"),
            ("category", "Workflow"),
            ("category", "Task"),
            ("event_type", "TaskStarted"),
            ("event_type", "WorkflowCompleted"),
            ("attention", "Waiting"),
            ("attention", "Success"),
            ("workflow_id", workflow_id),
            ("edge_id", task_id),
            ("signal_id", signal_id),
            ("patch_id", patch_id),
            ("cursor", "task+/cursor=="),
        ],
    );
    assert_query(
        &requests[22],
        &[
            ("state", "quarantined"),
            ("cursor", "quarantine+/cursor=="),
            ("limit", "12"),
        ],
    );
    for index in [0, 1, 3, 5, 8, 12, 13, 16, 17, 18, 19, 20, 21, 23, 24, 25] {
        assert!(
            requests[index].uri.query().is_none(),
            "request {index} must not invent query parameters"
        );
    }

    assert_eq!(
        requests[1].body,
        json!({"nickel_source": "42", "namespace": "aggregate"})
    );
    assert_eq!(
        requests[3].body,
        json!({
            "scheduled_at": scheduled_at,
            "inputs": {"proof": true},
            "name": "aggregate protocol"
        })
    );
    assert_eq!(requests[8].body, json!({"note": "aggregate proof"}));
    assert_eq!(requests[16].body, json!({"note": "aggregate task proof"}));
    assert_eq!(
        requests[17].body,
        json!({
            "idempotency_key": "aggregate-replay-key",
            "resume_from": [task_id],
            "name": "aggregate replay",
            "inputs": {"proof": true}
        })
    );
    assert_eq!(requests[19].body, json!({"nickel_source": nickel_patch}));
    for index in [
        0, 2, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 18, 20, 21, 22, 23, 24, 25,
    ] {
        assert_eq!(
            requests[index].body,
            Value::Null,
            "request {index} must not invent a body"
        );
    }

    for (index, value) in [
        (3, "aggregate-trigger-key"),
        (8, "aggregate-cancel-key"),
        (16, "aggregate-task-cancel-key"),
        (23, "aggregate-redrive-key"),
    ] {
        assert_eq!(
            requests[index].headers.get("Idempotency-Key"),
            Some(&HeaderValue::from_str(value).expect("static idempotency value"))
        );
    }
    for index in [1, 17, 19, 24, 25] {
        assert!(
            requests[index].headers.get("Idempotency-Key").is_none(),
            "request {index} must not invent an idempotency header"
        );
    }
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == Method::POST)
            .count(),
        9,
        "every state-changing call is sent exactly once without automatic retry"
    );
}

#[tokio::test]
async fn register_workflow_sends_one_fresh_canonical_request_per_outcome() {
    let outcomes = vec![
        (
            StatusCode::ACCEPTED,
            json!({
                "message": "queued",
                "status": "Building",
                "task_count": 2,
                "workflow_id": "workflow-1",
                "workflow_version": 1
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "message": "refreshed",
                "status": "Refreshed",
                "workflow_id": "workflow-1",
                "workflow_version": 1
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "message": "unchanged",
                "status": "NoOp",
                "workflow_id": "workflow-1",
                "workflow_version": 1
            }),
        ),
        (
            StatusCode::ACCEPTED,
            json!({
                "message": "requeued",
                "status": "BuildRequeued",
                "task_count": 2,
                "workflow_id": "workflow-1",
                "workflow_version": 1
            }),
        ),
    ];
    let fake_api = FakeApi::spawn(
        outcomes
            .iter()
            .map(|(status, body)| FakeResponse::json(*status, body.clone()))
            .collect(),
    )
    .await;
    let bearer_token = "mcp-test-bearer-secret";
    let environment_endpoint = "http://192.0.2.1:6000/environment-endpoint-secret";
    let mut process = McpChild::spawn(
        Some(&fake_api.endpoint),
        Some(environment_endpoint),
        Some(bearer_token),
    )
    .await;
    process.initialize().await;

    let arguments = json!({
        "nickel_source": "let Workflow = import \"workflow.ncl\" in Workflow",
        "namespace": "engineering"
    });
    for (index, (status, body)) in outcomes.iter().enumerate() {
        let response = process
            .register_workflow(index as u64 + 10, arguments.clone())
            .await;
        assert_observation(&response, *status, body);
    }

    let (_, diagnostics) = process.finish().await;
    assert!(!diagnostics.contains(&fake_api.endpoint));
    assert!(!diagnostics.contains(environment_endpoint));
    assert!(!diagnostics.contains(bearer_token));

    let requests = fake_api.requests();
    assert_eq!(requests.len(), outcomes.len() + 1);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[0].body, Value::Null);
    assert_eq!(
        requests[0]
            .headers
            .get(AUTHORIZATION)
            .expect("OpenAPI Authorization header"),
        "Bearer mcp-test-bearer-secret"
    );
    for request in &requests[1..] {
        assert_eq!(request.method, Method::POST);
        assert_eq!(request.uri.path(), REGISTER_ROUTE);
        assert_eq!(request.body, arguments);
        assert_eq!(
            request
                .headers
                .get(AUTHORIZATION)
                .expect("Authorization header"),
            "Bearer mcp-test-bearer-secret"
        );
        assert!(request
            .headers
            .get(CONTENT_TYPE)
            .expect("Content-Type header")
            .to_str()
            .expect("Content-Type text")
            .starts_with("application/json"));
        assert!(!request.headers.contains_key("idempotency-key"));
    }
}

#[tokio::test]
async fn register_workflow_does_not_follow_redirect_or_leak_configuration() {
    let bearer_token = "redirect-bearer-secret";
    let fake_api = FakeApi::spawn(Vec::new()).await;
    let response_secret = format!("{}/response-secret", fake_api.endpoint);
    {
        let mut state = fake_api.state.lock().expect("fake API state lock");
        state.register_responses.push_back(FakeResponse::redirect(
            format!("{REGISTER_ROUTE}?secret=redirect-secret"),
            json!({"message": response_secret}),
        ));
    }

    let mut process = McpChild::spawn(None, Some(&fake_api.endpoint), Some(bearer_token)).await;
    process.initialize().await;
    let response = process
        .register_workflow(20, json!({"nickel_source": "42"}))
        .await;
    assert_eq!(response["result"]["isError"], true);
    assert_eq!(
        response["result"]["structuredContent"]["error"]["code"],
        "invalid_api_response"
    );
    assert_eq!(
        response["result"]["structuredContent"]["http_status"],
        StatusCode::TEMPORARY_REDIRECT.as_u16()
    );
    let public_response = response.to_string();
    assert!(!public_response.contains(&fake_api.endpoint));
    assert!(!public_response.contains("redirect-secret"));
    assert!(!public_response.contains(bearer_token));

    let (_, diagnostics) = process.finish().await;
    assert!(!diagnostics.contains(&fake_api.endpoint));
    assert!(!diagnostics.contains("redirect-secret"));
    assert!(!diagnostics.contains(bearer_token));
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].uri.path(), REGISTER_ROUTE);
    assert_eq!(requests[1].body, json!({"nickel_source": "42"}));
}

#[tokio::test]
async fn register_failures_map_to_bounded_protocol_error_observations() {
    let mapped_failures = [
        (StatusCode::BAD_REQUEST, "invalid_input"),
        (StatusCode::UNAUTHORIZED, "unauthenticated"),
        (StatusCode::FORBIDDEN, "forbidden"),
        (StatusCode::NOT_FOUND, "not_found"),
        (StatusCode::REQUEST_TIMEOUT, "timeout"),
        (StatusCode::CONFLICT, "conflict"),
        (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        (StatusCode::SERVICE_UNAVAILABLE, "api_unavailable"),
    ];
    let mut responses = mapped_failures
        .iter()
        .map(|(status, code)| {
            FakeResponse::json(*status, json!({"error": format!("public {code} failure")}))
        })
        .collect::<Vec<_>>();
    responses.extend([
        FakeResponse::json(
            StatusCode::IM_A_TEAPOT,
            json!({"error": "an unknown status must not be guessed"}),
        ),
        FakeResponse::raw(StatusCode::OK, b"{malformed JSON".to_vec()),
        FakeResponse::json(
            StatusCode::OK,
            json!({
                "message": "missing required outcome fields",
                "status": "NoOp"
            }),
        ),
        FakeResponse::json(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "Bearer configured-bearer-secret at https://internal.example leaked request body"
            }),
        ),
        FakeResponse::json(
            StatusCode::BAD_REQUEST,
            json!({"error": "\u{00e9}".repeat(3_000)}),
        ),
    ]);

    let fake_api = FakeApi::spawn(responses).await;
    let mut process = McpChild::spawn(
        Some(&fake_api.endpoint),
        None,
        Some("configured-bearer-secret"),
    )
    .await;
    process.initialize().await;
    let arguments = json!({
        "nickel_source": "let safe_fixture = 1 in safe_fixture",
        "namespace": "failure-fixture"
    });

    for (index, (status, code)) in mapped_failures.iter().enumerate() {
        let response = process
            .register_workflow(index as u64 + 200, arguments.clone())
            .await;
        assert_failure(
            &response,
            code,
            Some(*status),
            &format!("public {code} failure"),
        );
    }

    let unexpected = process.register_workflow(220, arguments.clone()).await;
    assert_failure(
        &unexpected,
        "invalid_api_response",
        Some(StatusCode::IM_A_TEAPOT),
        "an unknown status must not be guessed",
    );

    let malformed = process.register_workflow(221, arguments.clone()).await;
    assert_failure(
        &malformed,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Register response",
    );

    let wrong_shape = process.register_workflow(222, arguments.clone()).await;
    assert_failure(
        &wrong_shape,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Register response",
    );

    let secret_bearing = process.register_workflow(223, arguments.clone()).await;
    assert_failure(
        &secret_bearing,
        "invalid_input",
        Some(StatusCode::BAD_REQUEST),
        "API component rejected Register input",
    );
    let secret_projection = secret_bearing.to_string();
    assert!(!secret_projection.contains("configured-bearer-secret"));
    assert!(!secret_projection.contains("internal.example"));
    assert!(!secret_projection.contains("leaked request body"));

    let oversized_message = process.register_workflow(224, arguments).await;
    assert_error_code(&oversized_message, "invalid_input");
    let bounded_message = oversized_message["result"]["structuredContent"]["error"]["message"]
        .as_str()
        .expect("bounded public message");
    assert_eq!(bounded_message.len(), 4 * 1024);
    assert!(bounded_message.is_char_boundary(bounded_message.len()));

    let (_, diagnostics) = process.finish().await;
    assert!(!diagnostics.contains(&fake_api.endpoint));
    assert!(!diagnostics.contains("configured-bearer-secret"));
    assert!(!diagnostics.contains("internal.example"));
}

#[tokio::test]
async fn validation_and_unavailable_transport_use_failure_envelope() {
    let fake_api = FakeApi::spawn(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let invalid = process
        .register_workflow(230, json!({"namespace": "missing-source"}))
        .await;
    assert_failure(
        &invalid,
        "invalid_input",
        None,
        "register_workflow arguments do not match declared schema",
    );
    process.finish().await;
    let requests = fake_api.requests();
    assert!(
        requests.is_empty(),
        "invalid arguments must fail before compatibility HTTP"
    );

    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("reserve unavailable endpoint");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("unavailable endpoint address")
    );
    drop(listener);
    let mut process = McpChild::spawn(Some(&endpoint), None, None).await;
    process.initialize().await;
    let unavailable = process
        .register_workflow(231, json!({"nickel_source": "42"}))
        .await;
    assert_failure(
        &unavailable,
        "api_unavailable",
        None,
        "API component OpenAPI document is unavailable",
    );
    let (_, diagnostics) = process.finish().await;
    assert!(!diagnostics.contains(&endpoint));
}

#[tokio::test]
async fn unavailable_openapi_is_retried_before_register() {
    let data = json!({
        "message": "Workflow unchanged",
        "status": "NoOp",
        "workflow_id": "00000000-0000-0000-0000-000000000001",
        "workflow_version": 1
    });
    let fake_api = FakeApi::spawn_with_openapi(
        vec![
            FakeResponse::json(StatusCode::NOT_FOUND, json!({"message": "missing"})),
            FakeResponse::json(StatusCode::OK, compatible_openapi()),
        ],
        vec![FakeResponse::json(StatusCode::OK, data.clone())],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;

    let initialized = process.initialize().await;
    assert_eq!(initialized["result"]["serverInfo"]["name"], "tickr-cli");
    let tools = process.list_tools(102).await;
    assert_eq!(tools["result"]["tools"].as_array().map(Vec::len), Some(25));
    assert!(fake_api.requests().is_empty());

    let unavailable = process
        .register_workflow(103, json!({"nickel_source": "42"}))
        .await;
    assert_error_code(&unavailable, "api_unavailable");
    let requests_after_unavailable = fake_api.requests();
    assert_eq!(requests_after_unavailable.len(), 1);
    assert_eq!(requests_after_unavailable[0].uri.path(), OPENAPI_ROUTE);

    let registered = process
        .register_workflow(104, json!({"nickel_source": "42"}))
        .await;
    assert_observation(&registered, StatusCode::OK, &data);
    process.finish().await;

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[2].uri.path(), REGISTER_ROUTE);
}

#[tokio::test]
async fn incompatible_api_version_is_rejected_and_cached() {
    let mut document = compatible_openapi();
    document["info"]["version"] = json!("1.2.0");
    assert_incompatible_document_is_cached(document).await;
}

#[tokio::test]
async fn missing_required_route_is_rejected_and_cached() {
    let mut document = compatible_openapi();
    document["paths"]
        .as_object_mut()
        .expect("OpenAPI paths")
        .remove(
            "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs",
        );
    assert_incompatible_document_is_cached(document).await;
}

#[tokio::test]
async fn workflow_instance_context_route_is_required_and_incompatibility_is_cached() {
    let mut document = compatible_openapi();
    document["paths"]
        .as_object_mut()
        .expect("OpenAPI paths")
        .remove(WORKFLOW_INSTANCE_CONTEXT_ROUTE);
    assert_incompatible_document_is_cached(document).await;
}

#[tokio::test]
async fn scoped_event_routes_and_filter_compatibility_are_required() {
    for route in [WORKFLOW_INSTANCE_EVENTS_ROUTE, TASK_INSTANCE_EVENTS_ROUTE] {
        let mut document = compatible_openapi();
        document["paths"]
            .as_object_mut()
            .expect("OpenAPI paths")
            .remove(route);
        assert_incompatible_document_is_cached(document).await;
    }

    for (route, parameter) in [
        (WORKFLOW_INSTANCE_EVENTS_ROUTE, "task_instance_id"),
        (TASK_INSTANCE_EVENTS_ROUTE, "cursor"),
    ] {
        let mut document = compatible_openapi();
        document["paths"][route]["get"]["parameters"]
            .as_array_mut()
            .expect("scoped event query parameters")
            .retain(|candidate| candidate["name"] != parameter);
        assert_incompatible_document_is_cached(document).await;
    }
}

#[tokio::test]
async fn wrong_required_method_is_rejected_and_cached() {
    let mut document = compatible_openapi();
    let register_path = document["paths"][REGISTER_ROUTE]
        .as_object_mut()
        .expect("Register path");
    let operation = register_path.remove("post").expect("Register POST");
    register_path.insert("get".to_owned(), operation);
    assert_incompatible_document_is_cached(document).await;
}

#[tokio::test]
async fn missing_list_limit_is_rejected_and_cached() {
    let mut document = compatible_openapi();
    document["paths"]["/api/workflows/instances/{id}/tasks"]["get"]["parameters"] = json!([]);
    assert_incompatible_document_is_cached(document).await;
}

#[tokio::test]
async fn task_cancel_idempotency_header_compatibility_is_exact() {
    let mut missing = compatible_openapi();
    missing["paths"][TASK_CANCEL_OPENAPI_ROUTE]["post"]["parameters"] = json!([]);

    let mut misplaced = compatible_openapi();
    misplaced["paths"][TASK_CANCEL_OPENAPI_ROUTE]["post"]["parameters"][0]["in"] = json!("query");

    let mut mistyped = compatible_openapi();
    mistyped["paths"][TASK_CANCEL_OPENAPI_ROUTE]["post"]["parameters"][0]["schema"]["type"] =
        json!("integer");

    let mut required = compatible_openapi();
    required["paths"][TASK_CANCEL_OPENAPI_ROUTE]["post"]["parameters"][0]["required"] = json!(true);

    for document in [missing, misplaced, mistyped, required] {
        assert_incompatible_document_is_cached(document).await;
    }
}

#[tokio::test]
async fn unsafe_plaintext_endpoint_is_rejected_before_any_request() {
    let endpoint = "http://192.0.2.1:6000/endpoint-secret";
    let bearer_token = "unsafe-endpoint-bearer-secret";
    let output = timeout(
        IO_TIMEOUT,
        Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
            .arg("mcp")
            .arg("--api-endpoint")
            .arg(endpoint)
            .env_clear()
            .env(API_BEARER_TOKEN_ENV, bearer_token)
            .output(),
    )
    .await
    .expect("unsafe MCP configuration did not exit")
    .expect("launch MCP facade with unsafe endpoint");

    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let diagnostics = String::from_utf8(output.stderr).expect("UTF-8 diagnostics");
    assert!(diagnostics.contains("plaintext MCP API endpoint must use a loopback host"));
    assert!(!diagnostics.contains(endpoint));
    assert!(!diagnostics.contains("endpoint-secret"));
    assert!(!diagnostics.contains(bearer_token));
}

fn register_data_for_encoded_observation_size(target_bytes: usize) -> Value {
    let mut data = json!({
        "message": "",
        "status": "NoOp",
        "workflow_id": "workflow-payload-boundary",
        "workflow_version": 1,
    });
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline operation envelope")
        .len();
    let filler_bytes = target_bytes
        .checked_sub(base_bytes)
        .expect("target accommodates operation envelope");
    assert!(filler_bytes >= 2, "target accommodates UTF-8 fixture");
    data["message"] = json!(format!("é{}", "a".repeat(filler_bytes - 2)));

    let sized_observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    assert_eq!(
        serde_json::to_vec(&sized_observation)
            .expect("encode sized operation envelope")
            .len(),
        target_bytes
    );
    data
}

#[tokio::test]
async fn register_source_bound_uses_utf8_bytes_before_any_http_request() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;

    let accepted_data = json!({
        "message": "unchanged",
        "status": "NoOp",
        "workflow_id": "workflow-1",
        "workflow_version": 1,
    });
    let fake_api = FakeApi::spawn(vec![FakeResponse::json(
        StatusCode::OK,
        accepted_data.clone(),
    )])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let exact_source = format!("é{}", "a".repeat(PAYLOAD_LIMIT - 2));
    assert_eq!(exact_source.len(), PAYLOAD_LIMIT);
    let oversized = process
        .register_workflow(300, json!({"nickel_source": format!("{exact_source}x")}))
        .await;
    assert_failure(
        &oversized,
        "invalid_input",
        None,
        "nickel_source exceeds 512 KiB limit",
    );
    assert!(
        fake_api.requests().is_empty(),
        "oversized source must fail before compatibility HTTP"
    );

    let accepted = process
        .register_workflow(301, json!({"nickel_source": exact_source}))
        .await;
    assert_observation(&accepted, StatusCode::OK, &accepted_data);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].uri.path(), REGISTER_ROUTE);
}

#[tokio::test]
async fn encoded_operation_envelope_accepts_limit_and_rejects_next_byte() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;

    let exact_data = register_data_for_encoded_observation_size(PAYLOAD_LIMIT);
    let oversized_data = register_data_for_encoded_observation_size(PAYLOAD_LIMIT + 1);
    let fake_api = FakeApi::spawn(vec![
        FakeResponse::json(StatusCode::OK, exact_data.clone()),
        FakeResponse::json(StatusCode::OK, oversized_data),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let exact = process
        .register_workflow(310, json!({"nickel_source": "42"}))
        .await;
    assert_observation(&exact, StatusCode::OK, &exact_data);
    let exact_observation = &exact["result"]["structuredContent"];
    assert_eq!(
        serde_json::to_vec(exact_observation)
            .expect("encode returned operation envelope")
            .len(),
        PAYLOAD_LIMIT
    );

    let oversized = process
        .register_workflow(311, json!({"nickel_source": "42"}))
        .await;
    assert_error_code(&oversized, "response_too_large");
    let observation = &oversized["result"]["structuredContent"];
    assert_eq!(observation["error"]["observed_bytes"], PAYLOAD_LIMIT + 1);
    assert_eq!(observation["error"]["limit_bytes"], PAYLOAD_LIMIT);
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert!(
        observation.get("data").is_none(),
        "response-too-large must not expose partial operation data"
    );
    assert!(!oversized.to_string().contains("workflow-payload-boundary"));

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].uri.path(), REGISTER_ROUTE);
    assert_eq!(requests[2].uri.path(), REGISTER_ROUTE);
}

#[tokio::test]
async fn error_message_bound_preserves_multibyte_utf8_and_encoded_result_limit() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    const MESSAGE_LIMIT: usize = 4 * 1024;

    let fake_api = FakeApi::spawn(vec![FakeResponse::json(
        StatusCode::BAD_REQUEST,
        json!({"error": "é".repeat(MESSAGE_LIMIT / 2 + 1)}),
    )])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let response = process
        .register_workflow(320, json!({"nickel_source": "42"}))
        .await;
    assert_error_code(&response, "invalid_input");
    let observation = &response["result"]["structuredContent"];
    let message = observation["error"]["message"]
        .as_str()
        .expect("bounded public error message");
    assert_eq!(message.len(), MESSAGE_LIMIT);
    assert_eq!(message, "é".repeat(MESSAGE_LIMIT / 2));
    assert!(message.is_char_boundary(message.len()));
    assert!(
        serde_json::to_vec(observation)
            .expect("encode error observation")
            .len()
            <= PAYLOAD_LIMIT
    );

    process.finish().await;
}

#[tokio::test]
async fn list_workflows_forwards_default_and_requested_limits_with_fresh_ordered_data() {
    let first_rows = json!([
        {
            "id": "00000000-0000-0000-0000-000000000001",
            "namespace": "alpha",
            "slug": "first",
            "name": "First",
            "trigger": {"type": "manual"},
            "build_status": "Ready",
            "completed_runs": 3,
            "operation_extension": {"preserved": true}
        },
        {
            "id": "00000000-0000-0000-0000-000000000002",
            "namespace": "beta",
            "slug": "second",
            "name": "Second",
            "trigger": {"type": "manual"},
            "build_status": "Building",
            "completed_runs": 0
        }
    ]);
    let second_rows = json!([first_rows[1].clone()]);
    let fake_api = FakeApi::spawn_with_workflow_lists(vec![
        FakeResponse::json(StatusCode::OK, first_rows.clone()).with_truncated_header("false"),
        FakeResponse::json(StatusCode::OK, second_rows.clone()).with_truncated_header("true"),
    ])
    .await;
    let mut process =
        McpChild::spawn(Some(&fake_api.endpoint), None, Some("workflow-list-token")).await;
    process.initialize().await;

    let default_limit = process.list_workflows(300, json!({})).await;
    assert_observation(&default_limit, StatusCode::OK, &first_rows);
    assert_eq!(
        default_limit["result"]["structuredContent"]["meta"]["truncated"],
        false
    );

    let requested_limit = process.list_workflows(301, json!({"limit": 1})).await;
    assert_observation(&requested_limit, StatusCode::OK, &second_rows);
    assert_eq!(
        requested_limit["result"]["structuredContent"]["meta"]["truncated"],
        true
    );

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (request, limit) in requests[1..].iter().zip(["limit=50", "limit=1"]) {
        assert_eq!(request.method, Method::GET);
        assert_eq!(request.uri.path(), WORKFLOW_LIST_ROUTE);
        assert_eq!(request.uri.query(), Some(limit));
        assert_eq!(request.body, Value::Null);
        assert_eq!(
            request.headers[AUTHORIZATION],
            HeaderValue::from_static("Bearer workflow-list-token")
        );
    }

    process.finish().await;
}

#[tokio::test]
async fn list_workflows_rejects_invalid_limits_before_http() {
    let fake_api = FakeApi::spawn_with_workflow_lists(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for (id, arguments) in [
        (310, json!({"limit": 0})),
        (311, json!({"limit": 201})),
        (312, json!({"limit": null})),
        (313, json!({"limit": 1, "unexpected": true})),
    ] {
        let response = process.list_workflows(id, arguments).await;
        assert_failure(
            &response,
            "invalid_input",
            None,
            if id == 310 || id == 311 {
                "limit must be between 1 and 200"
            } else {
                "list_workflows arguments do not match declared schema"
            },
        );
    }
    assert!(
        fake_api.requests().is_empty(),
        "invalid bounds must fail before compatibility or Workflow-list HTTP"
    );

    process.finish().await;
}

#[tokio::test]
async fn list_workflows_rejects_malformed_missing_metadata_and_oversized_responses_atomically() {
    let oversized_rows = json!([{"payload": "x".repeat(512 * 1024)}]);
    let fake_api = FakeApi::spawn_with_workflow_lists(vec![
        FakeResponse::raw(StatusCode::OK, b"{malformed JSON".to_vec())
            .with_truncated_header("false"),
        FakeResponse::json(StatusCode::OK, json!({"not": "an array"}))
            .with_truncated_header("false"),
        FakeResponse::json(StatusCode::OK, json!([])),
        FakeResponse::json(StatusCode::OK, oversized_rows).with_truncated_header("true"),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for id in [320, 321] {
        let response = process.list_workflows(id, json!({"limit": 50})).await;
        assert_failure(
            &response,
            "invalid_api_response",
            Some(StatusCode::OK),
            "API component returned an invalid Workflow list response",
        );
        assert!(
            response["result"]["structuredContent"]
                .get("data")
                .is_none(),
            "malformed responses must not expose partial rows"
        );
    }

    let missing_header = process.list_workflows(322, json!({"limit": 50})).await;
    assert_failure(
        &missing_header,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Workflow list truncation header",
    );

    let oversized = process.list_workflows(323, json!({"limit": 50})).await;
    assert_error_code(&oversized, "response_too_large");
    let observation = &oversized["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert!(observation.get("data").is_none());
    assert!(observation.get("meta").is_none());
    assert!(observation["error"]["observed_bytes"]
        .as_u64()
        .is_some_and(|bytes| bytes > 512 * 1024));
    assert_eq!(observation["error"]["limit_bytes"], 512 * 1024);

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(
        requests[1..]
            .iter()
            .all(|request| request.uri.path() == WORKFLOW_LIST_ROUTE),
        "every valid invocation performs exactly one Workflow-list GET"
    );

    process.finish().await;
}

#[tokio::test]
async fn trigger_workflow_forwards_optional_fields_and_preserves_deduplication() {
    let workflow_id = "11111111-1111-4111-8111-111111111111";
    let signal_id = "22222222-2222-4222-8222-222222222222";
    let idempotency_key = "trigger-key-Case-Sensitive-42";
    let scheduled_at = "2026-08-25T12:34:56+02:00";
    let first_data = json!({
        "signal_id": signal_id,
        "scheduled_at": scheduled_at,
        "deduplicated": false
    });
    let deduplicated_data = json!({
        "signal_id": signal_id,
        "scheduled_at": scheduled_at,
        "deduplicated": true
    });
    let fake_api = FakeApi::spawn_with_triggers(vec![
        FakeResponse::json(StatusCode::OK, first_data.clone()),
        FakeResponse::json(StatusCode::ACCEPTED, deduplicated_data.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let arguments = json!({
        "workflow_id": workflow_id,
        "idempotency_key": idempotency_key,
        "scheduled_at": scheduled_at,
        "inputs": {
            "count": 3,
            "nested": {"enabled": true}
        },
        "name": "nightly reconciliation"
    });

    let first = process.trigger_workflow(300, arguments.clone()).await;
    assert_observation(&first, StatusCode::OK, &first_data);
    let deduplicated = process.trigger_workflow(301, arguments).await;
    assert_observation(&deduplicated, StatusCode::ACCEPTED, &deduplicated_data);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for request in &requests[1..] {
        assert_eq!(request.method, Method::POST);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/{workflow_id}/trigger")
        );
        assert_eq!(
            request
                .headers
                .get("Idempotency-Key")
                .expect("Idempotency-Key header")
                .to_str()
                .expect("Idempotency-Key text"),
            idempotency_key
        );
        assert_eq!(
            request.body,
            json!({
                "scheduled_at": scheduled_at,
                "inputs": {
                    "count": 3,
                    "nested": {"enabled": true}
                },
                "name": "nightly reconciliation"
            })
        );
        assert!(request.body.get("workflow_id").is_none());
        assert!(request.body.get("idempotency_key").is_none());
    }
}

#[tokio::test]
async fn trigger_workflow_rejects_facade_owned_invalid_fields_before_http() {
    let fake_api = FakeApi::spawn_with_triggers(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let workflow_id = "11111111-1111-4111-8111-111111111111";
    let invalid_arguments = [
        json!({"workflow_id": "not-a-uuid", "idempotency_key": "key"}),
        json!({"workflow_id": workflow_id, "idempotency_key": ""}),
        json!({"workflow_id": workflow_id, "idempotency_key": "bad\nkey"}),
        json!({
            "workflow_id": workflow_id,
            "idempotency_key": "key",
            "scheduled_at": "tomorrow"
        }),
        json!({
            "workflow_id": workflow_id,
            "idempotency_key": "key",
            "inputs": ["not", "an", "object"]
        }),
        json!({
            "workflow_id": workflow_id,
            "idempotency_key": "key",
            "name": "é".repeat(201)
        }),
    ];

    for (index, arguments) in invalid_arguments.into_iter().enumerate() {
        let response = process
            .trigger_workflow(320 + index as u64, arguments)
            .await;
        assert_error_code(&response, "invalid_input");
    }

    process.finish().await;
    assert!(
        fake_api.requests().is_empty(),
        "validation must precede compatibility and operation HTTP"
    );
}

#[tokio::test]
async fn trigger_workflow_never_retries_ambiguous_failure_but_allows_explicit_same_key_retry() {
    let workflow_id = "11111111-1111-4111-8111-111111111111";
    let signal_id = "22222222-2222-4222-8222-222222222222";
    let idempotency_key = "stable-trigger-key";
    let deduplicated_data = json!({
        "signal_id": signal_id,
        "scheduled_at": null,
        "deduplicated": true
    });
    let fake_api = FakeApi::spawn_with_triggers(vec![
        FakeResponse::abort(StatusCode::ACCEPTED),
        FakeResponse::json(StatusCode::ACCEPTED, deduplicated_data.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let arguments = json!({
        "workflow_id": workflow_id,
        "idempotency_key": idempotency_key
    });

    let ambiguous = process.trigger_workflow(340, arguments.clone()).await;
    assert_error_code(&ambiguous, "api_unavailable");
    let after_ambiguous = fake_api.requests();
    assert_eq!(after_ambiguous.len(), 2);
    assert_eq!(
        after_ambiguous[1].uri.path(),
        format!("/api/workflows/{workflow_id}/trigger")
    );

    let explicit_retry = process.trigger_workflow(341, arguments).await;
    assert_observation(&explicit_retry, StatusCode::ACCEPTED, &deduplicated_data);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    for request in &requests[1..] {
        assert_eq!(
            request
                .headers
                .get("Idempotency-Key")
                .expect("Idempotency-Key header"),
            HeaderValue::from_static(idempotency_key)
        );
        assert_eq!(request.body, json!({}));
    }
}

#[tokio::test]
async fn list_workflow_instances_forwards_filters_and_preserves_fresh_degraded_metadata() {
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let first_rows = json!([
        {
            "id": "00000000-0000-0000-0000-000000000102",
            "workflow_id": workflow_id,
            "scheduled_at": "2026-08-24T14:00:00Z",
            "status": "Running",
            "operation_extension": {"preserved": true}
        },
        {
            "id": "00000000-0000-0000-0000-000000000101",
            "workflow_id": workflow_id,
            "scheduled_at": "2026-08-24T13:00:00Z",
            "status": "Completed"
        }
    ]);
    let second_rows = json!([first_rows[0].clone()]);
    let fake_api = FakeApi::spawn_with_workflow_instance_lists(vec![
        FakeResponse::json(StatusCode::OK, first_rows.clone())
            .with_truncated_header("true")
            .with_live_data_available_header("false"),
        FakeResponse::json(StatusCode::OK, second_rows.clone())
            .with_truncated_header("false")
            .with_live_data_available_header("true"),
    ])
    .await;
    let mut process =
        McpChild::spawn(Some(&fake_api.endpoint), None, Some("instance-list-token")).await;
    process.initialize().await;

    let archive_only = process
        .list_workflow_instances(400, json!({"workflow_id": workflow_id}))
        .await;
    assert_observation(&archive_only, StatusCode::OK, &first_rows);
    assert_eq!(
        archive_only["result"]["structuredContent"]["meta"]["truncated"],
        true
    );
    assert_eq!(
        archive_only["result"]["structuredContent"]["meta"]["live_data_available"],
        false
    );

    let live = process
        .list_workflow_instances(
            401,
            json!({
                "workflow_id": workflow_id,
                "limit": 1,
                "date": "2026-08-24",
                "tz": "America/New_York"
            }),
        )
        .await;
    assert_observation(&live, StatusCode::OK, &second_rows);
    assert_eq!(
        live["result"]["structuredContent"]["meta"]["truncated"],
        false
    );
    assert_eq!(
        live["result"]["structuredContent"]["meta"]["live_data_available"],
        true
    );

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (request, query) in requests[1..]
        .iter()
        .zip(["limit=50", "limit=1&date=2026-08-24&tz=America%2FNew_York"])
    {
        assert_eq!(request.method, Method::GET);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/{workflow_id}/instances")
        );
        assert_eq!(request.uri.query(), Some(query));
        assert_eq!(request.body, Value::Null);
        assert_eq!(
            request.headers[AUTHORIZATION],
            HeaderValue::from_static("Bearer instance-list-token")
        );
    }

    process.finish().await;
}

#[tokio::test]
async fn list_workflow_instances_rejects_identity_bounds_date_and_timezone_before_http() {
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let fake_api = FakeApi::spawn_with_workflow_instance_lists(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let cases = [
        (
            410,
            json!({"workflow_id": "not-a-uuid"}),
            "workflow_id must be a UUID",
        ),
        (
            411,
            json!({"workflow_id": workflow_id, "limit": 0}),
            "limit must be between 1 and 200",
        ),
        (
            412,
            json!({"workflow_id": workflow_id, "limit": 201}),
            "limit must be between 1 and 200",
        ),
        (
            413,
            json!({"workflow_id": workflow_id, "date": "2026-02-30"}),
            "date must be a valid local date in YYYY-MM-DD format",
        ),
        (
            414,
            json!({"workflow_id": workflow_id, "tz": "Not/AZone"}),
            "tz must be an IANA timezone",
        ),
        (
            415,
            json!({"workflow_id": workflow_id, "unexpected": true}),
            "list_workflow_instances arguments do not match declared schema",
        ),
    ];
    for (id, arguments, message) in cases {
        let response = process.list_workflow_instances(id, arguments).await;
        assert_failure(&response, "invalid_input", None, message);
    }
    assert!(
        fake_api.requests().is_empty(),
        "invalid Workflow-instance inputs must fail before compatibility or operation HTTP"
    );

    process.finish().await;
}

#[tokio::test]
async fn list_workflow_instances_rejects_invalid_metadata_and_oversized_rows_without_partial_data()
{
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let oversized_rows = json!([{
        "id": "00000000-0000-0000-0000-000000000101",
        "archive_payload": "x".repeat(512 * 1024)
    }]);
    let fake_api = FakeApi::spawn_with_workflow_instance_lists(vec![
        FakeResponse::json(StatusCode::OK, json!([])).with_live_data_available_header("false"),
        FakeResponse::json(StatusCode::OK, json!([]))
            .with_truncated_header("true")
            .with_live_data_available_header("unavailable"),
        FakeResponse::json(StatusCode::OK, oversized_rows)
            .with_truncated_header("true")
            .with_live_data_available_header("false"),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_truncation = process
        .list_workflow_instances(420, json!({"workflow_id": workflow_id}))
        .await;
    assert_failure(
        &invalid_truncation,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Workflow-instance list truncation header",
    );

    let invalid_live_data = process
        .list_workflow_instances(421, json!({"workflow_id": workflow_id}))
        .await;
    assert_failure(
        &invalid_live_data,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Workflow-instance live-data header",
    );

    let oversized = process
        .list_workflow_instances(422, json!({"workflow_id": workflow_id}))
        .await;
    assert_error_code(&oversized, "response_too_large");
    let observation = &oversized["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert!(observation.get("data").is_none());
    assert!(observation.get("meta").is_none());
    assert!(observation["error"]["observed_bytes"]
        .as_u64()
        .is_some_and(|bytes| bytes > 512 * 1024));
    assert_eq!(observation["error"]["limit_bytes"], 512 * 1024);

    process.finish().await;
}

fn workflow_calendar_fixture(year: i32, timezone: &str, dates: &[&str]) -> Value {
    let days = dates
        .iter()
        .enumerate()
        .map(|(index, date)| {
            let completed = i64::try_from(index + 1).expect("small fixture count");
            json!({
                "date": date,
                "completed": completed,
                "failed": 1,
                "cancelled": 0,
                "in_progress": 2,
                "scheduled": 3,
                "total": completed + 6,
                "future_day_field": {"retained": true}
            })
        })
        .collect::<Vec<_>>();
    json!({
        "year": year,
        "tz": timezone,
        "days": days,
        "live_data_available": true,
        "future_calendar_field": ["retained"]
    })
}

fn terminal_workflow_instance_fixture(
    workflow_instance_id: &str,
    workflow_id: &str,
    state: &str,
    scheduled_at: Option<&str>,
    archived_at: &str,
) -> Value {
    json!({
        "id": workflow_instance_id,
        "workflow_instance_code": format!("WI-{}", &workflow_instance_id[..8]),
        "workflow_id": workflow_id,
        "workflow_version": 7,
        "name": format!("{state} fixture"),
        "state": state,
        "scheduled_at": scheduled_at,
        "archived_at": archived_at,
        "task_count": 3,
        "future_instance_field": {"retained": true}
    })
}

#[tokio::test]
async fn operational_reads_preserve_fresh_calendar_and_terminal_pages_without_followups() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let first_calendar =
        workflow_calendar_fixture(2026, "America/New_York", &["2026-01-02", "2026-12-31"]);
    let second_calendar = workflow_calendar_fixture(2026, "UTC", &["2026-08-26"]);
    let terminal_page = json!({
        "items": [
            terminal_workflow_instance_fixture(
                "00000000-0000-4000-8000-000000000102",
                workflow_id,
                "Completed",
                Some("2026-08-26T12:00:00Z"),
                "2026-08-26T12:03:00Z",
            ),
            terminal_workflow_instance_fixture(
                "00000000-0000-4000-8000-000000000101",
                workflow_id,
                "Failed",
                Some("2026-08-25T12:00:00Z"),
                "2026-08-25T12:02:00Z",
            )
        ],
        "next_cursor": "opaque-next-cursor",
        "future_page_field": {"snapshot_consistency": "not_claimed"}
    });
    let empty_terminal_page = json!({"items": [], "next_cursor": null});
    let fake_api = FakeApi::spawn_with_operational_reads(
        vec![
            FakeResponse::json(StatusCode::OK, first_calendar.clone()),
            FakeResponse::json(StatusCode::OK, second_calendar.clone()),
        ],
        vec![
            FakeResponse::json(StatusCode::OK, terminal_page.clone()),
            FakeResponse::json(StatusCode::OK, empty_terminal_page.clone()),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let first = process
        .call_tool(
            300,
            "get_workflow_calendar",
            json!({
                "workflow_id": workflow_id,
                "year": 2026,
                "tz": "America/New_York"
            }),
        )
        .await;
    assert_observation(&first, StatusCode::OK, &first_calendar);
    let second = process
        .call_tool(
            301,
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": 2026}),
        )
        .await;
    assert_observation(&second, StatusCode::OK, &second_calendar);
    let filtered_terminal = process
        .call_tool(
            302,
            "list_terminal_workflow_instances",
            json!({
                "workflow_id": workflow_id,
                "state": "Completed",
                "scheduled_from": "2026-08-01T00:00:00Z",
                "scheduled_to": "2026-08-31T23:59:59Z",
                "cursor": "opaque+/cursor",
                "limit": 2
            }),
        )
        .await;
    assert_observation(&filtered_terminal, StatusCode::OK, &terminal_page);
    let empty_terminal = process
        .call_tool(303, "list_terminal_workflow_instances", json!({}))
        .await;
    assert_observation(&empty_terminal, StatusCode::OK, &empty_terminal_page);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(
        requests[1].uri.path(),
        format!("/api/workflows/{workflow_id}/calendar")
    );
    let first_calendar_url = reqwest::Url::parse(&format!("http://localhost{}", requests[1].uri))
        .expect("calendar request URL");
    let decoded_query = |url: &reqwest::Url| {
        url.query_pairs()
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        decoded_query(&first_calendar_url),
        vec![
            ("year".to_owned(), "2026".to_owned()),
            ("tz".to_owned(), "America/New_York".to_owned()),
        ]
    );
    let second_calendar_url = reqwest::Url::parse(&format!("http://localhost{}", requests[2].uri))
        .expect("calendar request URL");
    assert_eq!(
        decoded_query(&second_calendar_url),
        vec![("year".to_owned(), "2026".to_owned())]
    );
    assert_eq!(requests[3].uri.path(), TERMINAL_WORKFLOW_INSTANCES_ROUTE);
    let terminal_url = reqwest::Url::parse(&format!("http://localhost{}", requests[3].uri))
        .expect("terminal request URL");
    assert_eq!(
        decoded_query(&terminal_url),
        vec![
            ("workflow_id".to_owned(), workflow_id.to_owned()),
            ("state".to_owned(), "Completed".to_owned()),
            (
                "scheduled_from".to_owned(),
                "2026-08-01T00:00:00Z".to_owned(),
            ),
            ("scheduled_to".to_owned(), "2026-08-31T23:59:59Z".to_owned(),),
            ("cursor".to_owned(), "opaque+/cursor".to_owned()),
            ("limit".to_owned(), "2".to_owned()),
        ]
    );
    assert_eq!(requests[4].uri.path(), TERMINAL_WORKFLOW_INSTANCES_ROUTE);
    let empty_terminal_url = reqwest::Url::parse(&format!("http://localhost{}", requests[4].uri))
        .expect("terminal request URL");
    assert_eq!(
        decoded_query(&empty_terminal_url),
        vec![("limit".to_owned(), "50".to_owned())]
    );
}

#[tokio::test]
async fn operational_reads_reject_invalid_inputs_before_http() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let fake_api = FakeApi::spawn_with_operational_reads(Vec::new(), Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_calls = [
        (
            "get_workflow_calendar",
            json!({"workflow_id": "not-a-uuid", "year": 2026}),
        ),
        ("get_workflow_calendar", json!({"workflow_id": workflow_id})),
        (
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": i32::MAX}),
        ),
        (
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": 2026, "tz": "Mars/Olympus"}),
        ),
        (
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": 2026, "extra": true}),
        ),
        (
            "list_terminal_workflow_instances",
            json!({"workflow_id": "not-a-uuid"}),
        ),
        (
            "list_terminal_workflow_instances",
            json!({"state": "InProgress"}),
        ),
        (
            "list_terminal_workflow_instances",
            json!({"scheduled_from": "tomorrow"}),
        ),
        (
            "list_terminal_workflow_instances",
            json!({
                "scheduled_from": "2026-08-27T00:00:00Z",
                "scheduled_to": "2026-08-26T00:00:00Z"
            }),
        ),
        ("list_terminal_workflow_instances", json!({"cursor": ""})),
        ("list_terminal_workflow_instances", json!({"limit": 0})),
        ("list_terminal_workflow_instances", json!({"limit": 101})),
        ("list_terminal_workflow_instances", json!({"extra": true})),
    ];
    for (index, (tool, arguments)) in invalid_calls.into_iter().enumerate() {
        let response = process
            .call_tool(
                320 + u64::try_from(index).expect("small test index"),
                tool,
                arguments,
            )
            .await;
        assert_error_code(&response, "invalid_input");
    }

    process.finish().await;
    assert!(fake_api.requests().is_empty());
}

#[tokio::test]
async fn operational_reads_reject_malformed_and_oversized_successes_atomically() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let mut oversized_calendar = workflow_calendar_fixture(2026, "UTC", &[]);
    oversized_calendar["oversized"] = Value::String("x".repeat(530_000));
    let terminal_instance = terminal_workflow_instance_fixture(
        "00000000-0000-4000-8000-000000000101",
        workflow_id,
        "Completed",
        None,
        "2026-08-26T12:03:00Z",
    );
    let mut oversized_terminal = json!({
        "items": [terminal_instance],
        "next_cursor": "opaque-next-cursor"
    });
    oversized_terminal["oversized"] = Value::String("x".repeat(530_000));
    let fake_api = FakeApi::spawn_with_operational_reads(
        vec![
            FakeResponse::json(
                StatusCode::OK,
                json!({
                    "year": 2026,
                    "tz": "UTC",
                    "days": [],
                    "live_data_available": "yes"
                }),
            ),
            FakeResponse::json(StatusCode::OK, oversized_calendar),
        ],
        vec![
            FakeResponse::json(StatusCode::OK, json!({"items": {}, "next_cursor": null})),
            FakeResponse::json(StatusCode::OK, oversized_terminal),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for (id, tool, arguments, expected_code) in [
        (
            340,
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": 2026}),
            "invalid_api_response",
        ),
        (
            341,
            "get_workflow_calendar",
            json!({"workflow_id": workflow_id, "year": 2026}),
            "response_too_large",
        ),
        (
            342,
            "list_terminal_workflow_instances",
            json!({}),
            "invalid_api_response",
        ),
        (
            343,
            "list_terminal_workflow_instances",
            json!({}),
            "response_too_large",
        ),
    ] {
        let response = process.call_tool(id, tool, arguments).await;
        assert_error_code(&response, expected_code);
        assert!(response["result"]["structuredContent"]["data"].is_null());
    }

    process.finish().await;
    assert_eq!(fake_api.requests().len(), 5);
}

fn remove_openapi_query_parameter(document: &mut Value, path: &str, parameter_name: &str) {
    document["paths"][path]["get"]["parameters"]
        .as_array_mut()
        .expect("OpenAPI query parameter array")
        .retain(|parameter| parameter["name"] != parameter_name);
}

#[tokio::test]
async fn operational_reads_require_routes_and_every_relied_upon_openapi_query_input() {
    for path in [
        "/api/workflows/{id}/calendar",
        "/api/runs",
        SIGNAL_STATUS_ROUTE,
    ] {
        let mut document = compatible_openapi();
        document["paths"]
            .as_object_mut()
            .expect("OpenAPI paths")
            .remove(path);
        assert_incompatible_document_is_cached(document).await;
    }
    for (path, parameter) in [
        ("/api/workflows/{id}/calendar", "year"),
        ("/api/workflows/{id}/calendar", "tz"),
        ("/api/runs", "workflow_id"),
        ("/api/runs", "state"),
        ("/api/runs", "scheduled_from"),
        ("/api/runs", "scheduled_to"),
        ("/api/runs", "cursor"),
        ("/api/runs", "limit"),
    ] {
        let mut document = compatible_openapi();
        remove_openapi_query_parameter(&mut document, path, parameter);
        assert_incompatible_document_is_cached(document).await;
    }
    for (path, parameter) in [
        ("/api/workflows/{id}/calendar", "year"),
        ("/api/runs", "cursor"),
    ] {
        let mut document = compatible_openapi();
        let declaration = document["paths"][path]["get"]["parameters"]
            .as_array_mut()
            .expect("OpenAPI query parameter array")
            .iter_mut()
            .find(|candidate| candidate["name"] == parameter)
            .expect("relied-upon query parameter");
        declaration["in"] = json!("header");
        assert_incompatible_document_is_cached(document).await;
    }
}

fn workflow_detail_fixture(workflow_id: &str, version: i64, nickel_source: &str) -> Value {
    json!({
        "workflow_id": workflow_id,
        "namespace": "default",
        "slug": "fixture-workflow",
        "version": version,
        "nickel_source": nickel_source,
        "workflow_definition": {
            "name": "fixture-workflow",
            "tasks": [{"name": "fixture-task", "command": ["echo", "preserved"]}],
            "extension": {"preserved": true}
        },
        "available_versions": [
            {
                "version": 2,
                "status": "Ready",
                "inserted_at": "2026-08-25T10:00:00Z"
            },
            {
                "version": 1,
                "status": "Ready",
                "inserted_at": "2026-08-24T10:00:00Z"
            }
        ],
        "latest_run_state": "Completed",
        "latest_run_at": "2026-08-25T11:00:00Z",
        "completed_runs": 3,
        "future_public_field": {"preserved": true}
    })
}

fn workflow_detail_for_encoded_observation_size(target_bytes: usize, workflow_id: &str) -> Value {
    let mut data = workflow_detail_fixture(workflow_id, 2, "");
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline Workflow detail envelope")
        .len();
    let filler_bytes = target_bytes
        .checked_sub(base_bytes)
        .expect("target accommodates Workflow detail envelope");
    data["nickel_source"] = json!("n".repeat(filler_bytes));

    let sized_observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    assert_eq!(
        serde_json::to_vec(&sized_observation)
            .expect("encode sized Workflow detail envelope")
            .len(),
        target_bytes
    );
    data
}

#[tokio::test]
async fn get_workflow_preserves_default_and_explicit_versions_with_fresh_detail_gets() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let default_source = "let café = \"λ\" in café";
    let default_detail = workflow_detail_fixture(workflow_id, 2, default_source);
    let explicit_detail = workflow_detail_fixture(workflow_id, 1, "version-one-source");
    let fake_api = FakeApi::spawn_with_workflow_details(vec![
        FakeResponse::json(StatusCode::OK, default_detail.clone()),
        FakeResponse::json(StatusCode::OK, explicit_detail.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let default = process
        .get_workflow(420, json!({"workflow_id": workflow_id}))
        .await;
    assert_observation(&default, StatusCode::OK, &default_detail);
    assert_eq!(
        default["result"]["structuredContent"]["data"]["nickel_source"],
        default_source
    );
    assert_eq!(
        default["result"]["structuredContent"]["data"]["future_public_field"],
        json!({"preserved": true})
    );

    let explicit = process
        .get_workflow(421, json!({"workflow_id": workflow_id, "version": 1}))
        .await;
    assert_observation(&explicit, StatusCode::OK, &explicit_detail);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(
        requests[1].uri.path(),
        format!("/api/workflows/{workflow_id}")
    );
    assert!(requests[1].uri.query().is_none());
    assert_eq!(
        requests[2].uri.path(),
        format!("/api/workflows/{workflow_id}")
    );
    assert_eq!(requests[2].uri.query(), Some("version=1"));
    assert!(requests[1..]
        .iter()
        .all(|request| request.method == Method::GET && request.body.is_null()));
}

#[tokio::test]
async fn get_workflow_distinguishes_pre_http_validation_and_read_failures() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let fake_api = FakeApi::spawn_with_workflow_details(vec![
        FakeResponse::json(StatusCode::NOT_FOUND, json!({})),
        FakeResponse::json(StatusCode::OK, json!({"workflow_id": workflow_id})),
        FakeResponse::json(StatusCode::SERVICE_UNAVAILABLE, json!({})),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_identity = process
        .get_workflow(430, json!({"workflow_id": "not-a-uuid"}))
        .await;
    assert_failure(
        &invalid_identity,
        "invalid_input",
        None,
        "workflow_id must be a UUID",
    );
    let invalid_version = process
        .get_workflow(431, json!({"workflow_id": workflow_id, "version": 0}))
        .await;
    assert_failure(
        &invalid_version,
        "invalid_input",
        None,
        "version must be a positive integer",
    );
    let wrong_version_type = process
        .get_workflow(432, json!({"workflow_id": workflow_id, "version": "1"}))
        .await;
    assert_failure(
        &wrong_version_type,
        "invalid_input",
        None,
        "get_workflow arguments do not match declared schema",
    );
    assert!(fake_api.requests().is_empty());

    let missing = process
        .get_workflow(433, json!({"workflow_id": workflow_id}))
        .await;
    assert_failure(
        &missing,
        "not_found",
        Some(StatusCode::NOT_FOUND),
        "Workflow was not found",
    );
    let malformed = process
        .get_workflow(434, json!({"workflow_id": workflow_id}))
        .await;
    assert_failure(
        &malformed,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Workflow detail",
    );
    let unavailable = process
        .get_workflow(435, json!({"workflow_id": workflow_id}))
        .await;
    assert_failure(
        &unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "API component unavailable for Workflow detail",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/{workflow_id}")
            && request.uri.query().is_none()
    }));
}

#[tokio::test]
async fn get_workflow_result_bound_is_exact_and_atomic() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let exact = workflow_detail_for_encoded_observation_size(PAYLOAD_LIMIT, workflow_id);
    let oversized = workflow_detail_for_encoded_observation_size(PAYLOAD_LIMIT + 1, workflow_id);
    let fake_api = FakeApi::spawn_with_workflow_details(vec![
        FakeResponse::json(StatusCode::OK, exact.clone()),
        FakeResponse::json(StatusCode::OK, oversized),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let accepted = process
        .get_workflow(440, json!({"workflow_id": workflow_id}))
        .await;
    assert_observation(&accepted, StatusCode::OK, &exact);
    assert_eq!(
        serde_json::to_vec(&accepted["result"]["structuredContent"])
            .expect("encode returned Workflow detail envelope")
            .len(),
        PAYLOAD_LIMIT
    );

    let rejected = process
        .get_workflow(441, json!({"workflow_id": workflow_id}))
        .await;
    assert_error_code(&rejected, "response_too_large");
    let observation = &rejected["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert_eq!(observation["error"]["observed_bytes"], PAYLOAD_LIMIT + 1);
    assert_eq!(observation["error"]["limit_bytes"], PAYLOAD_LIMIT);
    assert!(observation.get("data").is_none());

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/{workflow_id}")
            && request.uri.query().is_none()
    }));
}

#[tokio::test]
async fn get_workflow_requires_canonical_route_and_version_query_contract() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";

    let mut missing_route = compatible_openapi();
    missing_route["paths"]
        .as_object_mut()
        .expect("OpenAPI paths")
        .remove("/api/workflows/{workflow_id}");

    let mut missing_selector = compatible_openapi();
    missing_selector["paths"]["/api/workflows/{workflow_id}"]["get"]["parameters"] = json!([]);

    let mut misdeclared_selector = compatible_openapi();
    misdeclared_selector["paths"]["/api/workflows/{workflow_id}"]["get"]["parameters"] =
        json!([{"in": "header", "name": "version"}]);

    for document in [missing_route, missing_selector, misdeclared_selector] {
        let fake_api = FakeApi::spawn_with_openapi(
            vec![FakeResponse::json(StatusCode::OK, document)],
            Vec::new(),
        )
        .await;
        fake_api
            .state
            .lock()
            .expect("fake API state lock")
            .workflow_detail_responses = vec![FakeResponse::json(
            StatusCode::OK,
            workflow_detail_fixture(workflow_id, 2, "must not be read"),
        )]
        .into();
        let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
        process.initialize().await;

        let incompatible = process
            .get_workflow(450, json!({"workflow_id": workflow_id}))
            .await;
        assert_error_code(&incompatible, "incompatible_api");

        process.finish().await;
        let requests = fake_api.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    }
}

fn signal_status_for_encoded_observation_size(target_bytes: usize, signal_id: &str) -> Value {
    let mut data = json!({
        "signal_id": signal_id,
        "signal_code": "SG-00000000000000000000000000000101",
        "status": "pending",
        "workflow_id": "00000000-0000-4000-8000-000000000010",
        "captures_summary": ["capture-a"],
        "future_public_field": ""
    });
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline Signal status envelope")
        .len();
    let filler_bytes = target_bytes
        .checked_sub(base_bytes)
        .expect("target accommodates Signal status envelope");
    data["future_public_field"] = json!("s".repeat(filler_bytes));

    let sized_observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    assert_eq!(
        serde_json::to_vec(&sized_observation)
            .expect("encode sized Signal status envelope")
            .len(),
        target_bytes
    );
    data
}

#[tokio::test]
async fn get_signal_preserves_trigger_wakeup_and_cancel_statuses_with_fresh_reads() {
    let workflow_id = "00000000-0000-4000-8000-000000000010";
    let workflow_instance_id = "00000000-0000-4000-8000-000000001001";
    let fixtures = vec![
        json!({
            "signal_id": "00000000-0000-4000-8000-000000000101",
            "signal_code": "SG-00000000000000000000000000000101",
            "status": "pending",
            "workflow_id": workflow_id,
            "captures_summary": ["capture-a", "capture-b"],
            "future_public_field": {"preserved": "trigger-pending"}
        }),
        json!({
            "signal_id": "00000000-0000-4000-8000-000000000102",
            "signal_code": "SG-00000000000000000000000000000102",
            "status": "materialized",
            "workflow_id": workflow_id,
            "workflow_instance_id": workflow_instance_id,
            "workflow_instance_code": "WI-00000000000000000000000000001001",
            "captures_summary": ["capture-a"],
            "future_public_field": {"preserved": "trigger-materialized"}
        }),
        json!({
            "signal_id": "00000000-0000-4000-8000-000000000103",
            "signal_code": "SG-00000000000000000000000000000103",
            "status": "terminal",
            "workflow_id": workflow_id,
            "workflow_instance_id": workflow_instance_id,
            "workflow_instance_code": "WI-00000000000000000000000000001001",
            "captures_summary": ["capture-a"],
            "future_public_field": {"preserved": "trigger-terminal"}
        }),
        json!({
            "signal_id": "00000000-0000-4000-8000-000000000104",
            "signal_code": "SG-00000000000000000000000000000104",
            "status": "materialized",
            "name": "inventory-arrived",
            "matched_workflows": 3,
            "future_public_field": {"preserved": "wakeup"}
        }),
        json!({
            "signal_id": "00000000-0000-4000-8000-000000000105",
            "signal_code": "SG-00000000000000000000000000000105",
            "status": "materialized",
            "applied_count": 2,
            "future_public_field": {"preserved": "cancel"}
        }),
    ];
    let fake_api = FakeApi::spawn_with_signal_statuses(
        fixtures
            .iter()
            .cloned()
            .map(|fixture| FakeResponse::json(StatusCode::OK, fixture))
            .collect(),
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for (offset, fixture) in fixtures.iter().enumerate() {
        let signal_id = fixture["signal_id"].as_str().expect("Signal identity");
        let response = process
            .get_signal(460 + offset as u64, json!({"signal_id": signal_id}))
            .await;
        assert_observation(&response, StatusCode::OK, fixture);
    }

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), fixtures.len() + 1);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (request, fixture) in requests[1..].iter().zip(&fixtures) {
        assert_eq!(
            request.uri.path(),
            format!(
                "/api/signals/{}",
                fixture["signal_id"].as_str().expect("Signal identity")
            )
        );
        assert_eq!(request.method, Method::GET);
        assert!(request.uri.query().is_none());
        assert!(request.body.is_null());
    }
}

#[tokio::test]
async fn get_signal_distinguishes_pre_http_validation_and_read_failures() {
    let signal_id = "00000000-0000-4000-8000-000000000101";
    let fake_api = FakeApi::spawn_with_signal_statuses(vec![
        FakeResponse::json(StatusCode::NOT_FOUND, json!({})),
        FakeResponse::json(StatusCode::OK, json!({"signal_id": signal_id})),
        FakeResponse::json(StatusCode::SERVICE_UNAVAILABLE, json!({})),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_identity = process
        .get_signal(470, json!({"signal_id": "not-a-uuid"}))
        .await;
    assert_failure(
        &invalid_identity,
        "invalid_input",
        None,
        "signal_id must be a valid Signal identity",
    );
    let additional_argument = process
        .get_signal(
            471,
            json!({"signal_id": signal_id, "workflow_instance_id": "hidden-follow-up"}),
        )
        .await;
    assert_failure(
        &additional_argument,
        "invalid_input",
        None,
        "get_signal arguments do not match declared schema",
    );
    let null_identity = process.get_signal(472, json!({"signal_id": null})).await;
    assert_failure(
        &null_identity,
        "invalid_input",
        None,
        "get_signal arguments do not match declared schema",
    );
    assert!(fake_api.requests().is_empty());

    let not_found = process
        .get_signal(473, json!({"signal_id": signal_id}))
        .await;
    assert_failure(
        &not_found,
        "not_found",
        Some(StatusCode::NOT_FOUND),
        "Signal was not found",
    );
    let malformed = process
        .get_signal(474, json!({"signal_id": signal_id}))
        .await;
    assert_failure(
        &malformed,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned invalid Signal status",
    );
    let unavailable = process
        .get_signal(475, json!({"signal_id": signal_id}))
        .await;
    assert_failure(
        &unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "API component unavailable for Signal status",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/signals/{signal_id}")
            && request.uri.query().is_none()
            && request.method == Method::GET
            && request.body.is_null()
    }));
}

#[tokio::test]
async fn get_signal_result_bound_is_exact_and_atomic() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    let signal_id = "00000000-0000-4000-8000-000000000101";
    let exact = signal_status_for_encoded_observation_size(PAYLOAD_LIMIT, signal_id);
    let oversized = signal_status_for_encoded_observation_size(PAYLOAD_LIMIT + 1, signal_id);
    let fake_api = FakeApi::spawn_with_signal_statuses(vec![
        FakeResponse::json(StatusCode::OK, exact.clone()),
        FakeResponse::json(StatusCode::OK, oversized),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let accepted = process
        .get_signal(480, json!({"signal_id": signal_id}))
        .await;
    assert_observation(&accepted, StatusCode::OK, &exact);
    assert_eq!(
        serde_json::to_vec(&accepted["result"]["structuredContent"])
            .expect("encode returned Signal status envelope")
            .len(),
        PAYLOAD_LIMIT
    );

    let rejected = process
        .get_signal(481, json!({"signal_id": signal_id}))
        .await;
    assert_error_code(&rejected, "response_too_large");
    let observation = &rejected["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert_eq!(observation["error"]["observed_bytes"], PAYLOAD_LIMIT + 1);
    assert_eq!(observation["error"]["limit_bytes"], PAYLOAD_LIMIT);
    assert!(observation.get("data").is_none());

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/signals/{signal_id}")
            && request.uri.query().is_none()
            && request.method == Method::GET
            && request.body.is_null()
    }));
}

fn scoped_server_event_fixture(seq: i64, event_id: &str, event_type: &str, marker: &str) -> Value {
    json!({
        "seq": seq,
        "id": event_id,
        "server_event_code": format!("SE-{seq}"),
        "ts": "2026-08-26T12:00:00Z",
        "event_type": event_type,
        "payload": {
            "marker": marker,
            "future_payload_field": {"retained": true}
        },
        "normalized": {
            "category": "Task",
            "attention": "Waiting",
            "summary": marker,
            "references": [],
            "future_normalized_field": ["retained"]
        },
        "future_event_field": {"marker": marker}
    })
}

fn scoped_event_page(
    items: Vec<Value>,
    matching_count: i64,
    snapshot_high_water: i64,
    older_cursor: Option<&str>,
    newer_cursor: Option<&str>,
    at_live_head: bool,
) -> Value {
    json!({
        "items": items,
        "matching_count": matching_count,
        "snapshot_high_water": snapshot_high_water,
        "older_cursor": older_cursor,
        "newer_cursor": newer_cursor,
        "at_live_head": at_live_head,
        "future_page_field": {"retained": true}
    })
}

fn decoded_request_query(request: &CapturedRequest) -> Vec<(String, String)> {
    reqwest::Url::parse(&format!("http://localhost{}", request.uri))
        .expect("captured request URL")
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect()
}

#[tokio::test]
async fn scoped_event_reads_forward_filters_and_preserve_parent_scoped_pages() {
    let workflow_instance_id = "00000000-0000-4000-8000-000000007101";
    let task_instance_id = "00000000-0000-4000-8000-000000007102";
    let workflow_id = "00000000-0000-4000-8000-000000007103";
    let edge_id = "00000000-0000-4000-8000-000000007104";
    let signal_id = "00000000-0000-4000-8000-000000007105";
    let patch_id = "00000000-0000-4000-8000-000000007106";
    let older_cursor = "opaque+/older==";
    let newer_cursor = "opaque+/newer==";
    let first_page = scoped_event_page(
        vec![
            scoped_server_event_fixture(
                22,
                "00000000-0000-4000-8000-000000007202",
                "TaskStarted",
                "newest",
            ),
            scoped_server_event_fixture(
                21,
                "00000000-0000-4000-8000-000000007201",
                "TaskAssigned",
                "older",
            ),
        ],
        2,
        22,
        Some(older_cursor),
        Some(newer_cursor),
        false,
    );
    let newer_page = scoped_event_page(Vec::new(), 2, 22, None, None, true);
    let task_page = scoped_event_page(
        vec![
            scoped_server_event_fixture(
                20,
                "00000000-0000-4000-8000-000000007204",
                "TaskCompleted",
                "task-newest",
            ),
            scoped_server_event_fixture(
                19,
                "00000000-0000-4000-8000-000000007203",
                "TaskStarted",
                "task-older",
            ),
        ],
        2,
        22,
        None,
        Some(newer_cursor),
        false,
    );
    let fake_api = FakeApi::spawn_with_event_history(vec![
        FakeResponse::json(StatusCode::OK, first_page.clone()),
        FakeResponse::json(StatusCode::OK, newer_page.clone()),
        FakeResponse::json(StatusCode::OK, task_page.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let workflow_response = process
        .call_tool(
            600,
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "occurred_after": "2026-08-01T00:00:00Z",
                "occurred_before": "2026-09-01T00:00:00Z",
                "category": ["Workflow", "Task"],
                "event_type": ["TaskStarted", "WorkflowCompleted"],
                "attention": ["Waiting", "Success"],
                "workflow_id": workflow_id,
                "edge_id": edge_id,
                "signal_id": signal_id,
                "patch_id": patch_id,
                "cursor": older_cursor
            }),
        )
        .await;
    assert_observation(&workflow_response, StatusCode::OK, &first_page);

    let newer_response = process
        .call_tool(
            601,
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "cursor": newer_cursor
            }),
        )
        .await;
    assert_observation(&newer_response, StatusCode::OK, &newer_page);

    let task_response = process
        .call_tool(
            602,
            "list_task_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "occurred_after": "2026-08-01T00:00:00Z",
                "occurred_before": "2026-09-01T00:00:00Z",
                "category": ["Workflow", "Task"],
                "event_type": ["TaskStarted", "WorkflowCompleted"],
                "attention": ["Waiting", "Success"],
                "workflow_id": workflow_id,
                "edge_id": edge_id,
                "signal_id": signal_id,
                "patch_id": patch_id,
                "cursor": newer_cursor
            }),
        )
        .await;
    assert_observation(&task_response, StatusCode::OK, &task_page);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..]
        .iter()
        .all(|request| request.method == Method::GET && request.body.is_null()));
    assert_eq!(
        requests[1].uri.path(),
        format!("/api/workflows/instances/{workflow_instance_id}/events")
    );
    assert_eq!(
        decoded_request_query(&requests[1]),
        vec![
            (
                "occurred_after".to_owned(),
                "2026-08-01T00:00:00Z".to_owned()
            ),
            (
                "occurred_before".to_owned(),
                "2026-09-01T00:00:00Z".to_owned()
            ),
            ("category".to_owned(), "Workflow".to_owned()),
            ("category".to_owned(), "Task".to_owned()),
            ("event_type".to_owned(), "TaskStarted".to_owned()),
            ("event_type".to_owned(), "WorkflowCompleted".to_owned()),
            ("attention".to_owned(), "Waiting".to_owned()),
            ("attention".to_owned(), "Success".to_owned()),
            ("workflow_id".to_owned(), workflow_id.to_owned()),
            ("task_instance_id".to_owned(), task_instance_id.to_owned()),
            ("edge_id".to_owned(), edge_id.to_owned()),
            ("signal_id".to_owned(), signal_id.to_owned()),
            ("patch_id".to_owned(), patch_id.to_owned()),
            ("cursor".to_owned(), older_cursor.to_owned()),
        ]
    );
    assert_eq!(
        decoded_request_query(&requests[2]),
        vec![("cursor".to_owned(), newer_cursor.to_owned())]
    );
    assert_eq!(
        requests[3].uri.path(),
        format!("/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events")
    );
    assert_eq!(
        decoded_request_query(&requests[3]),
        vec![
            (
                "occurred_after".to_owned(),
                "2026-08-01T00:00:00Z".to_owned()
            ),
            (
                "occurred_before".to_owned(),
                "2026-09-01T00:00:00Z".to_owned()
            ),
            ("category".to_owned(), "Workflow".to_owned()),
            ("category".to_owned(), "Task".to_owned()),
            ("event_type".to_owned(), "TaskStarted".to_owned()),
            ("event_type".to_owned(), "WorkflowCompleted".to_owned()),
            ("attention".to_owned(), "Waiting".to_owned()),
            ("attention".to_owned(), "Success".to_owned()),
            ("workflow_id".to_owned(), workflow_id.to_owned()),
            ("edge_id".to_owned(), edge_id.to_owned()),
            ("signal_id".to_owned(), signal_id.to_owned()),
            ("patch_id".to_owned(), patch_id.to_owned()),
            ("cursor".to_owned(), newer_cursor.to_owned()),
        ]
    );
}

#[tokio::test]
async fn scoped_event_reads_reject_invalid_filters_before_http() {
    let workflow_instance_id = "00000000-0000-4000-8000-000000007101";
    let task_instance_id = "00000000-0000-4000-8000-000000007102";
    let fake_api = FakeApi::spawn_with_event_history(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let cases = [
        (
            "list_workflow_instance_events",
            json!({"workflow_instance_id": "not-a-uuid"}),
        ),
        (
            "list_task_instance_events",
            json!({"workflow_instance_id": workflow_instance_id}),
        ),
        (
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "occurred_after": "not-rfc3339"
            }),
        ),
        (
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "category": ["Unknown"]
            }),
        ),
        (
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "event_type": ["TaskStarted", "TaskStarted"]
            }),
        ),
        (
            "list_workflow_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "cursor": ""
            }),
        ),
        (
            "list_task_instance_events",
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "signal_id": null
            }),
        ),
    ];
    for (index, (tool, arguments)) in cases.into_iter().enumerate() {
        let response = process
            .call_tool(
                610 + u64::try_from(index).expect("small case index"),
                tool,
                arguments,
            )
            .await;
        assert_error_code(&response, "invalid_input");
    }

    process.finish().await;
    assert!(fake_api.requests().is_empty());
}

#[tokio::test]
async fn scoped_event_reads_distinguish_empty_unavailable_and_malformed_pages() {
    let workflow_instance_id = "00000000-0000-4000-8000-000000007101";
    let empty_page = scoped_event_page(Vec::new(), 0, 0, None, None, true);
    let malformed_page = json!({
        "items": [],
        "matching_count": 0,
        "snapshot_high_water": 0,
        "older_cursor": null,
        "newer_cursor": null
    });
    let fake_api = FakeApi::spawn_with_event_history(vec![
        FakeResponse::json(StatusCode::OK, empty_page.clone()),
        FakeResponse::json(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "Server event projection backfill is incomplete"}),
        ),
        FakeResponse::json(StatusCode::OK, malformed_page),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let empty = process
        .call_tool(
            620,
            "list_workflow_instance_events",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_observation(&empty, StatusCode::OK, &empty_page);

    let unavailable = process
        .call_tool(
            621,
            "list_workflow_instance_events",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_failure(
        &unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "Server event projection backfill is incomplete",
    );
    assert!(unavailable["result"]["structuredContent"]
        .get("data")
        .is_none());

    let malformed = process
        .call_tool(
            622,
            "list_workflow_instance_events",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_error_code(&malformed, "invalid_api_response");
    assert!(malformed["result"]["structuredContent"]
        .get("data")
        .is_none());

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/instances/{workflow_instance_id}/events")
            && request.uri.query().is_none()
    }));
}

fn scoped_event_page_for_encoded_observation_size(target_bytes: usize) -> Value {
    let mut data = scoped_event_page(
        vec![scoped_server_event_fixture(
            1,
            "00000000-0000-4000-8000-000000007201",
            "TaskStarted",
            "sized",
        )],
        1,
        1,
        None,
        None,
        true,
    );
    data["result_ceiling_filler"] = json!("");
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline scoped Server event envelope")
        .len();
    let filler_bytes = target_bytes
        .checked_sub(base_bytes)
        .expect("target accommodates scoped Server event envelope");
    data["result_ceiling_filler"] = json!("e".repeat(filler_bytes));

    let sized_observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    assert_eq!(
        serde_json::to_vec(&sized_observation)
            .expect("encode sized scoped Server event envelope")
            .len(),
        target_bytes
    );
    data
}

#[tokio::test]
async fn scoped_event_result_bound_is_exact_and_atomic() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    let workflow_instance_id = "00000000-0000-4000-8000-000000007101";
    let exact = scoped_event_page_for_encoded_observation_size(PAYLOAD_LIMIT);
    let oversized = scoped_event_page_for_encoded_observation_size(PAYLOAD_LIMIT + 1);
    let fake_api = FakeApi::spawn_with_event_history(vec![
        FakeResponse::json(StatusCode::OK, exact.clone()),
        FakeResponse::json(StatusCode::OK, oversized),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let exact_response = process
        .call_tool(
            630,
            "list_workflow_instance_events",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_observation(&exact_response, StatusCode::OK, &exact);
    assert_eq!(
        serde_json::to_vec(&exact_response["result"]["structuredContent"])
            .expect("encode exact scoped Server event observation")
            .len(),
        PAYLOAD_LIMIT
    );

    let oversized_response = process
        .call_tool(
            631,
            "list_workflow_instance_events",
            json!({"workflow_instance_id": workflow_instance_id}),
        )
        .await;
    assert_error_code(&oversized_response, "response_too_large");
    let observation = &oversized_response["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert_eq!(observation["error"]["observed_bytes"], PAYLOAD_LIMIT + 1);
    assert_eq!(observation["error"]["limit_bytes"], PAYLOAD_LIMIT);
    assert!(observation.get("data").is_none());

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/instances/{workflow_instance_id}/events")
            && request.uri.query().is_none()
    }));
}

fn context_entry(name: &str, value: Value, producer: &str) -> Value {
    json!({
        "name": name,
        "kind": "json",
        "value": value,
        "secret": false,
        "present": true,
        "producer": producer,
        "created_at": "2026-08-26T12:00:00Z",
        "future_entry_field": {"preserved": true}
    })
}

fn archived_workflow_instance_context_fixture() -> Value {
    json!({
        "storage": "archived",
        "run": {
            "availability": "available",
            "complete": true,
            "entries": [
                context_entry("run.output", json!({"answer": 42}), "task:compile")
            ]
        },
        "trigger": {
            "availability": "available",
            "complete": true,
            "entries": []
        },
        "gates": [{
            "signal_id": "00000000-0000-4000-8000-000000000901",
            "signal_code": "SG-00000000000000000000000000000901",
            "availability": "not_retained",
            "complete": false,
            "entries": []
        }],
        "future_public_field": {"archive_generation": 7}
    })
}

fn live_workflow_instance_context_fixture() -> Value {
    json!({
        "storage": "live",
        "run": {
            "availability": "available",
            "complete": true,
            "entries": []
        },
        "trigger": {
            "availability": "not_retained",
            "complete": false,
            "entries": []
        },
        "gates": [{
            "signal_id": "00000000-0000-4000-8000-000000000902",
            "signal_code": "SG-00000000000000000000000000000902",
            "availability": "available",
            "complete": true,
            "entries": [
                context_entry("gate.capture", json!("ready"), "signal:materializer")
            ]
        }],
        "future_public_field": {"live_epoch": 11}
    })
}

fn workflow_instance_context_for_encoded_observation_size(target_bytes: usize) -> Value {
    let mut data = live_workflow_instance_context_fixture();
    data["result_ceiling_filler"] = json!("");
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline Workflow-instance context envelope")
        .len();
    let filler_bytes = target_bytes
        .checked_sub(base_bytes)
        .expect("target accommodates Workflow-instance context envelope");
    data["result_ceiling_filler"] = json!("c".repeat(filler_bytes));

    let sized_observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    assert_eq!(
        serde_json::to_vec(&sized_observation)
            .expect("encode sized Workflow-instance context envelope")
            .len(),
        target_bytes
    );
    data
}

#[tokio::test]
async fn get_workflow_instance_context_preserves_archived_and_live_scopes_with_fresh_reads() {
    let workflow_instance_id = "00000000-0000-4000-8000-000000001101";
    let archived = archived_workflow_instance_context_fixture();
    let live = live_workflow_instance_context_fixture();
    let fake_api = FakeApi::spawn_with_workflow_instance_contexts(vec![
        FakeResponse::json(StatusCode::OK, archived.clone()),
        FakeResponse::json(StatusCode::OK, live.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let archived_result = process
        .get_workflow_instance_context(490, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&archived_result, StatusCode::OK, &archived);
    let live_result = process
        .get_workflow_instance_context(491, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&live_result, StatusCode::OK, &live);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/instances/{workflow_instance_id}/context")
            && request.uri.query().is_none()
            && request.method == Method::GET
            && request.body.is_null()
    }));
}

#[tokio::test]
async fn get_workflow_instance_context_distinguishes_validation_and_read_failures() {
    let workflow_instance_id = "00000000-0000-4000-8000-000000001102";
    let malformed = json!({
        "storage": "live",
        "run": {"availability": "available", "complete": false, "entries": []}
    });
    let fake_api = FakeApi::spawn_with_workflow_instance_contexts(vec![
        FakeResponse::json(StatusCode::NOT_FOUND, json!({})),
        FakeResponse::json(StatusCode::SERVICE_UNAVAILABLE, json!({})),
        FakeResponse::json(StatusCode::OK, malformed),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_identity = process
        .get_workflow_instance_context(
            492,
            json!({"workflow_instance_id": "not-a-workflow-instance"}),
        )
        .await;
    assert_failure(
        &invalid_identity,
        "invalid_input",
        None,
        "workflow_instance_id must be a valid Workflow-instance identity",
    );
    let additional_argument = process
        .get_workflow_instance_context(
            493,
            json!({
                "workflow_instance_id": workflow_instance_id,
                "cached": true
            }),
        )
        .await;
    assert_failure(
        &additional_argument,
        "invalid_input",
        None,
        "get_workflow_instance_context arguments do not match declared schema",
    );
    assert!(
        fake_api.requests().is_empty(),
        "invalid context arguments must fail before compatibility and operation HTTP"
    );

    let not_found = process
        .get_workflow_instance_context(494, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &not_found,
        "not_found",
        Some(StatusCode::NOT_FOUND),
        "Workflow instance was not found",
    );
    let live_unavailable = process
        .get_workflow_instance_context(495, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &live_unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "API component required live scope unavailable for Workflow-instance context",
    );
    let malformed_result = process
        .get_workflow_instance_context(496, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &malformed_result,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned invalid Workflow-instance context",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/instances/{workflow_instance_id}/context")
            && request.uri.query().is_none()
            && request.method == Method::GET
            && request.body.is_null()
    }));
}

#[tokio::test]
async fn get_workflow_instance_context_result_bound_is_exact_and_atomic() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    let workflow_instance_id = "00000000-0000-4000-8000-000000001103";
    let exact = workflow_instance_context_for_encoded_observation_size(PAYLOAD_LIMIT);
    let oversized = workflow_instance_context_for_encoded_observation_size(PAYLOAD_LIMIT + 1);
    let fake_api = FakeApi::spawn_with_workflow_instance_contexts(vec![
        FakeResponse::json(StatusCode::OK, exact.clone()),
        FakeResponse::json(StatusCode::OK, oversized),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let accepted = process
        .get_workflow_instance_context(497, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&accepted, StatusCode::OK, &exact);
    assert_eq!(
        serde_json::to_vec(&accepted["result"]["structuredContent"])
            .expect("encode returned Workflow-instance context envelope")
            .len(),
        PAYLOAD_LIMIT
    );

    let rejected = process
        .get_workflow_instance_context(498, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_error_code(&rejected, "response_too_large");
    let observation = &rejected["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert_eq!(observation["error"]["observed_bytes"], PAYLOAD_LIMIT + 1);
    assert_eq!(observation["error"]["limit_bytes"], PAYLOAD_LIMIT);
    assert!(observation.get("data").is_none());

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..].iter().all(|request| {
        request.uri.path() == format!("/api/workflows/instances/{workflow_instance_id}/context")
            && request.uri.query().is_none()
            && request.method == Method::GET
            && request.body.is_null()
    }));
}

fn instance_snapshot_fixture(
    workflow_instance_id: &str,
    storage: &str,
    state: &str,
    name: &str,
) -> Value {
    let graph = json!({
        "start": "00000000-0000-0000-0000-000000000201",
        "end": "00000000-0000-0000-0000-000000000202",
        "nodes": [{
            "code": "START",
            "id": "00000000-0000-0000-0000-000000000201",
            "kind": "start",
            "ground": "success",
            "grounded_at": "2026-08-23T10:00:00Z",
            "ghost": false,
            "pre_grounded": false
        }],
        "edges": []
    });
    json!({
        "id": workflow_instance_id,
        "workflow_id": "00000000-0000-0000-0000-000000000010",
        "name": name,
        "workflow_name": "fixture-workflow",
        "workflow_version": 7,
        "state": state,
        "scheduled_at": "2026-08-23T09:59:00Z",
        "triggered_at": "2026-08-23T10:00:00Z",
        "started_at": "2026-08-23T10:00:01Z",
        "completed_at": if state == "Completed" {
            Value::String("2026-08-23T10:01:00Z".to_owned())
        } else {
            Value::Null
        },
        "transitions": [{
            "from": "Triggered",
            "to": state,
            "at": "2026-08-23T10:00:01Z"
        }],
        "triggered_by": {
            "kind": "Manual",
            "signal_id": "00000000-0000-0000-0000-000000000203",
            "name": null,
            "source_instance": null,
            "resume_from": []
        },
        "tags": {"fixture": storage},
        "storage": storage,
        "task_count": 0,
        "completed_tasks": 0,
        "tasks": [],
        "task_instances": [],
        "graph": graph.clone(),
        "routing_variables": {},
        "version": 1,
        "applied_patches": [{
            "patch_key": "patch-fixture",
            "prior_version": 0,
            "version": 1,
            "reason": "fixture provenance",
            "provenance": "external",
            "applied_at": "2026-08-23T10:00:30Z",
            "ops": [],
            "minted_map": {}
        }],
        "version_snapshots": {"0": graph}
    })
}

fn instance_snapshot_for_encoded_observation_size(
    target_bytes: usize,
    workflow_instance_id: &str,
) -> Value {
    let mut data = instance_snapshot_fixture(workflow_instance_id, "archived", "Completed", "");
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline Instance snapshot envelope")
        .len();
    let filler_bytes = target_bytes
        .checked_sub(base_bytes)
        .expect("target accommodates Instance snapshot envelope");
    assert!(filler_bytes >= 2, "target accommodates UTF-8 fixture");
    data["name"] = json!(format!("é{}", "a".repeat(filler_bytes - 2)));

    let sized_observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    assert_eq!(
        serde_json::to_vec(&sized_observation)
            .expect("encode sized Instance snapshot envelope")
            .len(),
        target_bytes
    );
    data
}

#[tokio::test]
async fn get_workflow_instance_preserves_fresh_archive_and_live_snapshots() {
    let workflow_instance_id = "00000000-0000-0000-0000-000000000101";
    let archived =
        instance_snapshot_fixture(workflow_instance_id, "archived", "Completed", "archived");
    let live =
        instance_snapshot_fixture(workflow_instance_id, "live", "InProgress", "live-refreshed");
    let fake_api = FakeApi::spawn_with_workflow_instances(vec![
        FakeResponse::json(StatusCode::OK, archived.clone()),
        FakeResponse::json(StatusCode::OK, live.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let first = process
        .get_workflow_instance(430, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&first, StatusCode::OK, &archived);
    let second = process
        .get_workflow_instance(431, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&second, StatusCode::OK, &live);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for request in &requests[1..] {
        assert_eq!(request.method, Method::GET);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/instances/{workflow_instance_id}")
        );
        assert!(request.uri.query().is_none());
    }
}

#[tokio::test]
async fn get_workflow_instance_distinguishes_missing_unavailable_and_malformed_data() {
    let workflow_instance_id = "00000000-0000-0000-0000-000000000101";
    let fake_api = FakeApi::spawn_with_workflow_instances(vec![
        FakeResponse::json(StatusCode::NOT_FOUND, json!({})),
        FakeResponse::json(StatusCode::SERVICE_UNAVAILABLE, json!({})),
        FakeResponse::json(StatusCode::OK, json!({"storage": "live"})),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid = process
        .get_workflow_instance(440, json!({"workflow_instance_id": "not-a-uuid"}))
        .await;
    assert_failure(
        &invalid,
        "invalid_input",
        None,
        "workflow_instance_id must be a UUID",
    );
    assert!(fake_api.requests().is_empty());

    let missing = process
        .get_workflow_instance(441, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &missing,
        "not_found",
        Some(StatusCode::NOT_FOUND),
        "Workflow instance was not found",
    );
    let unavailable = process
        .get_workflow_instance(442, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "API component live store unavailable for Workflow-instance detail",
    );
    let malformed = process
        .get_workflow_instance(443, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &malformed,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Instance snapshot",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..]
        .iter()
        .all(|request| request.uri.path()
            == format!("/api/workflows/instances/{workflow_instance_id}")));
}

#[tokio::test]
async fn get_workflow_instance_result_bound_is_exact_and_atomic() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    let workflow_instance_id = "00000000-0000-0000-0000-000000000101";
    let exact = instance_snapshot_for_encoded_observation_size(PAYLOAD_LIMIT, workflow_instance_id);
    let oversized =
        instance_snapshot_for_encoded_observation_size(PAYLOAD_LIMIT + 1, workflow_instance_id);
    let fake_api = FakeApi::spawn_with_workflow_instances(vec![
        FakeResponse::json(StatusCode::OK, exact.clone()),
        FakeResponse::json(StatusCode::OK, oversized),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let accepted = process
        .get_workflow_instance(450, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&accepted, StatusCode::OK, &exact);
    assert_eq!(
        serde_json::to_vec(&accepted["result"]["structuredContent"])
            .expect("encode returned Instance snapshot envelope")
            .len(),
        PAYLOAD_LIMIT
    );

    let rejected = process
        .get_workflow_instance(451, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_error_code(&rejected, "response_too_large");
    let observation = &rejected["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert_eq!(observation["error"]["observed_bytes"], PAYLOAD_LIMIT + 1);
    assert_eq!(observation["error"]["limit_bytes"], PAYLOAD_LIMIT);
    assert!(observation.get("data").is_none());
    assert!(!rejected.to_string().contains("fixture provenance"));

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert!(requests[1..]
        .iter()
        .all(|request| request.uri.path()
            == format!("/api/workflows/instances/{workflow_instance_id}")));
}

#[tokio::test]
async fn list_task_instances_preserves_fresh_canonical_rows_and_degraded_metadata() {
    let workflow_instance_id = "00000000-0000-0000-0000-000000000100";
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let first_rows = json!([
        {
            "id": "00000000-0000-0000-0000-000000001001",
            "task_id": "00000000-0000-0000-0000-000000000001",
            "workflow_instance_id": workflow_instance_id,
            "workflow_id": workflow_id,
            "name": "prepare",
            "task_type": "RegularTask",
            "state": "Completed",
            "executor_id": "executor-a",
            "attempt": 0,
            "operation_extension": {"preserved": true}
        },
        {
            "id": "00000000-0000-0000-0000-000000001002",
            "task_id": "00000000-0000-0000-0000-000000000001",
            "workflow_instance_id": workflow_instance_id,
            "workflow_id": workflow_id,
            "name": "prepare",
            "task_type": "RegularTask",
            "state": "Running",
            "executor_id": null,
            "attempt": 1
        },
        {
            "id": "00000000-0000-0000-0000-000000001003",
            "task_id": "00000000-0000-0000-0000-000000000002",
            "workflow_instance_id": workflow_instance_id,
            "workflow_id": workflow_id,
            "name": "publish",
            "task_type": "SensorTask",
            "state": "Pending",
            "executor_id": null,
            "attempt": 0
        }
    ]);
    let second_rows = json!([first_rows[1].clone()]);
    let fake_api = FakeApi::spawn_with_task_instance_lists(vec![
        FakeResponse::json(StatusCode::OK, first_rows.clone())
            .with_truncated_header("true")
            .with_live_data_available_header("false"),
        FakeResponse::json(StatusCode::OK, second_rows.clone())
            .with_truncated_header("false")
            .with_live_data_available_header("true"),
    ])
    .await;
    let mut process =
        McpChild::spawn(Some(&fake_api.endpoint), None, Some("task-list-token")).await;
    process.initialize().await;

    let archive_only = process
        .list_task_instances(500, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_observation(&archive_only, StatusCode::OK, &first_rows);
    assert_eq!(
        archive_only["result"]["structuredContent"]["meta"]["truncated"],
        true
    );
    assert_eq!(
        archive_only["result"]["structuredContent"]["meta"]["live_data_available"],
        false
    );

    let live = process
        .list_task_instances(
            501,
            json!({"workflow_instance_id": workflow_instance_id, "limit": 1}),
        )
        .await;
    assert_observation(&live, StatusCode::OK, &second_rows);
    assert_eq!(
        live["result"]["structuredContent"]["meta"]["truncated"],
        false
    );
    assert_eq!(
        live["result"]["structuredContent"]["meta"]["live_data_available"],
        true
    );

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (request, query) in requests[1..].iter().zip(["limit=50", "limit=1"]) {
        assert_eq!(request.method, Method::GET);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/instances/{workflow_instance_id}/tasks")
        );
        assert_eq!(request.uri.query(), Some(query));
        assert_eq!(request.body, Value::Null);
        assert_eq!(
            request.headers[AUTHORIZATION],
            HeaderValue::from_static("Bearer task-list-token")
        );
    }

    process.finish().await;
}

#[tokio::test]
async fn list_task_instances_rejects_identity_bounds_and_unknown_fields_before_http() {
    let workflow_instance_id = "00000000-0000-0000-0000-000000000100";
    let fake_api = FakeApi::spawn_with_task_instance_lists(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let cases = [
        (
            508,
            json!({}),
            "list_task_instances arguments do not match declared schema",
        ),
        (
            509,
            json!({"workflow_instance_id": 42}),
            "list_task_instances arguments do not match declared schema",
        ),
        (
            510,
            json!({"workflow_instance_id": "not-a-uuid"}),
            "workflow_instance_id must be a UUID",
        ),
        (
            511,
            json!({"workflow_instance_id": workflow_instance_id, "limit": 0}),
            "limit must be between 1 and 200",
        ),
        (
            512,
            json!({"workflow_instance_id": workflow_instance_id, "limit": 201}),
            "limit must be between 1 and 200",
        ),
        (
            513,
            json!({"workflow_instance_id": workflow_instance_id, "unexpected": true}),
            "list_task_instances arguments do not match declared schema",
        ),
    ];
    for (id, arguments, message) in cases {
        let response = process.list_task_instances(id, arguments).await;
        assert_failure(&response, "invalid_input", None, message);
    }

    assert!(
        fake_api.requests().is_empty(),
        "invalid Task-instance inputs must fail before compatibility or operation HTTP"
    );
    process.finish().await;
}

#[tokio::test]
async fn list_task_instances_rejects_invalid_metadata_and_oversized_rows_atomically() {
    let workflow_instance_id = "00000000-0000-0000-0000-000000000100";
    let oversized_rows = json!([{
        "id": "00000000-0000-0000-0000-000000001001",
        "task_id": "00000000-0000-0000-0000-000000000001",
        "workflow_instance_id": workflow_instance_id,
        "workflow_id": "00000000-0000-0000-0000-000000000010",
        "name": "oversized",
        "task_type": "RegularTask",
        "state": "Running",
        "executor_id": null,
        "attempt": 0,
        "payload": "x".repeat(512 * 1024)
    }]);
    let fake_api = FakeApi::spawn_with_task_instance_lists(vec![
        FakeResponse::json(StatusCode::OK, json!([])).with_live_data_available_header("false"),
        FakeResponse::json(StatusCode::OK, json!([]))
            .with_truncated_header("true")
            .with_live_data_available_header("unavailable"),
        FakeResponse::json(StatusCode::OK, oversized_rows)
            .with_truncated_header("true")
            .with_live_data_available_header("false"),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_truncation = process
        .list_task_instances(520, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &invalid_truncation,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Task-instance list truncation header",
    );

    let invalid_live_data = process
        .list_task_instances(521, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_failure(
        &invalid_live_data,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Task-instance live-data header",
    );

    let oversized = process
        .list_task_instances(522, json!({"workflow_instance_id": workflow_instance_id}))
        .await;
    assert_error_code(&oversized, "response_too_large");
    let observation = &oversized["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert!(observation.get("data").is_none());
    assert!(observation.get("meta").is_none());
    assert!(observation["error"]["observed_bytes"].as_u64().unwrap() > 512 * 1024);
    assert_eq!(observation["error"]["limit_bytes"], 512 * 1024);

    process.finish().await;
}

#[tokio::test]
async fn get_task_logs_uses_one_bounded_tail_get_and_preserves_canonical_pages() {
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let workflow_instance_id = "00000000-0000-0000-0000-000000000100";
    let task_instance_id = "00000000-0000-0000-0000-000000001001";
    let recent_page = json!({
        "batches": [
            {"seq": 42, "text": "preparing\n"},
            {"seq": 43, "text": "running\n"}
        ],
        "last_seq": 43,
        "has_earlier": true,
        "marker_present": false,
        "exit_status": null,
        "exit_reason": null
    });
    let earlier_page = json!({
        "batches": [{"seq": 40, "text": "starting\n"}],
        "last_seq": 40,
        "has_earlier": false,
        "marker_present": true,
        "exit_status": 0,
        "exit_reason": "completed"
    });
    let fake_api = FakeApi::spawn_with_task_logs(vec![
        FakeResponse::json(StatusCode::OK, recent_page.clone()),
        FakeResponse::json(StatusCode::OK, earlier_page.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, Some("task-log-token")).await;
    process.initialize().await;

    let recent = process
        .get_task_logs(
            600,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id
            }),
        )
        .await;
    assert_observation(&recent, StatusCode::OK, &recent_page);

    let earlier = process
        .get_task_logs(
            601,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "tail_batches": 2,
                "before_seq": 42
            }),
        )
        .await;
    assert_observation(&earlier, StatusCode::OK, &earlier_page);

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (request, query) in requests[1..]
        .iter()
        .zip(["tail_batches=50", "tail_batches=2&before_seq=42"])
    {
        assert_eq!(request.method, Method::GET);
        assert_eq!(
            request.uri.path(),
            format!(
                "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs"
            )
        );
        assert_eq!(request.uri.query(), Some(query));
        assert_eq!(request.body, Value::Null);
        assert_eq!(
            request.headers[AUTHORIZATION],
            HeaderValue::from_static("Bearer task-log-token")
        );
    }

    process.finish().await;
}

#[tokio::test]
async fn get_task_logs_rejects_invalid_identities_and_paging_before_http() {
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let workflow_instance_id = "00000000-0000-0000-0000-000000000100";
    let task_instance_id = "00000000-0000-0000-0000-000000001001";
    let fake_api = FakeApi::spawn_with_task_logs(Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let cases = [
        (
            610,
            json!({}),
            "get_task_logs arguments do not match declared schema",
        ),
        (
            611,
            json!({
                "workflow_id": "not-a-uuid",
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id
            }),
            "workflow_id must be a UUID",
        ),
        (
            612,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": "not-a-uuid",
                "task_instance_id": task_instance_id
            }),
            "workflow_instance_id must be a UUID",
        ),
        (
            613,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": "not-a-uuid"
            }),
            "task_instance_id must be a UUID",
        ),
        (
            614,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "tail_batches": 0
            }),
            "tail_batches must be between 1 and 200",
        ),
        (
            615,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "tail_batches": 201
            }),
            "tail_batches must be between 1 and 200",
        ),
        (
            616,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "before_seq": -1
            }),
            "get_task_logs arguments do not match declared schema",
        ),
        (
            617,
            json!({
                "workflow_id": workflow_id,
                "workflow_instance_id": workflow_instance_id,
                "task_instance_id": task_instance_id,
                "unexpected": true
            }),
            "get_task_logs arguments do not match declared schema",
        ),
    ];
    for (id, arguments, message) in cases {
        let response = process.get_task_logs(id, arguments).await;
        assert_failure(&response, "invalid_input", None, message);
    }

    assert!(
        fake_api.requests().is_empty(),
        "invalid Log inputs must fail before compatibility or operation HTTP"
    );
    process.finish().await;
}

#[tokio::test]
async fn get_task_logs_rejects_full_content_shape_and_oversized_page_atomically() {
    let workflow_id = "00000000-0000-0000-0000-000000000010";
    let workflow_instance_id = "00000000-0000-0000-0000-000000000100";
    let task_instance_id = "00000000-0000-0000-0000-000000001001";
    let oversized_page = json!({
        "batches": [{"seq": 1, "text": "x".repeat(512 * 1024)}],
        "last_seq": 1,
        "has_earlier": false,
        "marker_present": false
    });
    let fake_api = FakeApi::spawn_with_task_logs(vec![
        FakeResponse::json(
            StatusCode::OK,
            json!({"logs": "unbounded full content", "marker_present": false}),
        ),
        FakeResponse::json(StatusCode::OK, oversized_page),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let arguments = json!({
        "workflow_id": workflow_id,
        "workflow_instance_id": workflow_instance_id,
        "task_instance_id": task_instance_id
    });

    let invalid = process.get_task_logs(620, arguments.clone()).await;
    assert_failure(
        &invalid,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Task-instance Log page",
    );

    let oversized = process.get_task_logs(621, arguments).await;
    assert_error_code(&oversized, "response_too_large");
    let observation = &oversized["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert!(observation.get("data").is_none());
    assert!(observation.get("meta").is_none());
    assert!(observation["error"]["observed_bytes"].as_u64().unwrap() > 512 * 1024);
    assert_eq!(observation["error"]["limit_bytes"], 512 * 1024);

    process.finish().await;
}

#[tokio::test]
async fn cancel_workflow_instance_preserves_all_outcomes_and_exact_request_mapping() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let signal_id = "22222222-2222-4222-8222-222222222222";
    let idempotency_key = "cancel-key-Case-Sensitive-42";
    let applied = json!({"signal_id": signal_id, "applied": true});
    let accepted = json!({
        "signal_id": signal_id,
        "applied": false,
        "instances_matched": 1,
        "deduplicated": false
    });
    let deduplicated = json!({"signal_id": signal_id, "deduplicated": true});
    let fake_api = FakeApi::spawn_with_cancels(vec![
        FakeResponse::json(StatusCode::OK, applied.clone()),
        FakeResponse::json(StatusCode::ACCEPTED, accepted.clone()),
        FakeResponse::json(StatusCode::OK, deduplicated.clone()),
        FakeResponse::json(
            StatusCode::CONFLICT,
            json!({"error": "idempotency key reused with different payload"}),
        ),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let base_arguments = json!({
        "workflow_instance_id": workflow_instance_id,
        "idempotency_key": idempotency_key
    });
    let applied_response = process
        .cancel_workflow_instance(700, base_arguments.clone())
        .await;
    assert_observation(&applied_response, StatusCode::OK, &applied);

    let note = "stop after current checkpoint";
    let with_note = json!({
        "workflow_instance_id": workflow_instance_id,
        "idempotency_key": idempotency_key,
        "note": note
    });
    let accepted_response = process
        .cancel_workflow_instance(701, with_note.clone())
        .await;
    assert_observation(&accepted_response, StatusCode::ACCEPTED, &accepted);
    let deduplicated_response = process
        .cancel_workflow_instance(702, with_note.clone())
        .await;
    assert_observation(&deduplicated_response, StatusCode::OK, &deduplicated);
    let conflict = process.cancel_workflow_instance(703, with_note).await;
    assert_failure(
        &conflict,
        "conflict",
        Some(StatusCode::CONFLICT),
        "idempotency key reused with different payload",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (index, request) in requests[1..].iter().enumerate() {
        assert_eq!(request.method, Method::POST);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/instances/{workflow_instance_id}/cancel")
        );
        assert_eq!(
            request.headers.get("Idempotency-Key"),
            Some(&HeaderValue::from_static(idempotency_key))
        );
        assert_eq!(
            request.body,
            if index == 0 {
                json!({})
            } else {
                json!({"note": note})
            }
        );
        assert!(request.body.get("workflow_instance_id").is_none());
        assert!(request.body.get("idempotency_key").is_none());
    }
}

#[tokio::test]
async fn cancel_workflow_instance_enforces_identity_key_and_exact_utf8_note_bound() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let signal_id = "22222222-2222-4222-8222-222222222222";
    let outcome = json!({"signal_id": signal_id, "applied": true});
    let fake_api = FakeApi::spawn_with_cancels(vec![
        FakeResponse::json(StatusCode::OK, outcome.clone()),
        FakeResponse::json(StatusCode::OK, outcome.clone()),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let exact_ascii = "a".repeat(4 * 1024);
    let exact_multibyte = "é".repeat(2 * 1024);
    for (index, note) in [&exact_ascii, &exact_multibyte].into_iter().enumerate() {
        let response = process
            .cancel_workflow_instance(
                720 + index as u64,
                json!({
                    "workflow_instance_id": workflow_instance_id,
                    "idempotency_key": "bounded-note-key",
                    "note": note
                }),
            )
            .await;
        assert_observation(&response, StatusCode::OK, &outcome);
    }

    let invalid_arguments = [
        json!({
            "workflow_instance_id": "not-a-uuid",
            "idempotency_key": "key"
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "idempotency_key": ""
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "idempotency_key": "invalid\nheader"
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "idempotency_key": "key",
            "note": "a".repeat(4 * 1024 + 1)
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "idempotency_key": "key",
            "note": format!("{}x", "é".repeat(2 * 1024))
        }),
    ];
    for (index, arguments) in invalid_arguments.into_iter().enumerate() {
        let response = process
            .cancel_workflow_instance(730 + index as u64, arguments)
            .await;
        assert_error_code(&response, "invalid_input");
    }

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].body, json!({"note": exact_ascii}));
    assert_eq!(requests[2].body, json!({"note": exact_multibyte}));
}

#[tokio::test]
async fn cancel_workflow_instance_never_retries_ambiguous_transport_or_timeout() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let arguments = json!({
        "workflow_instance_id": workflow_instance_id,
        "idempotency_key": "stable-cancel-key",
        "note": "operator requested"
    });
    let fake_api = FakeApi::spawn_with_cancels(vec![
        FakeResponse::abort(StatusCode::ACCEPTED),
        FakeResponse::json(
            StatusCode::REQUEST_TIMEOUT,
            json!({"error": "cancellation timed out"}),
        ),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let ambiguous = process
        .cancel_workflow_instance(750, arguments.clone())
        .await;
    assert_error_code(&ambiguous, "api_unavailable");
    assert_eq!(
        fake_api.requests().len(),
        2,
        "transport ambiguity must not trigger an automatic retry"
    );

    let timed_out = process.cancel_workflow_instance(751, arguments).await;
    assert_failure(
        &timed_out,
        "timeout",
        Some(StatusCode::REQUEST_TIMEOUT),
        "cancellation timed out",
    );
    assert_eq!(
        fake_api.requests().len(),
        3,
        "timeout must not trigger an automatic retry"
    );

    process.finish().await;
}

#[tokio::test]
async fn cancel_task_preserves_outcomes_and_exact_request_mapping() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let task_id = "22222222-2222-4222-8222-222222222222";
    let signal_id = "33333333-3333-4333-8333-333333333333";
    let idempotency_key = "task-cancel-key-Case-Sensitive-42";
    let note = "stop this Task only";
    let fresh = json!({
        "signal_id": signal_id,
        "applied": true,
        "deduplicated": false
    });
    let deduplicated = json!({
        "signal_id": signal_id,
        "applied": false,
        "deduplicated": true
    });
    let fake_api = FakeApi::spawn_with_cancels(vec![
        FakeResponse::json(StatusCode::OK, fresh.clone()),
        FakeResponse::json(StatusCode::OK, deduplicated.clone()),
        FakeResponse::json(
            StatusCode::CONFLICT,
            json!({"error": "idempotency key conflicts with a different Task Cancel"}),
        ),
        FakeResponse::json(
            StatusCode::BAD_REQUEST,
            json!({"error": "Task target is not cancellable"}),
        ),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let arguments = json!({
        "workflow_instance_id": workflow_instance_id,
        "task_id": task_id,
        "idempotency_key": idempotency_key,
        "note": note
    });

    let first = process.cancel_task(760, arguments.clone()).await;
    assert_observation(&first, StatusCode::OK, &fresh);
    let repeated = process.cancel_task(761, arguments.clone()).await;
    assert_observation(&repeated, StatusCode::OK, &deduplicated);
    let conflict = process.cancel_task(762, arguments.clone()).await;
    assert_failure(
        &conflict,
        "conflict",
        Some(StatusCode::CONFLICT),
        "idempotency key conflicts with a different Task Cancel",
    );
    let safe_error = process.cancel_task(763, arguments).await;
    assert_failure(
        &safe_error,
        "invalid_input",
        Some(StatusCode::BAD_REQUEST),
        "Task target is not cancellable",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for request in &requests[1..] {
        assert_eq!(request.method, Method::POST);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/instances/{workflow_instance_id}/tasks/{task_id}/cancel")
        );
        assert_eq!(
            request.headers.get("Idempotency-Key"),
            Some(&HeaderValue::from_static(idempotency_key))
        );
        assert_eq!(request.body, json!({"note": note}));
        assert!(request.body.get("workflow_instance_id").is_none());
        assert!(request.body.get("task_id").is_none());
        assert!(request.body.get("idempotency_key").is_none());
    }
}

#[tokio::test]
async fn cancel_task_rejects_invalid_input_before_http_and_enforces_utf8_note_bound() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let task_id = "22222222-2222-4222-8222-222222222222";
    let signal_id = "33333333-3333-4333-8333-333333333333";
    let outcome = json!({
        "signal_id": signal_id,
        "applied": true,
        "deduplicated": false
    });
    let fake_api =
        FakeApi::spawn_with_cancels(vec![FakeResponse::json(StatusCode::OK, outcome.clone())])
            .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let exact_note = "é".repeat(2 * 1024);
    let one_byte_over = format!("{exact_note}a");
    let invalid_arguments = [
        json!({
            "workflow_instance_id": "not-a-uuid",
            "task_id": task_id,
            "idempotency_key": "key"
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "task_id": "not-a-uuid",
            "idempotency_key": "key"
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "task_id": task_id,
            "idempotency_key": ""
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "task_id": task_id,
            "idempotency_key": "invalid\nheader"
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "task_id": task_id,
            "idempotency_key": "key",
            "unknown": true
        }),
        json!({
            "workflow_instance_id": workflow_instance_id,
            "task_id": task_id,
            "idempotency_key": "key",
            "note": one_byte_over
        }),
    ];
    for (index, arguments) in invalid_arguments.into_iter().enumerate() {
        let response = process.cancel_task(770 + index as u64, arguments).await;
        assert_error_code(&response, "invalid_input");
    }
    assert!(
        fake_api.requests().is_empty(),
        "invalid Task Cancel input must fail before compatibility or operation HTTP"
    );

    let exact = process
        .cancel_task(
            780,
            json!({
                "workflow_instance_id": workflow_instance_id,
                "task_id": task_id,
                "idempotency_key": "bounded-task-cancel-key",
                "note": exact_note
            }),
        )
        .await;
    assert_observation(&exact, StatusCode::OK, &outcome);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].body, json!({"note": exact_note}));
}

#[tokio::test]
async fn cancel_task_never_retries_ambiguous_timeout_or_malformed_response() {
    let arguments = json!({
        "workflow_instance_id": "11111111-1111-4111-8111-111111111111",
        "task_id": "22222222-2222-4222-8222-222222222222",
        "idempotency_key": "stable-task-cancel-key",
        "note": "operator requested"
    });
    let fake_api = FakeApi::spawn_with_cancels(vec![
        FakeResponse::abort(StatusCode::ACCEPTED),
        FakeResponse::json(
            StatusCode::REQUEST_TIMEOUT,
            json!({"error": "Task Cancel timed out"}),
        ),
        FakeResponse::json(
            StatusCode::OK,
            json!({
                "signal_id": "not-a-uuid",
                "applied": true,
                "deduplicated": false
            }),
        ),
    ])
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let ambiguous = process.cancel_task(790, arguments.clone()).await;
    assert_error_code(&ambiguous, "api_unavailable");
    assert_eq!(
        fake_api.requests().len(),
        2,
        "transport ambiguity must not trigger an automatic retry"
    );

    let timed_out = process.cancel_task(791, arguments.clone()).await;
    assert_failure(
        &timed_out,
        "timeout",
        Some(StatusCode::REQUEST_TIMEOUT),
        "Task Cancel timed out",
    );
    assert_eq!(
        fake_api.requests().len(),
        3,
        "timeout response must not trigger an automatic retry"
    );

    let malformed = process.cancel_task(792, arguments).await;
    assert_failure(
        &malformed,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid Cancel response",
    );
    assert_eq!(
        fake_api.requests().len(),
        4,
        "malformed success must not trigger a follow-up request"
    );

    process.finish().await;
}

fn replay_row_fixture(
    source_workflow_instance_id: &str,
    replay_workflow_instance_id: &str,
    created_at: &str,
    name: Value,
) -> Value {
    json!({
        "replay_instance_id": replay_workflow_instance_id,
        "replay_instance_code": "WI-replay-code",
        "source_instance_id": source_workflow_instance_id,
        "source_instance_code": "WI-source-code",
        "status": "Released",
        "name": name,
        "resume_from": [{
            "id": "33333333-3333-4333-8333-333333333333",
            "code": "TK-resume-code"
        }],
        "shadowed_keys": ["credential"],
        "created_at": created_at,
        "future_public_field": {"preserved": true}
    })
}

#[tokio::test]
async fn replay_workflow_instance_preserves_same_key_outcomes_and_exact_body_mapping() {
    let source_workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let replay_workflow_instance_id = "22222222-2222-4222-8222-222222222222";
    let resume_from = ["33333333-3333-4333-8333-333333333333"];
    let idempotency_key = "body-only\nreplay-key";
    let accepted = json!({
        "replay_instance_id": replay_workflow_instance_id,
        "replay_instance_code": "WI-replay-code",
        "status": "accepted",
        "doomed": ["44444444-4444-4444-8444-444444444444"],
        "future_public_field": "preserved"
    });
    let deduplicated = json!({
        "replay_instance_id": replay_workflow_instance_id,
        "replay_instance_code": "WI-replay-code",
        "status": "deduplicated",
        "future_public_field": "preserved"
    });
    let fake_api = FakeApi::spawn_with_replays(
        vec![
            FakeResponse::json(StatusCode::ACCEPTED, accepted.clone()),
            FakeResponse::json(StatusCode::OK, deduplicated.clone()),
            FakeResponse::json(
                StatusCode::NOT_FOUND,
                json!({
                    "replay_instance_id": "55555555-5555-4555-8555-555555555555",
                    "replay_instance_code": "WI-unresolvable-code",
                    "status": "version_unresolvable",
                    "error": "source run's archived blob absent — nothing to replay"
                }),
            ),
            FakeResponse::json(
                StatusCode::CONFLICT,
                json!({"error": "idempotency key conflicts with another replay request"}),
            ),
        ],
        Vec::new(),
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let arguments = json!({
        "source_workflow_instance_id": source_workflow_instance_id,
        "idempotency_key": idempotency_key,
        "resume_from": resume_from,
        "name": "Recovered Workflow instance",
        "inputs": {
            "credential": {"token": "fresh"},
            "attempt": 2
        }
    });

    let first = process
        .replay_workflow_instance(800, arguments.clone())
        .await;
    assert_observation(&first, StatusCode::ACCEPTED, &accepted);
    let repeated = process
        .replay_workflow_instance(801, arguments.clone())
        .await;
    assert_observation(&repeated, StatusCode::OK, &deduplicated);
    let unresolvable = process
        .replay_workflow_instance(802, arguments.clone())
        .await;
    assert_failure(
        &unresolvable,
        "not_found",
        Some(StatusCode::NOT_FOUND),
        "source run's archived blob absent — nothing to replay",
    );
    let conflict = process
        .replay_workflow_instance(803, arguments.clone())
        .await;
    assert_failure(
        &conflict,
        "conflict",
        Some(StatusCode::CONFLICT),
        "idempotency key conflicts with another replay request",
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    let expected_body = json!({
        "idempotency_key": idempotency_key,
        "resume_from": resume_from,
        "name": "Recovered Workflow instance",
        "inputs": {
            "credential": {"token": "fresh"},
            "attempt": 2
        }
    });
    for request in &requests[1..] {
        assert_eq!(request.method, Method::POST);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/instances/{source_workflow_instance_id}/replay")
        );
        assert!(request.headers.get("Idempotency-Key").is_none());
        assert_eq!(request.body, expected_body);
        assert!(request.body.get("source_workflow_instance_id").is_none());
        assert!(request.body.get("workflow_instance_id").is_none());
    }
}

#[tokio::test]
async fn replay_tools_reject_closed_schema_and_invalid_identities_before_http() {
    let source_workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let fake_api = FakeApi::spawn_with_replays(Vec::new(), Vec::new()).await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_replay_arguments = vec![
        json!({
            "source_workflow_instance_id": "not-a-uuid",
            "idempotency_key": "key"
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": ""
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "resume_from": ["not-a-uuid"]
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "name": "n".repeat(201)
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "inputs": ["not", "an", "object"]
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "replay_seed": {"forged": true}
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "ctx_scope": {"archived": true}
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "task_outputs": {"result": "shadow"}
        }),
        json!({
            "source_workflow_instance_id": source_workflow_instance_id,
            "idempotency_key": "key",
            "carried_state": {"arbitrary": true}
        }),
    ];
    for (index, arguments) in invalid_replay_arguments.into_iter().enumerate() {
        let response = process
            .replay_workflow_instance(820 + index as u64, arguments)
            .await;
        assert_error_code(&response, "invalid_input");
    }

    for (id, arguments) in [
        (840, json!({"source_workflow_instance_id": "not-a-uuid"})),
        (
            841,
            json!({
                "source_workflow_instance_id": source_workflow_instance_id,
                "unexpected": true
            }),
        ),
    ] {
        let response = process.list_workflow_instance_replays(id, arguments).await;
        assert_error_code(&response, "invalid_input");
    }
    assert!(
        fake_api.requests().is_empty(),
        "facade-invalid replay input must precede compatibility and operation HTTP"
    );
    process.finish().await;
}

#[tokio::test]
async fn list_workflow_instance_replays_preserves_newest_first_rows_and_empty_results() {
    let source_workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let unknown_source_workflow_instance_id = "99999999-9999-4999-8999-999999999999";
    let newest = replay_row_fixture(
        source_workflow_instance_id,
        "22222222-2222-4222-8222-222222222222",
        "2026-08-26T12:00:00Z",
        json!("newest replay"),
    );
    let older = replay_row_fixture(
        source_workflow_instance_id,
        "33333333-3333-4333-8333-333333333333",
        "2026-08-25T12:00:00Z",
        Value::Null,
    );
    let newest_first = json!([newest, older]);
    let fake_api = FakeApi::spawn_with_replays(
        Vec::new(),
        vec![
            FakeResponse::json(StatusCode::OK, newest_first.clone()),
            FakeResponse::json(StatusCode::OK, json!([])),
            FakeResponse::json(StatusCode::OK, json!([])),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let positive = process
        .list_workflow_instance_replays(
            850,
            json!({"source_workflow_instance_id": source_workflow_instance_id}),
        )
        .await;
    assert_observation(&positive, StatusCode::OK, &newest_first);
    let no_replays = process
        .list_workflow_instance_replays(
            851,
            json!({"source_workflow_instance_id": source_workflow_instance_id}),
        )
        .await;
    assert_observation(&no_replays, StatusCode::OK, &json!([]));
    let unknown_source = process
        .list_workflow_instance_replays(
            852,
            json!({"source_workflow_instance_id": unknown_source_workflow_instance_id}),
        )
        .await;
    assert_observation(&unknown_source, StatusCode::OK, &json!([]));

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for request in &requests[1..3] {
        assert_eq!(request.method, Method::GET);
        assert_eq!(
            request.uri.path(),
            format!("/api/workflows/instances/{source_workflow_instance_id}/replays")
        );
        assert_eq!(request.body, Value::Null);
    }
    assert_eq!(
        requests[3].uri.path(),
        format!("/api/workflows/instances/{unknown_source_workflow_instance_id}/replays")
    );
}

#[tokio::test]
async fn replay_operations_are_required_by_cached_openapi_compatibility() {
    let source_workflow_instance_id = "11111111-1111-4111-8111-111111111111";

    let mut missing_submission = compatible_openapi();
    missing_submission["paths"]
        .as_object_mut()
        .expect("OpenAPI paths")
        .remove(REPLAY_OPENAPI_ROUTE);
    let submission_api = FakeApi::spawn_with_openapi(
        vec![FakeResponse::json(StatusCode::OK, missing_submission)],
        Vec::new(),
    )
    .await;
    let mut submission_process = McpChild::spawn(Some(&submission_api.endpoint), None, None).await;
    submission_process.initialize().await;
    for id in [860, 861] {
        let response = submission_process
            .replay_workflow_instance(
                id,
                json!({
                    "source_workflow_instance_id": source_workflow_instance_id,
                    "idempotency_key": "compatibility-key"
                }),
            )
            .await;
        assert_error_code(&response, "incompatible_api");
    }
    submission_process.finish().await;
    assert_eq!(submission_api.requests().len(), 1);

    let mut missing_reverse_link = compatible_openapi();
    missing_reverse_link["paths"]
        .as_object_mut()
        .expect("OpenAPI paths")
        .remove(REPLAY_LIST_OPENAPI_ROUTE);
    let list_api = FakeApi::spawn_with_openapi(
        vec![FakeResponse::json(StatusCode::OK, missing_reverse_link)],
        Vec::new(),
    )
    .await;
    let mut list_process = McpChild::spawn(Some(&list_api.endpoint), None, None).await;
    list_process.initialize().await;
    for id in [862, 863] {
        let response = list_process
            .list_workflow_instance_replays(
                id,
                json!({"source_workflow_instance_id": source_workflow_instance_id}),
            )
            .await;
        assert_error_code(&response, "incompatible_api");
    }
    list_process.finish().await;
    assert_eq!(list_api.requests().len(), 1);
}

#[tokio::test]
async fn replay_tools_distinguish_unavailability_and_malformed_success_without_followups() {
    let source_workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let fake_api = FakeApi::spawn_with_replays(
        vec![
            FakeResponse::json(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "replay temporarily unavailable"}),
            ),
            FakeResponse::json(
                StatusCode::ACCEPTED,
                json!({
                    "replay_instance_id": "not-a-uuid",
                    "replay_instance_code": "WI-bad",
                    "status": "accepted",
                    "doomed": []
                }),
            ),
        ],
        vec![
            FakeResponse::json(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "replay links temporarily unavailable"}),
            ),
            FakeResponse::json(
                StatusCode::OK,
                json!([{"replay_instance_id": "not-a-complete-row"}]),
            ),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let replay_arguments = json!({
        "source_workflow_instance_id": source_workflow_instance_id,
        "idempotency_key": "failure-key"
    });
    let list_arguments = json!({"source_workflow_instance_id": source_workflow_instance_id});

    let unavailable = process
        .replay_workflow_instance(870, replay_arguments.clone())
        .await;
    assert_failure(
        &unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "replay temporarily unavailable",
    );
    let malformed = process
        .replay_workflow_instance(871, replay_arguments)
        .await;
    assert_failure(
        &malformed,
        "invalid_api_response",
        Some(StatusCode::ACCEPTED),
        "API component returned an invalid replay response",
    );
    let list_unavailable = process
        .list_workflow_instance_replays(872, list_arguments.clone())
        .await;
    assert_failure(
        &list_unavailable,
        "api_unavailable",
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "replay links temporarily unavailable",
    );
    let list_malformed = process
        .list_workflow_instance_replays(873, list_arguments)
        .await;
    assert_failure(
        &list_malformed,
        "invalid_api_response",
        Some(StatusCode::OK),
        "API component returned an invalid replay reverse-link response",
    );

    process.finish().await;
    assert_eq!(fake_api.requests().len(), 5);
}

fn replay_result_for_encoded_observation_size(target_bytes: usize) -> Value {
    let mut data = json!({
        "replay_instance_id": "22222222-2222-4222-8222-222222222222",
        "replay_instance_code": "WI-replay-code",
        "status": "accepted",
        "doomed": [],
        "future_public_field": ""
    });
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::ACCEPTED.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline replay envelope")
        .len();
    data["future_public_field"] = json!("r".repeat(
        target_bytes
            .checked_sub(base_bytes)
            .expect("target accommodates replay envelope")
    ));
    data
}

fn replay_list_for_encoded_observation_size(
    target_bytes: usize,
    source_workflow_instance_id: &str,
) -> Value {
    let mut data = json!([replay_row_fixture(
        source_workflow_instance_id,
        "22222222-2222-4222-8222-222222222222",
        "2026-08-26T12:00:00Z",
        Value::Null,
    )]);
    data[0]["future_public_field"] = json!("");
    let observation = json!({
        "ok": true,
        "observed_at": "2000-01-01T00:00:00.000Z",
        "http_status": StatusCode::OK.as_u16(),
        "data": &data,
    });
    let base_bytes = serde_json::to_vec(&observation)
        .expect("encode baseline replay list envelope")
        .len();
    data[0]["future_public_field"] = json!("l".repeat(
        target_bytes
            .checked_sub(base_bytes)
            .expect("target accommodates replay list envelope")
    ));
    data
}

#[tokio::test]
async fn replay_results_enforce_the_common_encoded_ceiling_atomically() {
    const PAYLOAD_LIMIT: usize = 512 * 1024;
    let source_workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let exact_replay = replay_result_for_encoded_observation_size(PAYLOAD_LIMIT);
    let oversized_replay = replay_result_for_encoded_observation_size(PAYLOAD_LIMIT + 1);
    let exact_list =
        replay_list_for_encoded_observation_size(PAYLOAD_LIMIT, source_workflow_instance_id);
    let oversized_list =
        replay_list_for_encoded_observation_size(PAYLOAD_LIMIT + 1, source_workflow_instance_id);
    let fake_api = FakeApi::spawn_with_replays(
        vec![
            FakeResponse::json(StatusCode::ACCEPTED, exact_replay.clone()),
            FakeResponse::json(StatusCode::ACCEPTED, oversized_replay),
        ],
        vec![
            FakeResponse::json(StatusCode::OK, exact_list.clone()),
            FakeResponse::json(StatusCode::OK, oversized_list),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let replay_arguments = json!({
        "source_workflow_instance_id": source_workflow_instance_id,
        "idempotency_key": "ceiling-key"
    });
    let list_arguments = json!({"source_workflow_instance_id": source_workflow_instance_id});

    let accepted = process
        .replay_workflow_instance(880, replay_arguments.clone())
        .await;
    assert_observation(&accepted, StatusCode::ACCEPTED, &exact_replay);
    assert_eq!(
        serde_json::to_vec(&accepted["result"]["structuredContent"])
            .expect("encode exact replay observation")
            .len(),
        PAYLOAD_LIMIT
    );
    let replay_rejected = process
        .replay_workflow_instance(881, replay_arguments)
        .await;
    assert_error_code(&replay_rejected, "response_too_large");
    assert_eq!(
        replay_rejected["result"]["structuredContent"]["error"]["observed_bytes"],
        PAYLOAD_LIMIT + 1
    );
    assert!(replay_rejected["result"]["structuredContent"]
        .get("data")
        .is_none());

    let listed = process
        .list_workflow_instance_replays(882, list_arguments.clone())
        .await;
    assert_observation(&listed, StatusCode::OK, &exact_list);
    assert_eq!(
        serde_json::to_vec(&listed["result"]["structuredContent"])
            .expect("encode exact replay list observation")
            .len(),
        PAYLOAD_LIMIT
    );
    let list_rejected = process
        .list_workflow_instance_replays(883, list_arguments)
        .await;
    assert_error_code(&list_rejected, "response_too_large");
    assert_eq!(
        list_rejected["result"]["structuredContent"]["error"]["observed_bytes"],
        PAYLOAD_LIMIT + 1
    );
    assert!(list_rejected["result"]["structuredContent"]
        .get("data")
        .is_none());

    process.finish().await;
    assert_eq!(fake_api.requests().len(), 5);
}

fn patch_status_fixture(patch_id: &str, patch_key: &str, workflow_instance_id: &str) -> Value {
    json!({
        "patch_id": patch_id,
        "patch_key": patch_key,
        "workflow_instance_id": workflow_instance_id,
        "workflow_instance_code": "WI-PATCH01",
        "status": "Applied",
        "applied_version": 4,
        "outcome": "applied",
        "reason": null,
        "updated_at": "2026-08-26T12:34:56Z",
        "future_status_field": {"preserved": true}
    })
}

fn patch_source_fixture(patch_key: &str, workflow_instance_id: &str, source: &str) -> Value {
    json!({
        "patch_key": patch_key,
        "workflow_instance_id": workflow_instance_id,
        "workflow_instance_code": "WI-PATCH01",
        "applied_version": 4,
        "source": source,
        "source_format": "nickel",
        "future_source_field": ["preserved"]
    })
}

#[tokio::test]
async fn patch_submit_status_source_round_trip_preserves_exact_fields_and_one_request_each() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let patch_id = "22222222-2222-4222-8222-222222222222";
    let patch_key = "33333333-3333-4333-8333-333333333333";
    let nickel_source =
        "{ ops = [ { op = \"remove_edge\", id = \"edge-a\" } ], reason = \"exact\" }";
    let accepted = json!({
        "patch_id": patch_id,
        "patch_key": patch_key,
        "status": "accepted",
        "future_submission_field": true
    });
    let status = patch_status_fixture(patch_id, patch_key, workflow_instance_id);
    let source = patch_source_fixture(patch_key, workflow_instance_id, nickel_source);
    let fake_api = FakeApi::spawn_with_patches(
        vec![FakeResponse::json(StatusCode::ACCEPTED, accepted.clone())],
        vec![FakeResponse::json(StatusCode::OK, status.clone())],
        vec![FakeResponse::json(StatusCode::OK, source.clone())],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let submitted = process
        .patch_workflow_instance(
            900,
            json!({
                "workflow_instance_id": workflow_instance_id,
                "nickel_source": nickel_source
            }),
        )
        .await;
    assert_observation(&submitted, StatusCode::ACCEPTED, &accepted);

    let observed_status = process
        .get_patch_status(901, json!({"patch_id": patch_id}))
        .await;
    assert_observation(&observed_status, StatusCode::OK, &status);

    let observed_source = process
        .get_patch_source(902, json!({"patch_key": patch_key}))
        .await;
    assert_observation(&observed_source, StatusCode::OK, &source);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].method, Method::GET);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].method, Method::POST);
    assert_eq!(
        requests[1].uri.path(),
        format!("/api/workflows/instances/{workflow_instance_id}/patch")
    );
    assert_eq!(requests[1].body, json!({"nickel_source": nickel_source}));
    assert!(requests[1].headers.get("idempotency-key").is_none());
    assert_eq!(requests[2].method, Method::GET);
    assert_eq!(requests[2].uri.path(), format!("/api/patches/{patch_id}"));
    assert_eq!(requests[3].method, Method::GET);
    assert_eq!(
        requests[3].uri.path(),
        format!("/api/patches/{patch_key}/source")
    );
}

#[tokio::test]
async fn patch_tools_reject_invalid_identity_source_bounds_and_idempotency_key_before_http() {
    const SOURCE_LIMIT: usize = 512 * 1024;
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let patch_id = "22222222-2222-4222-8222-222222222222";
    let patch_key = "33333333-3333-4333-8333-333333333333";
    let accepted = json!({
        "patch_id": patch_id,
        "patch_key": patch_key,
        "status": "accepted"
    });
    let fake_api = FakeApi::spawn_with_patches(
        vec![FakeResponse::json(StatusCode::ACCEPTED, accepted.clone())],
        Vec::new(),
        Vec::new(),
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let invalid_calls = [
        process
            .patch_workflow_instance(
                910,
                json!({"workflow_instance_id": "bad", "nickel_source": "{}"}),
            )
            .await,
        process
            .patch_workflow_instance(
                911,
                json!({"workflow_instance_id": workflow_instance_id, "nickel_source": ""}),
            )
            .await,
        process
            .patch_workflow_instance(
                912,
                json!({"workflow_instance_id": workflow_instance_id, "nickel_source": "  \n"}),
            )
            .await,
        process
            .patch_workflow_instance(
                913,
                json!({
                    "workflow_instance_id": workflow_instance_id,
                    "nickel_source": "é".repeat(SOURCE_LIMIT / 2 + 1)
                }),
            )
            .await,
        process
            .patch_workflow_instance(
                914,
                json!({
                    "workflow_instance_id": workflow_instance_id,
                    "nickel_source": "{}",
                    "idempotency_key": "must-not-exist"
                }),
            )
            .await,
        process
            .get_patch_status(915, json!({"patch_id": "bad"}))
            .await,
        process
            .get_patch_source(916, json!({"patch_key": "bad"}))
            .await,
    ];
    for response in &invalid_calls {
        assert_error_code(response, "invalid_input");
    }
    assert!(
        fake_api.requests().is_empty(),
        "facade-invalid Patch arguments must not fetch compatibility or issue operation HTTP"
    );

    let exact_source = "n".repeat(SOURCE_LIMIT);
    let exact = process
        .patch_workflow_instance(
            917,
            json!({
                "workflow_instance_id": workflow_instance_id,
                "nickel_source": exact_source
            }),
        )
        .await;
    assert_observation(&exact, StatusCode::ACCEPTED, &accepted);
    process.finish().await;

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].body["nickel_source"]
            .as_str()
            .expect("exact source")
            .len(),
        SOURCE_LIMIT
    );
    assert!(requests[1].headers.get("idempotency-key").is_none());
}

#[tokio::test]
async fn patch_submission_never_retries_ambiguous_transport_and_conflict_has_no_failure_data() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let patch_id = "22222222-2222-4222-8222-222222222222";
    let patch_key = "33333333-3333-4333-8333-333333333333";
    let accepted = json!({
        "patch_id": patch_id,
        "patch_key": patch_key,
        "status": "accepted"
    });
    let fake_api = FakeApi::spawn_with_patches(
        vec![
            FakeResponse::abort(StatusCode::ACCEPTED),
            FakeResponse::json(StatusCode::ACCEPTED, accepted.clone()),
            FakeResponse::json(
                StatusCode::CONFLICT,
                json!({
                    "patch_id": "44444444-4444-4444-8444-444444444444",
                    "reason": "another Patch remains unsettled",
                    "status": "rejected"
                }),
            ),
            FakeResponse::json(
                StatusCode::ACCEPTED,
                json!({"patch_id": "not-a-uuid", "patch_key": patch_key, "status": "accepted"}),
            ),
        ],
        Vec::new(),
        Vec::new(),
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;
    let arguments = json!({
        "workflow_instance_id": workflow_instance_id,
        "nickel_source": "{ ops = [] }"
    });

    let ambiguous = process
        .patch_workflow_instance(920, arguments.clone())
        .await;
    assert_error_code(&ambiguous, "api_unavailable");
    assert_eq!(
        fake_api
            .requests()
            .iter()
            .filter(|request| request.uri.path().ends_with("/patch"))
            .count(),
        1,
        "ambiguous Patch submission must not retry automatically"
    );

    let explicit_second_submit = process
        .patch_workflow_instance(921, arguments.clone())
        .await;
    assert_observation(&explicit_second_submit, StatusCode::ACCEPTED, &accepted);

    let conflict = process
        .patch_workflow_instance(922, arguments.clone())
        .await;
    assert_error_code(&conflict, "conflict");
    let conflict_observation = &conflict["result"]["structuredContent"];
    assert_eq!(
        conflict_observation["http_status"],
        StatusCode::CONFLICT.as_u16()
    );
    assert!(conflict_observation.get("data").is_none());
    assert_eq!(
        conflict_observation["error"]
            .as_object()
            .expect("bounded conflict error")
            .len(),
        2,
        "409 uses the common failure envelope without structured Patch data"
    );

    let malformed = process.patch_workflow_instance(923, arguments).await;
    assert_error_code(&malformed, "invalid_api_response");
    process.finish().await;
    assert_eq!(
        fake_api
            .requests()
            .iter()
            .filter(|request| request.uri.path().ends_with("/patch"))
            .count(),
        4
    );
}

#[tokio::test]
async fn patch_reads_distinguish_not_found_and_malformed_complete_responses() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let patch_id = "22222222-2222-4222-8222-222222222222";
    let patch_key = "33333333-3333-4333-8333-333333333333";
    let fake_api = FakeApi::spawn_with_patches(
        Vec::new(),
        vec![
            FakeResponse::json(StatusCode::NOT_FOUND, json!({"error": "Patch not found"})),
            FakeResponse::json(
                StatusCode::OK,
                json!({
                    "patch_id": patch_id,
                    "workflow_instance_id": workflow_instance_id,
                    "status": "Applied"
                }),
            ),
        ],
        vec![
            FakeResponse::json(
                StatusCode::NOT_FOUND,
                json!({"error": "Patch source not found"}),
            ),
            FakeResponse::json(
                StatusCode::OK,
                json!({
                    "patch_key": patch_key,
                    "workflow_instance_id": workflow_instance_id,
                    "workflow_instance_code": "WI-PATCH01",
                    "applied_version": 4,
                    "source": "{ ops = [] }",
                    "source_format": "yaml"
                }),
            ),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let missing_status = process
        .get_patch_status(930, json!({"patch_id": patch_id}))
        .await;
    assert_error_code(&missing_status, "not_found");
    assert_eq!(
        missing_status["result"]["structuredContent"]["http_status"],
        StatusCode::NOT_FOUND.as_u16()
    );
    let malformed_status = process
        .get_patch_status(931, json!({"patch_id": patch_id}))
        .await;
    assert_error_code(&malformed_status, "invalid_api_response");

    let missing_source = process
        .get_patch_source(932, json!({"patch_key": patch_key}))
        .await;
    assert_error_code(&missing_source, "not_found");
    assert_eq!(
        missing_source["result"]["structuredContent"]["http_status"],
        StatusCode::NOT_FOUND.as_u16()
    );
    let malformed_source = process
        .get_patch_source(933, json!({"patch_key": patch_key}))
        .await;
    assert_error_code(&malformed_source, "invalid_api_response");

    process.finish().await;
    assert_eq!(fake_api.requests().len(), 5);
}

#[tokio::test]
async fn patch_source_oversize_fails_atomically_without_partial_authored_source() {
    const RESULT_LIMIT: usize = 512 * 1024;
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let patch_key = "33333333-3333-4333-8333-333333333333";
    let oversized_source = "s".repeat(RESULT_LIMIT);
    let source = patch_source_fixture(patch_key, workflow_instance_id, &oversized_source);
    let fake_api = FakeApi::spawn_with_patches(
        Vec::new(),
        Vec::new(),
        vec![FakeResponse::json(StatusCode::OK, source)],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let response = process
        .get_patch_source(940, json!({"patch_key": patch_key}))
        .await;
    assert_error_code(&response, "response_too_large");
    let observation = &response["result"]["structuredContent"];
    assert_eq!(observation["http_status"], StatusCode::OK.as_u16());
    assert_eq!(observation["error"]["limit_bytes"], RESULT_LIMIT);
    assert!(observation["error"]["observed_bytes"]
        .as_u64()
        .is_some_and(|bytes| bytes > RESULT_LIMIT as u64));
    assert!(observation.get("data").is_none());
    assert!(
        !serde_json::to_string(observation)
            .expect("serialize oversize error")
            .contains(&oversized_source[..1024]),
        "oversized retained source must not be partially exposed"
    );

    process.finish().await;
    assert_eq!(fake_api.requests().len(), 2);
}

#[tokio::test]
async fn patch_operations_are_required_by_cached_openapi_compatibility() {
    for route in [
        PATCH_OPENAPI_ROUTE,
        PATCH_STATUS_OPENAPI_ROUTE,
        PATCH_SOURCE_OPENAPI_ROUTE,
    ] {
        let mut document = compatible_openapi();
        document["paths"]
            .as_object_mut()
            .expect("OpenAPI paths")
            .remove(route);
        assert_incompatible_document_is_cached(document).await;
    }
}

#[tokio::test]
async fn patch_failures_and_diagnostics_redact_sources_body_endpoint_and_bearer() {
    let workflow_instance_id = "11111111-1111-4111-8111-111111111111";
    let patch_id = "22222222-2222-4222-8222-222222222222";
    let patch_key = "33333333-3333-4333-8333-333333333333";
    let authored_source = "request-body-authored-source-secret";
    let retained_source = "retained-source-secret";
    let bearer = "patch-bearer-secret";
    let fake_api = FakeApi::spawn_with_patches(
        Vec::new(),
        vec![FakeResponse::json(
            StatusCode::OK,
            json!({
                "patch_id": patch_id,
                "patch_key": patch_key,
                "workflow_instance_id": workflow_instance_id,
                "workflow_instance_code": "WI-PATCH01",
                "status": "Applied",
                "applied_version": 4,
                "outcome": retained_source,
                "reason": null,
                "updated_at": "not-a-time",
                "source": retained_source
            }),
        )],
        vec![FakeResponse::json(
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": format!("failed to read {retained_source} {bearer}")}),
        )],
    )
    .await;
    {
        let mut state = fake_api.state.lock().expect("fake API state lock");
        state.patch_responses = vec![
            FakeResponse::json(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": format!(
                        "rejected {authored_source} {bearer} {}",
                        fake_api.endpoint
                    )
                }),
            ),
            FakeResponse::abort(StatusCode::ACCEPTED),
        ]
        .into();
    }
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, Some(bearer)).await;
    process.initialize().await;
    let arguments = json!({
        "workflow_instance_id": workflow_instance_id,
        "nickel_source": authored_source
    });

    let rejected = process
        .patch_workflow_instance(950, arguments.clone())
        .await;
    assert_error_code(&rejected, "invalid_input");
    let ambiguous = process.patch_workflow_instance(951, arguments).await;
    assert_error_code(&ambiguous, "api_unavailable");
    let malformed_status = process
        .get_patch_status(952, json!({"patch_id": patch_id}))
        .await;
    assert_error_code(&malformed_status, "invalid_api_response");
    let source_failure = process
        .get_patch_source(953, json!({"patch_key": patch_key}))
        .await;
    assert_error_code(&source_failure, "internal");

    let (_, diagnostics) = process.finish().await;
    let public = format!(
        "{}\n{}\n{}\n{}\n{}",
        serde_json::to_string(&rejected).unwrap(),
        serde_json::to_string(&ambiguous).unwrap(),
        serde_json::to_string(&malformed_status).unwrap(),
        serde_json::to_string(&source_failure).unwrap(),
        diagnostics
    );
    for secret in [
        authored_source,
        retained_source,
        bearer,
        fake_api.endpoint.as_str(),
    ] {
        assert!(
            !public.contains(secret),
            "Patch public failures and diagnostics must redact {secret:?}"
        );
    }
    for response in [&rejected, &ambiguous, &malformed_status, &source_failure] {
        assert!(response["result"]["structuredContent"]["error"]["message"]
            .as_str()
            .is_some_and(|message| message.len() <= 4 * 1024));
    }

    let requests = fake_api.requests();
    assert_eq!(requests.len(), 5);
    for request in &requests {
        assert_eq!(
            request.headers.get(AUTHORIZATION),
            Some(&HeaderValue::from_static("Bearer patch-bearer-secret"))
        );
    }
}

fn compaction_quarantine_fixture(quarantine_id: &str, state: &str) -> Value {
    json!({
        "id": quarantine_id,
        "tenant_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "workflow_instance_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "workflow_instance_code": "WI-QUARANTINE01",
        "payload_digest": "4f1e38a762631f98928a10f2533468e91bbd1063703b30d43e99e78df153b9bc",
        "source": "local",
        "source_reference": "sqlite:compaction:17",
        "state": state,
        "failure_class": "permanent",
        "error_fingerprint": "digest-mismatch",
        "latest_error": "Compaction envelope digest did not match retained evidence",
        "attempts": 5,
        "first_seen_at": "2026-08-26T10:00:00Z",
        "last_seen_at": "2026-08-26T10:05:00Z",
        "redrive_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        "redrive_requested_at": "2026-08-26T10:06:00Z",
        "redrive_started_at": "2026-08-26T10:07:00Z",
        "redrive_completed_at": "2026-08-26T10:08:00Z",
        "redrive_error": "retained evidence remained invalid",
        "future_public_evidence": {"preserved": true}
    })
}

#[tokio::test]
async fn compaction_quarantine_list_preserves_lifecycle_page_and_opaque_continuation() {
    let quarantine_id = "11111111-1111-4111-8111-111111111111";
    let row = compaction_quarantine_fixture(quarantine_id, "redrive-failed");
    let first_page = json!({
        "items": [row],
        "next_cursor": "opaque:+/==cursor"
    });
    let second_page = json!({"items": [], "next_cursor": null});
    let fake_api = FakeApi::spawn_with_compaction(
        vec![
            FakeResponse::json(StatusCode::OK, first_page.clone()),
            FakeResponse::json(StatusCode::OK, second_page.clone()),
        ],
        Vec::new(),
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let default_page = process
        .call_tool(960, "list_compaction_quarantine", json!({}))
        .await;
    assert_observation(&default_page, StatusCode::OK, &first_page);
    assert_eq!(
        default_page["result"]["structuredContent"]["data"]["items"][0]["future_public_evidence"]
            ["preserved"],
        true
    );
    for retained_payload_field in [
        "compaction_envelope",
        "envelope",
        "payload",
        "payload_bytes",
        "retained_bytes",
    ] {
        assert!(
            default_page["result"]["structuredContent"]["data"]["items"][0]
                .get(retained_payload_field)
                .is_none(),
            "MCP quarantine row must not expose retained CompactionEnvelope bytes"
        );
    }

    let filtered_page = process
        .call_tool(
            961,
            "list_compaction_quarantine",
            json!({
                "state": "redrive-failed",
                "cursor": "opaque:+/==cursor",
                "limit": 7
            }),
        )
        .await;
    assert_observation(&filtered_page, StatusCode::OK, &second_page);

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    assert_eq!(requests[1].method, Method::GET);
    assert_eq!(requests[1].uri.path(), COMPACTION_QUARANTINE_ROUTE);
    assert_eq!(requests[1].uri.query(), Some("limit=50"));
    let filtered_url = reqwest::Url::parse(&format!("http://localhost{}", requests[2].uri))
        .expect("Compaction-quarantine request URL");
    assert_eq!(
        filtered_url
            .query_pairs()
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect::<Vec<_>>(),
        vec![
            ("state".to_owned(), "redrive-failed".to_owned()),
            ("cursor".to_owned(), "opaque:+/==cursor".to_owned()),
            ("limit".to_owned(), "7".to_owned()),
        ]
    );
}

#[tokio::test]
async fn compaction_quarantine_list_rejects_bounds_malformed_unavailable_and_oversized_pages() {
    let quarantine_id = "11111111-1111-4111-8111-111111111111";
    let mut oversized_row = compaction_quarantine_fixture(quarantine_id, "quarantined");
    oversized_row["latest_error"] = Value::String("x".repeat(512 * 1024));
    let fake_api = FakeApi::spawn_with_compaction(
        vec![
            FakeResponse::json(
                StatusCode::OK,
                json!({"items": "not-an-array", "next_cursor": null}),
            ),
            FakeResponse::json(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "Compaction quarantine unavailable"}),
            ),
            FakeResponse::json(
                StatusCode::OK,
                json!({"items": [oversized_row], "next_cursor": null}),
            ),
        ],
        Vec::new(),
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for (id, arguments) in [
        (970, json!({"limit": 0})),
        (971, json!({"limit": 101})),
        (972, json!({"state": "pending"})),
        (973, json!({"cursor": ""})),
        (974, json!({"limit": 50, "unexpected": true})),
    ] {
        let invalid = process
            .call_tool(id, "list_compaction_quarantine", arguments)
            .await;
        assert_error_code(&invalid, "invalid_input");
    }
    assert!(fake_api.requests().is_empty());

    let malformed = process
        .call_tool(975, "list_compaction_quarantine", json!({}))
        .await;
    assert_error_code(&malformed, "invalid_api_response");
    let unavailable = process
        .call_tool(976, "list_compaction_quarantine", json!({"limit": 1}))
        .await;
    assert_error_code(&unavailable, "api_unavailable");
    let oversized = process
        .call_tool(977, "list_compaction_quarantine", json!({}))
        .await;
    assert_error_code(&oversized, "response_too_large");
    assert!(
        oversized["result"]["structuredContent"]
            .get("data")
            .is_none(),
        "oversized quarantine page must fail atomically"
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.uri.path() == COMPACTION_QUARANTINE_ROUTE)
            .count(),
        3
    );
}

#[tokio::test]
async fn compaction_redrive_forwards_only_header_and_preserves_same_key_and_conflict_outcomes() {
    let quarantine_id = "11111111-1111-4111-8111-111111111111";
    let redrive_id = "22222222-2222-4222-8222-222222222222";
    let outcome = json!({
        "id": quarantine_id,
        "redrive_id": redrive_id,
        "state": "redrive-pending",
        "future_redrive_field": "preserved"
    });
    let fake_api = FakeApi::spawn_with_compaction(
        Vec::new(),
        vec![
            FakeResponse::json(StatusCode::ACCEPTED, outcome.clone()),
            FakeResponse::json(StatusCode::OK, outcome.clone()),
            FakeResponse::json(
                StatusCode::CONFLICT,
                json!({"error": "another redrive request is active"}),
            ),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let arguments = json!({
        "quarantine_id": quarantine_id,
        "idempotency_key": "stable-redrive-key"
    });
    let requested = process
        .call_tool(980, "redrive_compaction_quarantine", arguments.clone())
        .await;
    assert_observation(&requested, StatusCode::ACCEPTED, &outcome);
    let deduplicated = process
        .call_tool(981, "redrive_compaction_quarantine", arguments)
        .await;
    assert_observation(&deduplicated, StatusCode::OK, &outcome);
    let conflict = process
        .call_tool(
            982,
            "redrive_compaction_quarantine",
            json!({
                "quarantine_id": quarantine_id,
                "idempotency_key": "competing-redrive-key"
            }),
        )
        .await;
    assert_error_code(&conflict, "conflict");

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 4);
    for request in &requests[1..] {
        assert_eq!(request.method, Method::POST);
        assert_eq!(
            request.uri.path(),
            format!("/api/compaction/quarantine/{quarantine_id}/redrive")
        );
        assert!(request.uri.query().is_none());
        assert_eq!(request.body, Value::Null);
    }
    assert_eq!(
        requests[1].headers.get("Idempotency-Key"),
        Some(&HeaderValue::from_static("stable-redrive-key"))
    );
    assert_eq!(
        requests[2].headers.get("Idempotency-Key"),
        Some(&HeaderValue::from_static("stable-redrive-key"))
    );
    assert_eq!(
        requests[3].headers.get("Idempotency-Key"),
        Some(&HeaderValue::from_static("competing-redrive-key"))
    );
}

#[tokio::test]
async fn compaction_redrive_rejects_invalid_inputs_and_maps_not_found_unavailable_malformed_and_oversized(
) {
    let quarantine_id = "11111111-1111-4111-8111-111111111111";
    let fake_api = FakeApi::spawn_with_compaction(
        Vec::new(),
        vec![
            FakeResponse::json(
                StatusCode::NOT_FOUND,
                json!({"error": "quarantine record not found"}),
            ),
            FakeResponse::json(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "Compaction redrive unavailable"}),
            ),
            FakeResponse::abort(StatusCode::ACCEPTED),
            FakeResponse::json(
                StatusCode::ACCEPTED,
                json!({
                    "id": quarantine_id,
                    "redrive_id": "not-a-uuid",
                    "state": "redrive-pending"
                }),
            ),
            FakeResponse::json(
                StatusCode::ACCEPTED,
                json!({
                    "id": quarantine_id,
                    "redrive_id": "22222222-2222-4222-8222-222222222222",
                    "state": "redrive-pending",
                    "future_redrive_evidence": "x".repeat(512 * 1024)
                }),
            ),
        ],
    )
    .await;
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for (id, arguments) in [
        (
            990,
            json!({"quarantine_id": "bad", "idempotency_key": "key"}),
        ),
        (
            991,
            json!({"quarantine_id": quarantine_id, "idempotency_key": ""}),
        ),
        (
            992,
            json!({
                "quarantine_id": quarantine_id,
                "idempotency_key": "x".repeat(201)
            }),
        ),
        (
            993,
            json!({"quarantine_id": quarantine_id, "idempotency_key": "bad\nkey"}),
        ),
        (
            994,
            json!({
                "quarantine_id": quarantine_id,
                "idempotency_key": "key",
                "unexpected": true
            }),
        ),
    ] {
        let invalid = process
            .call_tool(id, "redrive_compaction_quarantine", arguments)
            .await;
        assert_error_code(&invalid, "invalid_input");
    }
    assert!(fake_api.requests().is_empty());

    let not_found = process
        .call_tool(
            995,
            "redrive_compaction_quarantine",
            json!({"quarantine_id": quarantine_id, "idempotency_key": "key-1"}),
        )
        .await;
    assert_error_code(&not_found, "not_found");
    let unavailable = process
        .call_tool(
            996,
            "redrive_compaction_quarantine",
            json!({"quarantine_id": quarantine_id, "idempotency_key": "key-2"}),
        )
        .await;
    assert_error_code(&unavailable, "api_unavailable");
    let ambiguous = process
        .call_tool(
            997,
            "redrive_compaction_quarantine",
            json!({"quarantine_id": quarantine_id, "idempotency_key": "key-3"}),
        )
        .await;
    assert_error_code(&ambiguous, "api_unavailable");
    let malformed = process
        .call_tool(
            998,
            "redrive_compaction_quarantine",
            json!({"quarantine_id": quarantine_id, "idempotency_key": "key-4"}),
        )
        .await;
    assert_error_code(&malformed, "invalid_api_response");
    let oversized = process
        .call_tool(
            999,
            "redrive_compaction_quarantine",
            json!({"quarantine_id": quarantine_id, "idempotency_key": "key-5"}),
        )
        .await;
    assert_error_code(&oversized, "response_too_large");
    assert!(
        oversized["result"]["structuredContent"]
            .get("data")
            .is_none(),
        "oversized redrive result must fail atomically"
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 6);
    assert_eq!(
        requests
            .iter()
            .filter(|request| {
                request.uri.path() == format!("/api/compaction/quarantine/{quarantine_id}/redrive")
            })
            .count(),
        5,
        "each accepted redrive call sends one POST and ambiguous failure is not retried"
    );
}

#[tokio::test]
async fn compaction_operations_require_routes_queries_and_bounded_required_header() {
    for route in [
        COMPACTION_QUARANTINE_ROUTE,
        COMPACTION_REDRIVE_OPENAPI_ROUTE,
    ] {
        let mut document = compatible_openapi();
        document["paths"]
            .as_object_mut()
            .expect("OpenAPI paths")
            .remove(route);
        assert_incompatible_document_is_cached(document).await;
    }

    for parameter_name in ["state", "cursor", "limit"] {
        let mut document = compatible_openapi();
        document
            .pointer_mut("/paths/~1api~1compaction~1quarantine/get/parameters")
            .and_then(Value::as_array_mut)
            .expect("Compaction-quarantine query parameters")
            .retain(|parameter| parameter["name"] != parameter_name);
        assert_incompatible_document_is_cached(document).await;
    }

    let parameter_path = "/paths/~1api~1compaction~1quarantine~1{id}~1redrive/post/parameters/0";
    for (field, value) in [
        ("required", json!(false)),
        ("schema/type", json!("integer")),
        ("schema/minLength", json!(0)),
        ("schema/maxLength", json!(201)),
    ] {
        let mut document = compatible_openapi();
        let pointer = format!("{parameter_path}/{}", field.replace('/', "/"));
        *document
            .pointer_mut(&pointer)
            .expect("Compaction-redrive header schema field") = value;
        assert_incompatible_document_is_cached(document).await;
    }

    let mut document = compatible_openapi();
    document
        .pointer_mut("/paths/~1api~1compaction~1quarantine~1{id}~1redrive/post/parameters")
        .and_then(Value::as_array_mut)
        .expect("Compaction-redrive parameters")
        .clear();
    assert_incompatible_document_is_cached(document).await;
}

fn workflow_status_fixture(
    workflow_id: &str,
    status: &str,
    application: Value,
    workflow_version: i64,
) -> Value {
    json!({
        "application": application,
        "created": true,
        "effect_id": "22222222-2222-4222-8222-222222222222",
        "status": status,
        "workflow_id": workflow_id,
        "workflow_version": workflow_version,
        "future_acknowledgement": {"preserved": true}
    })
}

#[tokio::test]
async fn workflow_status_tools_preserve_acknowledgements_and_send_one_bodyless_post_each() {
    let workflow_id = "11111111-1111-4111-8111-111111111111";
    let activated = workflow_status_fixture(workflow_id, "Active", json!({"kind": "Applied"}), 3);
    let deactivated = workflow_status_fixture(
        workflow_id,
        "Inactive",
        json!({"kind": "Superseded", "current_version": 5}),
        4,
    );
    let fake_api = FakeApi::spawn(Vec::new()).await;
    fake_api
        .state
        .lock()
        .expect("fake API state lock")
        .workflow_status_responses = vec![
        FakeResponse::json(StatusCode::OK, activated.clone()),
        FakeResponse::json(StatusCode::OK, deactivated.clone()),
    ]
    .into();
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    let activate = process
        .call_tool(
            1_100,
            "activate_workflow",
            json!({"workflow_id": workflow_id}),
        )
        .await;
    assert_eq!(activate["result"]["structuredContent"]["data"], activated);
    let deactivate = process
        .call_tool(
            1_101,
            "deactivate_workflow",
            json!({"workflow_id": workflow_id}),
        )
        .await;
    assert_eq!(
        deactivate["result"]["structuredContent"]["data"],
        deactivated
    );

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].uri.path(), OPENAPI_ROUTE);
    for (request, expected_path) in requests[1..].iter().zip([
        format!("/api/workflows/{workflow_id}/activate"),
        format!("/api/workflows/{workflow_id}/deactivate"),
    ]) {
        assert_eq!(request.method, Method::POST);
        assert_eq!(request.uri.path(), expected_path);
        assert!(request.uri.query().is_none());
        assert_eq!(request.body, Value::Null);
        assert!(request.headers.get("Idempotency-Key").is_none());
    }
}

#[tokio::test]
async fn workflow_status_tools_reject_invalid_input_and_map_failures_without_retries() {
    let workflow_id = "11111111-1111-4111-8111-111111111111";
    let other_workflow_id = "33333333-3333-4333-8333-333333333333";
    let fake_api = FakeApi::spawn(Vec::new()).await;
    fake_api
        .state
        .lock()
        .expect("fake API state lock")
        .workflow_status_responses = vec![
        FakeResponse::json(
            StatusCode::NOT_FOUND,
            json!({"error": "Workflow not found"}),
        ),
        FakeResponse::json(
            StatusCode::CONFLICT,
            json!({"error": "Workflow status conflict"}),
        ),
        FakeResponse::json(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "Workflow status unavailable"}),
        ),
        FakeResponse::abort(StatusCode::OK),
        FakeResponse::json(
            StatusCode::OK,
            workflow_status_fixture(workflow_id, "Active", json!({"kind": "Unknown"}), 3),
        ),
        FakeResponse::json(
            StatusCode::OK,
            workflow_status_fixture(workflow_id, "Inactive", json!({"kind": "Applied"}), 3),
        ),
        FakeResponse::json(
            StatusCode::OK,
            workflow_status_fixture(
                workflow_id,
                "Active",
                json!({"kind": "Superseded", "current_version": 0}),
                3,
            ),
        ),
        FakeResponse::json(
            StatusCode::OK,
            workflow_status_fixture(workflow_id, "Active", json!({"kind": "Applied"}), 0),
        ),
        FakeResponse::json(
            StatusCode::OK,
            workflow_status_fixture(other_workflow_id, "Active", json!({"kind": "Applied"}), 3),
        ),
        FakeResponse::json(
            StatusCode::OK,
            json!({
                "application": {"kind": "Applied"},
                "created": true,
                    "effect_id": "",
                "status": "Active",
                "workflow_id": workflow_id,
                "workflow_version": 3
            }),
        ),
    ]
    .into();
    let mut process = McpChild::spawn(Some(&fake_api.endpoint), None, None).await;
    process.initialize().await;

    for (id, tool, arguments) in [
        (1_110, "activate_workflow", json!({"workflow_id": "bad"})),
        (
            1_111,
            "deactivate_workflow",
            json!({"workflow_id": workflow_id, "unexpected": true}),
        ),
    ] {
        let invalid = process.call_tool(id, tool, arguments).await;
        assert_error_code(&invalid, "invalid_input");
    }
    assert!(fake_api.requests().is_empty());

    for (offset, expected_code) in [
        "not_found",
        "conflict",
        "api_unavailable",
        "api_unavailable",
        "invalid_api_response",
        "invalid_api_response",
        "invalid_api_response",
        "invalid_api_response",
        "invalid_api_response",
        "invalid_api_response",
    ]
    .into_iter()
    .enumerate()
    {
        let response = process
            .call_tool(
                1_120 + offset as u64,
                "activate_workflow",
                json!({"workflow_id": workflow_id}),
            )
            .await;
        assert_error_code(&response, expected_code);
    }

    process.finish().await;
    let requests = fake_api.requests();
    assert_eq!(requests.len(), 11);
    assert_eq!(
        requests
            .iter()
            .filter(|request| {
                request.uri.path() == format!("/api/workflows/{workflow_id}/activate")
            })
            .count(),
        10,
        "each accepted Workflow activation sends one POST and is never retried"
    );
}

#[tokio::test]
async fn workflow_status_compatibility_requires_both_paths_and_canonical_success_schema() {
    for route in [WORKFLOW_ACTIVATE_ROUTE, WORKFLOW_DEACTIVATE_ROUTE] {
        let mut document = compatible_openapi();
        document["paths"]
            .as_object_mut()
            .expect("OpenAPI paths")
            .remove(route);
        assert_incompatible_document_is_cached(document).await;
    }

    for route_pointer in [
        "/paths/~1api~1workflows~1{workflow_id}~1activate/post/responses/200/content/application~1json/schema/$ref",
        "/paths/~1api~1workflows~1{workflow_id}~1deactivate/post/responses/200/content/application~1json/schema/$ref",
    ] {
        let mut document = compatible_openapi();
        *document
            .pointer_mut(route_pointer)
            .expect("Workflow status response schema reference") =
            json!("#/components/schemas/UnexpectedResponse");
        assert_incompatible_document_is_cached(document).await;
    }

    for schema_pointer in [
        "/components/schemas/WorkflowStatusResponse/required",
        "/components/schemas/WorkflowStatusApplication/oneOf",
        "/components/schemas/WorkflowDefinitionStatus/enum",
    ] {
        let mut document = compatible_openapi();
        document
            .pointer_mut(schema_pointer)
            .and_then(Value::as_array_mut)
            .expect("Workflow status schema array")
            .clear();
        assert_incompatible_document_is_cached(document).await;
    }

    for (schema_pointer, incompatible_type) in [
        (
            "/components/schemas/WorkflowStatusResponse/properties/workflow_version/type",
            "string",
        ),
        (
            "/components/schemas/WorkflowStatusApplication/oneOf/1/properties/current_version/type",
            "string",
        ),
        (
            "/components/schemas/WorkflowDefinitionStatus/type",
            "integer",
        ),
    ] {
        let mut document = compatible_openapi();
        *document
            .pointer_mut(schema_pointer)
            .expect("Workflow status schema type") = json!(incompatible_type);
        assert_incompatible_document_is_cached(document).await;
    }
}

const TRACER_LITE_ALL_NATS_BUDGET: Duration = Duration::from_secs(90);
const TRACER_ALL_REDIS_BUDGET: Duration = Duration::from_secs(120);
const TRACER_PREREQUISITE_PROVISION_LIMIT: Duration = Duration::from_secs(30);
const TRACER_WORKLOAD_REALIZATION_LIMIT: Duration = Duration::from_secs(30);
const TRACER_SETUP_MIGRATION_LIMIT: Duration = Duration::from_secs(20);
const TRACER_FORMATION_READINESS_LIMIT: Duration = Duration::from_secs(20);
const TRACER_WORKFLOW_BUILD_LIMIT: Duration = Duration::from_secs(30);
const TRACER_STATE_TRANSITION_LIMIT: Duration = Duration::from_secs(10);
const TRACER_MCP_EXCHANGE_LIMIT: Duration = Duration::from_secs(5);
const TRACER_LOOPBACK_REQUEST_LIMIT: Duration = Duration::from_millis(500);
const TRACER_RESTART_READINESS_LIMIT: Duration = Duration::from_secs(20);
const TRACER_SHUTDOWN_LIMIT: Duration = Duration::from_secs(5);
const TRACER_CONTROL_PLANE_TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TRACER_LOG_SEQUENCE: &str = "mcp-tracer:first\nmcp-tracer:second\n";
const TRACER_ALL_NATS_COMPACTION_SOURCE_REFERENCE: &str =
    "stream=TICKR_ALL_NATS_V2_COMPACTION_STAGING;subject=tickr.all_nats.v2.compaction_staging.work;sequence=1";
const TRACER_ALL_REDIS_COMPACTION_SOURCE_REFERENCE: &str =
    "stream_id=fixture;identity=mcp-all-redis-controlled-compaction";
const TRACER_ALL_REDIS_IMAGE: &str = "redis:7.4.2";
const TRACER_ALL_REDIS_ADMIN_PASSWORD: &str = "mcp-all-redis-admin-secret";
const TRACER_ALL_REDIS_CAPACITY_BYTES: u64 = 2_000_000_000;
const TRACER_ALL_REDIS_RETENTION_SECONDS: u64 = 3_600;
const TRACER_ALL_REDIS_TENANT_SLUG: &str = "mcp-all-redis-sentinel";

async fn stage_lite_compaction_quarantine_fixture(
    sqlite_url: &str,
    data_directory: &std::path::Path,
) {
    let projection: ap::ArchiveProjection = serde_json::from_str(include_str!(
        "../src/conductor/tests/fixtures/terminal_union_instance.json"
    ))
    .expect("decode controlled Compaction archive projection");
    let workflow_instance_id = projection.id.clone();
    let envelope = ap::CompactionEnvelope {
        projection: Some(projection),
        correlation: "mcp-live-controlled-compaction".to_owned(),
        shipped_at: Some(chrono::Utc::now().to_rfc3339()),
    };
    let writer = RepositoryFactory::new(DataPlaneSql::Sqlite {
        url: sqlite_url.to_owned(),
    })
    .open_writer()
    .await
    .expect("open Tickr Lite writer for controlled Compaction staging");
    LocalCompactionStager::new(&writer)
        .stage_for_relay(&envelope.encode_to_vec())
        .await
        .expect("stage controlled Compaction envelope through local staging");

    let corrupt_payload = b"mcp-live-controlled-compaction-poison".to_vec();
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlite_writer_options(sqlite_url, false)
                .expect("configure controlled Compaction SQLite writer"),
        )
        .await
        .expect("open controlled Compaction SQLite writer");
    let updated = sqlx::query(
        "UPDATE local_compaction_staging SET payload = ?2 WHERE workflow_instance_id = ?1",
    )
    .bind(workflow_instance_id)
    .bind(
        serde_json::to_string(&corrupt_payload).expect("encode controlled Compaction poison bytes"),
    )
    .execute(&pool)
    .await
    .expect("install controlled Compaction poison after local staging");
    assert_eq!(
        updated.rows_affected(),
        1,
        "controlled Compaction fixture must alter exactly one staged delivery"
    );
    pool.close().await;
    let data_directory =
        DataDirectory::admit(data_directory).expect("admit controlled Tickr Lite data directory");
    let drain = LocalCompactionDrain::new_for_tenant(
        &writer,
        &data_directory,
        tickr_proto::TenantId::from_slug("mcp-live-tracer"),
    );
    assert!(
        drain
            .drain_next()
            .await
            .expect("drain controlled Compaction poison"),
        "controlled Compaction poison must be selected from local staging"
    );
    assert!(
        !drain
            .drain_next()
            .await
            .expect("confirm controlled Compaction staging settled"),
        "controlled Compaction fixture must create exactly one quarantine record"
    );
    writer.close().await;
}

async fn stage_all_nats_compaction_quarantine_fixture(postgres_url: &str) {
    let projection: ap::ArchiveProjection = serde_json::from_str(include_str!(
        "../src/conductor/tests/fixtures/terminal_union_instance.json"
    ))
    .expect("decode controlled all-NATS Compaction archive projection");
    let workflow_instance_id = uuid::Uuid::parse_str(&projection.id)
        .expect("controlled all-NATS Compaction Workflow-instance identity");
    let envelope = ap::CompactionEnvelope {
        projection: Some(projection),
        correlation: "mcp-all-nats-controlled-compaction".to_owned(),
        shipped_at: Some(chrono::Utc::now().to_rfc3339()),
    };
    let payload = envelope.encode_to_vec();
    let writer = RepositoryFactory::new(DataPlaneSql::Postgres {
        url: postgres_url.to_owned(),
    })
    .open_writer()
    .await
    .expect("open all-NATS Compaction quarantine repository");
    writer
        .quarantine_compaction(QuarantineCompactionInput {
            tenant_id: tickr_proto::TenantId::from_slug("mcp-all-nats-tracer"),
            workflow_instance_id: Some(workflow_instance_id),
            payload: &payload,
            source: "all-nats",
            source_reference: TRACER_ALL_NATS_COMPACTION_SOURCE_REFERENCE,
            failure_class: "permanent",
            reason: "controlled all-NATS Compaction quarantine",
            attempts: 1,
            now: chrono::Utc::now(),
        })
        .await
        .expect("stage controlled all-NATS Compaction quarantine");
    writer.close().await;
}

async fn stage_all_redis_compaction_quarantine_fixture(postgres_url: &str) {
    let projection: ap::ArchiveProjection = serde_json::from_str(include_str!(
        "../src/conductor/tests/fixtures/terminal_union_instance.json"
    ))
    .expect("decode controlled all-Redis Compaction archive projection");
    let workflow_instance_id = uuid::Uuid::parse_str(&projection.id)
        .expect("controlled all-Redis Compaction Workflow-instance identity");
    let envelope = ap::CompactionEnvelope {
        projection: Some(projection),
        correlation: "mcp-all-redis-controlled-compaction".to_owned(),
        shipped_at: Some(chrono::Utc::now().to_rfc3339()),
    };
    let payload = envelope.encode_to_vec();
    let writer = RepositoryFactory::new(DataPlaneSql::Postgres {
        url: postgres_url.to_owned(),
    })
    .open_writer()
    .await
    .expect("open all-Redis Compaction quarantine repository");
    writer
        .quarantine_compaction(QuarantineCompactionInput {
            tenant_id: tickr_proto::TenantId::from_slug(TRACER_ALL_REDIS_TENANT_SLUG),
            workflow_instance_id: Some(workflow_instance_id),
            payload: &payload,
            source: "all-redis",
            source_reference: TRACER_ALL_REDIS_COMPACTION_SOURCE_REFERENCE,
            failure_class: "permanent",
            reason: "controlled all-Redis Compaction quarantine",
            attempts: 1,
            now: chrono::Utc::now(),
        })
        .await
        .expect("stage controlled all-Redis Compaction quarantine");
    writer.close().await;
}

#[derive(Clone, Copy)]
struct TracerDeadline {
    expires_at: Instant,
}

impl TracerDeadline {
    fn new(budget: Duration) -> Self {
        Self {
            expires_at: Instant::now() + budget,
        }
    }

    fn all_redis() -> Self {
        Self::new(TRACER_ALL_REDIS_BUDGET)
    }

    fn phase(self, limit: Duration, description: &'static str) -> TracerPhaseDeadline {
        TracerPhaseDeadline {
            overall_expires_at: self.expires_at,
            phase_expires_at: (Instant::now() + limit).min(self.expires_at),
            description,
        }
    }

    async fn run<F, T>(self, limit: Duration, description: &'static str, future: F) -> T
    where
        F: Future<Output = T>,
    {
        self.phase(limit, description).run(future).await
    }
}

#[derive(Clone, Copy)]
struct TracerPhaseDeadline {
    overall_expires_at: Instant,
    phase_expires_at: Instant,
    description: &'static str,
}

impl TracerPhaseDeadline {
    fn remaining(self, step_limit: Duration) -> Duration {
        let now = Instant::now();
        assert!(
            now < self.overall_expires_at,
            "MCP live tracer overall deadline expired during {}",
            self.description
        );
        assert!(
            now < self.phase_expires_at,
            "MCP live tracer phase deadline expired during {}",
            self.description
        );
        self.overall_expires_at
            .saturating_duration_since(now)
            .min(self.phase_expires_at.saturating_duration_since(now))
            .min(step_limit)
    }

    fn backoff(self, limit: Duration) -> Duration {
        self.phase_expires_at
            .saturating_duration_since(Instant::now())
            .min(limit)
    }

    async fn run<F, T>(self, future: F) -> T
    where
        F: Future<Output = T>,
    {
        let remaining = self.remaining(Duration::MAX);
        timeout(remaining, future).await.unwrap_or_else(|_| {
            let scope = if Instant::now() >= self.overall_expires_at {
                "overall"
            } else {
                "phase"
            };
            panic!(
                "MCP live tracer {scope} deadline expired during {}",
                self.description
            )
        })
    }

    async fn run_step<F, T>(self, limit: Duration, future: F) -> Option<T>
    where
        F: Future<Output = T>,
    {
        let now = Instant::now();
        let remaining = self
            .overall_expires_at
            .saturating_duration_since(now)
            .min(self.phase_expires_at.saturating_duration_since(now))
            .min(limit);
        if remaining.is_zero() {
            return None;
        }
        timeout(remaining, future).await.ok()
    }
}

fn tracer_installation_bootstrap(
    tenant_slug: &str,
    control_endpoint: &str,
) -> InstallationBootstrap {
    InstallationBootstrap {
        schema_version: INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
        tenant_id: tickr_proto::TenantId::from_slug(tenant_slug).to_string(),
        tenant_slug: tenant_slug.to_owned(),
        tenant_tier: TenantTier::Solo as i32,
        control_plane: Some(ControlPlaneEndpoints {
            http: control_endpoint.to_owned(),
            relay: control_endpoint.to_owned(),
        }),
        formation_profile: FormationProfile::LiteLocal as i32,
        compatibility: Some(TickrLiteCompatibility {
            version_requirement: ">=0.1.5,<0.2.0".to_owned(),
        }),
        authentication: AuthenticationMode::Required as i32,
        bootstrap_expires_at: Some("2099-01-01T00:00:00Z".to_owned()),
        variant: Some(InstallationVariant::Authenticated(AuthenticatedBootstrap {
            credential: Some(InstallationCredential {
                credential_id: "mcp-tracer-credential".to_owned(),
                credential: TRACER_CONTROL_PLANE_TOKEN.to_owned(),
                created_at: "2026-08-01T00:00:00Z".to_owned(),
                expires_at: "2099-01-01T00:00:00Z".to_owned(),
            }),
        })),
    }
}

#[derive(Clone)]
struct TracerTaskProjection {
    definition: wf::TaskDefinition,
    instance_id: String,
    state: String,
    executor_id: Option<String>,
}

struct TracerRunProjection {
    workflow_id: String,
    workflow_version: i64,
    instance_id: String,
    signal_id: String,
    name: String,
    state: String,
    scheduled_at: String,
    event_id: String,
    event_archived_at: String,
    tasks: Vec<TracerTaskProjection>,
}

#[derive(Default)]
struct TracerControlModel {
    workflow: Option<wf::WorkflowDefinition>,
    pending_trigger: Option<sp::Signal>,
    run: Option<TracerRunProjection>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TracerRelayState {
    Pending,
    Connected,
    Rejected(&'static str),
}

struct TracerControlState {
    connected: watch::Sender<TracerRelayState>,
    live_subqueries_available: Arc<AtomicBool>,
    model: Mutex<TracerControlModel>,
}

fn tracer_grpc_frame(message: ConductorRelayMessage) -> Bytes {
    let payload = message.encode_to_vec();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    Bytes::from(frame)
}

fn tracer_dispatch(run: &TracerRunProjection, task_name: &str) -> ConductorRelayMessage {
    let task = run
        .tasks
        .iter()
        .find(|task| task.definition.name == task_name)
        .expect("tracer Task definition");
    let payload = tc::TaskDispatch {
        task_instance_id: task.instance_id.clone(),
        task_id: task.definition.id.clone(),
        workflow_instance_id: run.instance_id.clone(),
        workflow_id: run.workflow_id.clone(),
        name: task.definition.name.clone(),
        task_type: task.definition.task_type,
        nix_expression_path: task.definition.nix_expression_path.clone(),
        nix_args: task.definition.nix_args.clone(),
        outputs: task.definition.outputs.clone(),
        inputs: task.definition.inputs.clone(),
        secrets: task.definition.secrets.clone(),
        tenant_id: String::new(),
        originating_signal_id: Some(run.signal_id.clone()),
        gate_signal_ids: Default::default(),
        gate_signal_ids_ambient: Vec::new(),
        active_loop_targets: Vec::new(),
        loop_execution_context: None,
        loop_capability: None,
    }
    .encode_to_vec();
    ConductorRelayMessage {
        entity_type: EntityType::RelayDelivery as i32,
        payload: RelayDelivery {
            effect_id: format!("task-dispatch:{}", task.instance_id),
            source_adapter: "task-dispatch".to_owned(),
            effect_kind: EntityType::TaskQueueItem as i32,
            payload,
        }
        .encode_to_vec(),
        tenant_id: None,
        tenant_slug: None,
    }
}

fn tracer_compaction(run: &TracerRunProjection) -> ConductorRelayMessage {
    let terminal_task = run
        .tasks
        .iter()
        .find(|task| task.definition.name == "terminal-source")
        .expect("terminal-source Task projection");
    let mut projection: Value = serde_json::from_str(include_str!(
        "../src/conductor/tests/fixtures/terminal_union_instance.json"
    ))
    .expect("decode canonical terminal archive fixture");
    projection["id"] = json!(run.instance_id);
    projection["workflow_id"] = json!(run.workflow_id);
    projection["name"] = json!(run.name);
    projection["workflow_name"] = json!("mcp-terminal-source");
    projection["workflow_version"] = json!(run.workflow_version);
    projection["state"] = json!("Completed");
    projection["scheduled_at"] = json!(run.scheduled_at);
    projection["triggered_by"]["signal_id"] = json!(run.signal_id);
    projection["runnable"]["workflow_version"] = json!(run.workflow_version);
    projection["runnable"]["tasks"] = serde_json::to_value(vec![terminal_task.definition.clone()])
        .expect("encode terminal-source Task definition");
    let graph_nodes = projection["runnable"]["graph"]["nodes"]
        .as_array_mut()
        .expect("canonical runnable graph nodes");
    graph_nodes
        .iter_mut()
        .find(|node| node["node_type"] == 2)
        .expect("canonical runnable Task node")["id"] = json!(terminal_task.definition.id);
    let graph_start = projection["runnable"]["graph"]["start"]
        .as_str()
        .expect("canonical runnable Start identity")
        .to_owned();
    let graph_end = projection["runnable"]["graph"]["end"]
        .as_str()
        .expect("canonical runnable End identity")
        .to_owned();
    projection["runnable"]["graph"]["edges"] = json!([
        {
            "id": uuid::Uuid::new_v4(),
            "sources": [graph_start],
            "targets": [terminal_task.definition.id],
            "kind": 0,
            "gates": [],
            "loop_boundary": {"loop_id": "", "kind": 0}
        },
        {
            "id": uuid::Uuid::new_v4(),
            "sources": [terminal_task.definition.id],
            "targets": [graph_end],
            "kind": 0,
            "gates": [],
            "loop_boundary": {"loop_id": "", "kind": 0}
        }
    ]);
    projection["runnable"]["graph"]["head"] = json!([terminal_task.definition.id]);
    projection["runnable"]["graph"]["tail"] = json!(terminal_task.definition.id);
    let task_instance = projection["task_instances"]
        .as_array_mut()
        .expect("canonical terminal Task instances")
        .first_mut()
        .expect("canonical terminal Task instance");
    task_instance["id"] = json!(terminal_task.instance_id);
    task_instance["task_id"] = json!(terminal_task.definition.id);
    task_instance["name"] = json!(terminal_task.definition.name);
    task_instance["state"] = json!("Completed");

    let envelope = ap::CompactionEnvelope {
        projection: Some(
            serde_json::from_value(projection).expect("canonical terminal archive projection"),
        ),
        correlation: format!("mcp-tracer:{}", run.instance_id),
        shipped_at: Some(chrono::Utc::now().to_rfc3339()),
    };
    ConductorRelayMessage {
        entity_type: EntityType::RelayDelivery as i32,
        payload: RelayDelivery {
            effect_id: format!("compaction:{}", run.instance_id),
            source_adapter: "compaction".to_owned(),
            effect_kind: EntityType::Compaction as i32,
            payload: envelope.encode_to_vec(),
        }
        .encode_to_vec(),
        tenant_id: None,
        tenant_slug: None,
    }
}

fn tracer_patch_outcome(
    run: &TracerRunProjection,
    patch: &pp::PatchEnvelope,
) -> ConductorRelayMessage {
    assert_eq!(patch.workflow_instance_id, run.instance_id);
    assert!(
        patch.ops.is_empty(),
        "safe live Patch adds no primitive ops"
    );
    let truncate = match patch
        .operation
        .as_ref()
        .and_then(|operation| operation.kind.as_ref())
    {
        Some(pp::patch_operation::Kind::Truncate(truncate)) => truncate,
        other => panic!("safe live Patch must truncate the pending tail, got {other:?}"),
    };
    let wait_task_id = run
        .tasks
        .iter()
        .find(|task| task.definition.name == "wait-for-cancel")
        .expect("Patch anchor Task")
        .definition
        .id
        .as_str();
    assert_eq!(truncate.anchor, wait_task_id);

    let outcome = pp::PatchOutcome {
        workflow_instance_id: patch.workflow_instance_id.clone(),
        patch_key: patch.patch_key.clone(),
        outcome: Some(pp::PatchOutcomeKind {
            kind: Some(pp::patch_outcome_kind::Kind::Applied(
                pp::patch_outcome_kind::Applied { version: 1 },
            )),
        }),
        reshaped_graph_json: None,
    };
    ConductorRelayMessage {
        entity_type: EntityType::RelayDelivery as i32,
        payload: RelayDelivery {
            effect_id: format!("patch-outcome:{}", patch.patch_key),
            source_adapter: "patch-outcome".to_owned(),
            effect_kind: EntityType::PatchOutcome as i32,
            payload: outcome.encode_to_vec(),
        }
        .encode_to_vec(),
        tenant_id: None,
        tenant_slug: None,
    }
}

fn materialize_tracer_trigger(
    model: &mut TracerControlModel,
    signal: sp::Signal,
) -> VecDeque<Bytes> {
    let Some(workflow) = model.workflow.clone() else {
        model.pending_trigger = Some(signal);
        return VecDeque::new();
    };
    let Some(sp::signal::Variant::Trigger(requested_trigger)) = signal.variant.as_ref() else {
        return VecDeque::new();
    };
    if workflow.id != requested_trigger.workflow_id {
        model.pending_trigger = Some(signal);
        return VecDeque::new();
    }
    let Some(sp::signal::Variant::Trigger(trigger)) = signal.variant else {
        unreachable!("Trigger variant proved above")
    };
    let tasks = workflow
        .tasks
        .iter()
        .filter(|task| {
            matches!(
                task.name.as_str(),
                "emit-known-log" | "wait-for-cancel" | "terminal-source"
            )
        })
        .cloned()
        .map(|definition| TracerTaskProjection {
            definition,
            instance_id: uuid::Uuid::new_v4().to_string(),
            state: "Pending".to_owned(),
            executor_id: None,
        })
        .collect::<Vec<_>>();
    assert!(
        matches!(tasks.len(), 1 | 2),
        "published live or terminal-source Workflow Task set"
    );
    let initial_task_name = if tasks.len() == 1 {
        "terminal-source"
    } else {
        "emit-known-log"
    };
    let instance_id = trigger
        .replay
        .as_ref()
        .map(|replay| replay.replay_instance_id.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let scheduled_at = trigger
        .scheduled_at
        .filter(|scheduled_at| !scheduled_at.is_empty())
        .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
    model.run = Some(TracerRunProjection {
        workflow_id: workflow.id,
        workflow_version: workflow.version,
        instance_id,
        signal_id: signal.signal_id,
        name: trigger
            .name
            .unwrap_or_else(|| "mcp-live-tracer-instance".to_owned()),
        state: "Running".to_owned(),
        scheduled_at,
        event_id: uuid::Uuid::new_v4().to_string(),
        event_archived_at: chrono::Utc::now().to_rfc3339(),
        tasks,
    });
    let dispatch = tracer_dispatch(
        model.run.as_ref().expect("materialized tracer run"),
        initial_task_name,
    );
    VecDeque::from([tracer_grpc_frame(dispatch)])
}

fn handle_tracer_relay_message(state: &TracerControlState, encoded: &[u8]) -> VecDeque<Bytes> {
    let message =
        ConductorRelayMessage::decode(encoded).expect("decode tracer Conductor relay message");
    let entity_type = EntityType::try_from(message.entity_type).expect("tracer relay entity type");
    if entity_type != EntityType::RelayDelivery {
        return VecDeque::new();
    }

    let delivery = RelayDelivery::decode(message.payload.as_slice()).expect("decode RelayDelivery");
    let effect_kind =
        EntityType::try_from(delivery.effect_kind).expect("tracer delivery effect kind");
    let mut model = state.model.lock().expect("tracer Control-plane state");
    let mut outbound = match effect_kind {
        EntityType::SubmitWorkflow => {
            model.workflow = Some(
                wf::WorkflowDefinition::decode(delivery.payload.as_slice())
                    .expect("decode published tracer Workflow"),
            );
            model
                .pending_trigger
                .take()
                .map(|signal| materialize_tracer_trigger(&mut model, signal))
                .unwrap_or_default()
        }
        EntityType::Signal => {
            let signal =
                sp::Signal::decode(delivery.payload.as_slice()).expect("decode tracer Signal");
            match signal.variant.as_ref() {
                Some(sp::signal::Variant::Trigger(_)) => {
                    materialize_tracer_trigger(&mut model, signal)
                }
                Some(sp::signal::Variant::Cancel(cancel)) => {
                    let Some(run) = model.run.as_mut() else {
                        return VecDeque::new();
                    };
                    let target_node_id = cancel.target.as_ref().and_then(|target| {
                        match target.addressing.as_ref() {
                            Some(sp::target::Addressing::Instance(instance)) => {
                                instance.node_id.as_deref()
                            }
                            _ => None,
                        }
                    });
                    let task_index = if let Some(node_id) = target_node_id {
                        run.tasks
                            .iter()
                            .position(|task| task.definition.id == node_id)
                            .expect("targeted tracer Task")
                    } else {
                        run.state = "Cancelled".to_owned();
                        run.tasks
                            .iter()
                            .position(|task| task.definition.name == "wait-for-cancel")
                            .expect("cancellable tracer Task")
                    };
                    let task = &mut run.tasks[task_index];
                    task.state = "Cancelled".to_owned();
                    let cancellation = tc::CancelTaskRequest {
                        task_instance_id: task.instance_id.clone(),
                        task_id: task.definition.id.clone(),
                        workflow_instance_id: run.instance_id.clone(),
                        workflow_id: run.workflow_id.clone(),
                        loop_execution_context: None,
                    };
                    VecDeque::from([tracer_grpc_frame(ConductorRelayMessage {
                        entity_type: EntityType::RelayDelivery as i32,
                        payload: RelayDelivery {
                            effect_id: format!("task-cancellation:{}", task.instance_id),
                            source_adapter: "task-cancellation".to_owned(),
                            effect_kind: EntityType::CancelTask as i32,
                            payload: cancellation.encode_to_vec(),
                        }
                        .encode_to_vec(),
                        tenant_id: None,
                        tenant_slug: None,
                    })])
                }
                _ => VecDeque::new(),
            }
        }
        EntityType::PatchWorkflowInstance => {
            let patch = pp::PatchEnvelope::decode(delivery.payload.as_slice())
                .expect("decode tracer Patch envelope");
            let run = model.run.as_ref().expect("live Patch target");
            VecDeque::from([tracer_grpc_frame(tracer_patch_outcome(run, &patch))])
        }
        EntityType::TaskEvent => {
            let event = tc::TaskEvent::decode(delivery.payload.as_slice())
                .expect("decode tracer TaskEvent");
            let Some(run) = model.run.as_mut() else {
                return VecDeque::new();
            };
            let Some(task) = run
                .tasks
                .iter_mut()
                .find(|task| task.instance_id == event.task_instance_id)
            else {
                return VecDeque::new();
            };
            task.executor_id = event.executor_id;
            let task_name = task.definition.name.clone();
            let mut dispatch_later = false;
            let mut compact_terminal = false;
            match event.kind.as_ref() {
                Some(tc::task_event::Kind::Delivered(_)) => {
                    task.state = "Pending".to_owned();
                }
                Some(tc::task_event::Kind::Assigned(_))
                | Some(tc::task_event::Kind::Started(_)) => {
                    task.state = "Running".to_owned();
                }
                Some(tc::task_event::Kind::Completed(_)) => {
                    task.state = "Completed".to_owned();
                    if task_name == "emit-known-log" {
                        dispatch_later = true;
                    } else {
                        run.state = "Completed".to_owned();
                        compact_terminal = task_name == "terminal-source";
                    }
                }
                Some(tc::task_event::Kind::Failed(_))
                | Some(tc::task_event::Kind::Unhealthy(_)) => {
                    task.state = "Failed".to_owned();
                    if run.state != "Cancelled" {
                        run.state = "Failed".to_owned();
                    }
                }
                None => {}
            }
            let mut effects = if dispatch_later {
                VecDeque::from([tracer_grpc_frame(tracer_dispatch(run, "wait-for-cancel"))])
            } else {
                VecDeque::new()
            };
            if compact_terminal {
                effects.push_back(tracer_grpc_frame(tracer_compaction(run)));
            }
            effects
        }
        _ => VecDeque::new(),
    };
    outbound.push_front(tracer_grpc_frame(ConductorRelayMessage {
        entity_type: EntityType::RelaySettlement as i32,
        payload: RelaySettlement {
            effect_id: delivery.effect_id,
            source_adapter: delivery.source_adapter,
            effect_kind: delivery.effect_kind,
            state: RelaySettlementState::Applied as i32,
            domain_result: None,
        }
        .encode_to_vec(),
        tenant_id: None,
        tenant_slug: None,
    }));
    outbound
}

async fn accept_tracer_relay(
    State(state): State<Arc<TracerControlState>>,
    headers: HeaderMap,
    request: Request,
) -> Response {
    let expected_authorization =
        HeaderValue::from_static("Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
    if headers.get(AUTHORIZATION) != Some(&expected_authorization) {
        state
            .connected
            .send_replace(TracerRelayState::Rejected("bearer authentication rejected"));
        return StatusCode::UNAUTHORIZED.into_response();
    }
    state.connected.send_replace(TracerRelayState::Connected);

    let inbound = request.into_body().into_data_stream();
    let outbound = futures_util::stream::unfold(
        (inbound, Vec::new(), true, VecDeque::<Bytes>::new(), state),
        |(mut inbound, mut buffered, mut skip_handshake, mut pending, state)| async move {
            loop {
                if let Some(frame) = pending.pop_front() {
                    return Some((
                        Ok::<Bytes, Infallible>(frame),
                        (inbound, buffered, skip_handshake, pending, state),
                    ));
                }

                if buffered.len() >= 5 {
                    let payload_len =
                        u32::from_be_bytes([buffered[1], buffered[2], buffered[3], buffered[4]])
                            as usize;
                    let frame_len = 5 + payload_len;
                    if buffered.len() >= frame_len {
                        let frame = buffered.drain(..frame_len).collect::<Vec<_>>();
                        if skip_handshake {
                            skip_handshake = false;
                            continue;
                        }
                        pending.extend(handle_tracer_relay_message(&state, &frame[5..]));
                        continue;
                    }
                }

                match inbound.next().await {
                    Some(Ok(chunk)) => buffered.extend_from_slice(&chunk),
                    Some(Err(_)) | None => return None,
                }
            }
        },
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/grpc")
        .header("x-tickr-relay-admitted", "true")
        .body(Body::from_stream(outbound))
        .expect("build tracer relay response")
}

async fn reject_tracer_control_plane_request() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error": "not present in tracer fixture"})),
    )
        .into_response()
}

#[derive(serde::Deserialize)]
struct TracerEventsQuery {
    after_archived_at: Option<String>,
    after_id: Option<uuid::Uuid>,
}

async fn tracer_control_plane_events(
    State(state): State<Arc<TracerControlState>>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<TracerEventsQuery>,
) -> Response {
    assert_eq!(
        headers.get(AUTHORIZATION),
        Some(&HeaderValue::from_static(
            "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ))
    );
    if query.after_archived_at.is_some() && query.after_id.is_some() {
        return Json(Vec::<Value>::new()).into_response();
    }
    let model = state.model.lock().expect("tracer Control-plane state");
    let Some(run) = model.run.as_ref() else {
        return Json(Vec::<Value>::new()).into_response();
    };
    let task = run
        .tasks
        .iter()
        .find(|task| task.definition.name == "emit-known-log")
        .expect("completed tracer Task");
    let Some(executor_id) = task.executor_id.as_deref() else {
        return Json(Vec::<Value>::new()).into_response();
    };
    if task.state != "Completed" {
        return Json(Vec::<Value>::new()).into_response();
    }
    Json(vec![json!({
        "id": run.event_id,
        "ts": run.event_archived_at,
        "event_type": "TaskCompleted",
        "payload": {
            "TaskCompleted": {
                "task_instance_id": task.instance_id,
                "workflow_instance_id": run.instance_id,
                "task_id": task.definition.id,
                "executor_id": executor_id,
                "routing_variables": {}
            }
        },
        "archived_at": run.event_archived_at
    })])
    .into_response()
}

#[derive(serde::Deserialize)]
struct TracerEventEntityContextsRequest {
    workflow_instance_ids: Vec<uuid::Uuid>,
    task_instance_ids: Vec<uuid::Uuid>,
}

async fn tracer_control_plane_event_entity_contexts(
    State(state): State<Arc<TracerControlState>>,
    headers: HeaderMap,
    Json(request): Json<TracerEventEntityContextsRequest>,
) -> Response {
    assert_eq!(
        headers.get(AUTHORIZATION),
        Some(&HeaderValue::from_static(
            "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ))
    );
    let model = state.model.lock().expect("tracer Control-plane state");
    let Some(run) = model.run.as_ref() else {
        return Json(json!({
            "workflow_instances": [],
            "task_instances": []
        }))
        .into_response();
    };
    let workflow_id = uuid::Uuid::parse_str(&run.workflow_id).expect("tracer Workflow identity");
    let workflow_instance_id =
        uuid::Uuid::parse_str(&run.instance_id).expect("tracer Workflow-instance identity");
    let workflow_instances = request
        .workflow_instance_ids
        .contains(&workflow_instance_id)
        .then(|| {
            json!({
                "workflow_instance_id": workflow_instance_id,
                "workflow_id": workflow_id
            })
        })
        .into_iter()
        .collect::<Vec<_>>();
    let task_instances = run
        .tasks
        .iter()
        .filter_map(|task| {
            let task_instance_id =
                uuid::Uuid::parse_str(&task.instance_id).expect("tracer Task-instance identity");
            request
                .task_instance_ids
                .contains(&task_instance_id)
                .then(|| {
                    json!({
                        "task_instance_id": task_instance_id,
                        "workflow_instance_id": workflow_instance_id,
                        "workflow_id": workflow_id
                    })
                })
        })
        .collect::<Vec<_>>();
    Json(json!({
        "workflow_instances": workflow_instances,
        "task_instances": task_instances
    }))
    .into_response()
}

async fn tracer_control_plane_instances(
    State(state): State<Arc<TracerControlState>>,
    headers: HeaderMap,
) -> Response {
    assert_eq!(
        headers.get(AUTHORIZATION),
        Some(&HeaderValue::from_static(
            "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ))
    );
    if !state.live_subqueries_available.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "controlled live subquery unavailable"})),
        )
            .into_response();
    }
    let model = state.model.lock().expect("tracer Control-plane state");
    let rows = model
        .run
        .as_ref()
        .map(|run| {
            vec![json!({
                "id": run.instance_id,
                "workflow_id": run.workflow_id,
                "workflow_version": run.workflow_version,
                "name": run.name,
                "state": run.state,
                "scheduled_at": run.scheduled_at,
                "task_count": run.tasks.len(),
                "completed_tasks": run
                    .tasks
                    .iter()
                    .filter(|task| task.state == "Completed")
                    .count()
            })]
        })
        .unwrap_or_default();
    Json(rows).into_response()
}

async fn tracer_control_plane_tasks(
    State(state): State<Arc<TracerControlState>>,
    headers: HeaderMap,
) -> Response {
    assert_eq!(
        headers.get(AUTHORIZATION),
        Some(&HeaderValue::from_static(
            "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ))
    );
    let model = state.model.lock().expect("tracer Control-plane state");
    let Some(run) = model.run.as_ref() else {
        return Json(json!([])).into_response();
    };
    Json(Value::Array(
        run.tasks
            .iter()
            .map(|task| {
                json!({
                    "id": task.instance_id,
                    "task_id": task.definition.id,
                    "workflow_instance_id": run.instance_id,
                    "workflow_id": run.workflow_id,
                    "name": task.definition.name,
                    "task_type": "RegularTask",
                    "state": task.state,
                    "executor_id": task.executor_id,
                    "attempt": 0
                })
            })
            .collect(),
    ))
    .into_response()
}

async fn tracer_control_plane_detail(
    axum::extract::Path(instance_id): axum::extract::Path<String>,
    State(state): State<Arc<TracerControlState>>,
    headers: HeaderMap,
) -> Response {
    assert_eq!(
        headers.get(AUTHORIZATION),
        Some(&HeaderValue::from_static(
            "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ))
    );
    let model = state.model.lock().expect("tracer Control-plane state");
    let Some(run) = model.run.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if run.instance_id != instance_id {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut snapshot = instance_snapshot_fixture(&run.instance_id, "live", &run.state, &run.name);
    snapshot["workflow_id"] = Value::String(run.workflow_id.clone());
    snapshot["workflow_version"] = Value::from(run.workflow_version);
    snapshot["scheduled_at"] = Value::String(run.scheduled_at.clone());
    Json(snapshot).into_response()
}

const TRACER_DIAGNOSTIC_TAIL_BYTES: usize = 8 * 1024;

fn capture_tracer_output<R>(
    mut output: R,
    changes: Option<watch::Sender<u64>>,
) -> Arc<Mutex<VecDeque<u8>>>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let diagnostics = Arc::new(Mutex::new(VecDeque::new()));
    let captured = Arc::clone(&diagnostics);
    tokio::spawn(async move {
        let mut buffer = [0_u8; 1024];
        let mut revision = 0_u64;
        loop {
            let read = match output.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            };
            let mut tail = captured.lock().expect("lock tracer output tail");
            tail.extend(&buffer[..read]);
            while tail.len() > TRACER_DIAGNOSTIC_TAIL_BYTES {
                tail.pop_front();
            }
            drop(tail);
            if let Some(changes) = &changes {
                revision = revision.saturating_add(1);
                changes.send_replace(revision);
            }
        }
    });
    diagnostics
}

fn capture_tracer_stderr(stderr: ChildStderr) -> Arc<Mutex<VecDeque<u8>>> {
    capture_tracer_output(stderr, None)
}

fn capture_tracer_stdout(stdout: ChildStdout) -> (Arc<Mutex<VecDeque<u8>>>, watch::Receiver<u64>) {
    let (changes, changed) = watch::channel(0);
    (capture_tracer_output(stdout, Some(changes)), changed)
}

fn tracer_output_tail(diagnostics: &Arc<Mutex<VecDeque<u8>>>) -> String {
    let mut tail = diagnostics.lock().expect("lock tracer output tail");
    String::from_utf8_lossy(tail.make_contiguous()).into_owned()
}

fn tracer_stderr_tail(diagnostics: &Arc<Mutex<VecDeque<u8>>>) -> String {
    tracer_output_tail(diagnostics)
}

struct TracerWorkloadFixture {
    _directory: tempfile::TempDir,
    root: std::path::PathBuf,
}

static TRACER_WORKLOAD_FIXTURE: tokio::sync::OnceCell<TracerWorkloadFixture> =
    tokio::sync::OnceCell::const_new();

async fn tracer_workload_fixture(deadline: TracerDeadline) -> &'static TracerWorkloadFixture {
    deadline
        .run(
            TRACER_WORKLOAD_REALIZATION_LIMIT,
            "locked tracer workload realization",
            TRACER_WORKLOAD_FIXTURE.get_or_init(|| async {
                let directory = tempfile::Builder::new()
                    .prefix("mcp-workload")
                    .tempdir_in("/tmp")
                    .expect("create shared MCP tracer workload directory");
                let root = directory.path().join("workloads");
                std::fs::create_dir(&root).expect("create shared MCP tracer workload flake");
                std::fs::write(root.join("flake.nix"), tracer_workload_flake())
                    .expect("write shared MCP tracer workload flake");
                std::fs::write(
                    root.join("flake.lock"),
                    include_str!("../examples/flake.lock"),
                )
                .expect("write locked shared MCP tracer workload inputs");
                let root =
                    std::fs::canonicalize(root).expect("canonicalize shared MCP tracer workload");

                let emit = format!("path:{}#emit", root.display());
                let wait = format!("path:{}#wait", root.display());
                let realization = Command::new("nix")
                    .args([
                        "build",
                        "--no-link",
                        "--no-update-lock-file",
                        emit.as_str(),
                        wait.as_str(),
                    ])
                    .output()
                    .await
                    .expect("run locked MCP tracer workload realization");
                assert!(
                    realization.status.success(),
                    "locked MCP tracer workload realization failed: {}",
                    String::from_utf8_lossy(&realization.stderr)
                );

                TracerWorkloadFixture {
                    _directory: directory,
                    root,
                }
            }),
        )
        .await
}
struct TracerFormation {
    child: Child,
    diagnostics: Arc<Mutex<VecDeque<u8>>>,
    endpoint: String,
    workflow_source: String,
    terminal_workflow_source: String,
    relay_connected: watch::Receiver<TracerRelayState>,
    live_subqueries_available: Arc<AtomicBool>,
    control_plane: JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl TracerFormation {
    async fn spawn(deadline: TracerDeadline) -> Self {
        let directory = tempfile::Builder::new()
            .prefix("mcp")
            .tempdir_in("/tmp")
            .expect("create MCP tracer directory");
        let data_root = directory.path().join("data");
        std::fs::create_dir(&data_root).expect("create Tickr Lite data directory");
        std::fs::set_permissions(&data_root, std::fs::Permissions::from_mode(0o700))
            .expect("secure Tickr Lite data directory");
        let database = data_root.join("tickr.db");
        let sqlite_url = format!("sqlite://{}", database.display());

        let workload = tracer_workload_fixture(deadline).await;
        let workflow_source = tracer_workflow_source(&workload.root);
        let terminal_workflow_source = tracer_terminal_workflow_source(&workload.root);

        let (relay_connected_tx, mut relay_connected) = watch::channel(TracerRelayState::Pending);
        let live_subqueries_available = Arc::new(AtomicBool::new(true));
        let control_state = Arc::new(TracerControlState {
            connected: relay_connected_tx,
            live_subqueries_available: Arc::clone(&live_subqueries_available),
            model: Mutex::new(TracerControlModel::default()),
        });
        let control_listener = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "Tickr Lite Control-plane fixture bind",
                TcpListener::bind(("127.0.0.1", 0)),
            )
            .await
            .expect("bind tracer Control-plane fixture");
        let control_address = control_listener
            .local_addr()
            .expect("tracer Control-plane address");
        let control_endpoint = format!("http://{control_address}");
        let control_router = Router::new()
            .route(
                "/tickr.ConductorRelayService/StreamConductorRelay",
                post(accept_tracer_relay),
            )
            .route(
                "/api/internal/dispatched-gates",
                get(|| async { Json(Vec::<Value>::new()) }),
            )
            .route("/api/internal/events", get(tracer_control_plane_events))
            .route(
                "/api/internal/event-entity-contexts",
                post(tracer_control_plane_event_entity_contexts),
            )
            .route(
                "/api/workflows/instances",
                get(tracer_control_plane_instances),
            )
            .route(
                "/api/workflows/{workflow_id}/instances",
                get(tracer_control_plane_instances),
            )
            .route(
                "/api/workflows/instances/{instance_id}/tasks",
                get(tracer_control_plane_tasks),
            )
            .route(
                "/api/workflows/instances/{instance_id}",
                get(tracer_control_plane_detail),
            )
            .fallback(reject_tracer_control_plane_request)
            .with_state(control_state);
        let control_plane = tokio::spawn(async move {
            axum::serve(control_listener, control_router)
                .await
                .expect("serve tracer Control-plane fixture");
        });

        let port_probe =
            std::net::TcpListener::bind("127.0.0.1:0").expect("reserve Tickr Lite API port");
        let api_address = port_probe.local_addr().expect("Tickr Lite API address");
        drop(port_probe);
        let endpoint = format!("http://{api_address}");

        let home = directory.path().join("home");
        let config_home = directory.path().join("config");
        let installation_data_home = directory.path().join("installation-data");
        for path in [&home, &config_home, &installation_data_home] {
            std::fs::create_dir(path).expect("create MCP tracer Installation directory");
        }
        let bootstrap_path = directory.path().join("installation-bootstrap.json");
        std::fs::write(
            &bootstrap_path,
            serde_json::to_vec(&tracer_installation_bootstrap(
                "mcp-live-tracer",
                &control_endpoint,
            ))
            .expect("encode MCP tracer Installation bootstrap"),
        )
        .expect("write MCP tracer Installation bootstrap");
        let setup = deadline
            .run(
                TRACER_SETUP_MIGRATION_LIMIT,
                "Tickr Lite setup",
                Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
                    .args(["setup", "--from"])
                    .arg(&bootstrap_path)
                    .current_dir(env!("CARGO_MANIFEST_DIR"))
                    .env("HOME", &home)
                    .env("XDG_CONFIG_HOME", &config_home)
                    .env("XDG_DATA_HOME", &installation_data_home)
                    .output(),
            )
            .await
            .expect("setup MCP tracer Installation");
        assert!(
            setup.status.success(),
            "MCP tracer Installation setup failed: {}",
            String::from_utf8_lossy(&setup.stderr)
        );

        let migration = deadline
            .run(
                TRACER_SETUP_MIGRATION_LIMIT,
                "Tickr Lite migration",
                Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
                    .args(["migrate", "--formation", "tickr-lite"])
                    .current_dir(env!("CARGO_MANIFEST_DIR"))
                    .env("HOME", &home)
                    .env("XDG_CONFIG_HOME", &config_home)
                    .env("XDG_DATA_HOME", &installation_data_home)
                    .env("TICKR_SQL_BACKEND", "sqlite")
                    .env("TICKR_SQL_TOPOLOGY", "single-node")
                    .env("TICKR_CONDUCTOR_SQLITE_URL", &sqlite_url)
                    .output(),
            )
            .await
            .expect("run Tickr Lite migration");
        assert!(
            migration.status.success(),
            "Tickr Lite migration failed: {}",
            String::from_utf8_lossy(&migration.stderr)
        );
        let installed_data_directory =
            installation_data_home.join("tickr/installations/mcp-live-tracer");
        let installed_sqlite_url = format!(
            "sqlite://{}",
            installed_data_directory.join("tickr.db").display()
        );
        deadline
            .run(
                TRACER_SETUP_MIGRATION_LIMIT,
                "controlled local Compaction staging",
                stage_lite_compaction_quarantine_fixture(
                    &installed_sqlite_url,
                    &installed_data_directory,
                ),
            )
            .await;

        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-lite"));
        command
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", &config_home)
            .env("XDG_DATA_HOME", &installation_data_home)
            .env_remove("TICKR_HOME")
            .env_remove("TICKR_CONDUCTOR_POSTGRES_URL")
            .env_remove("TICKR_NATS_URL")
            .env_remove("TICKR_LOG_STORAGE_ENDPOINT")
            .env_remove("TICKR_CONSOLE_DIST")
            .env("TICKR_SQL_BACKEND", "sqlite")
            .env("TICKR_SQL_TOPOLOGY", "single-node")
            .env("TICKR_CONDUCTOR_SQLITE_URL", &sqlite_url)
            .env("TICKR_TENANT_SLUG", "mcp-live-tracer")
            .env("TICKR_API_BIND_ADDR", api_address.to_string())
            .env("TICKR_CTRL_HTTP_URL", &control_endpoint)
            .env("TICKR_CTRL_RELAY_URL", &control_endpoint)
            .env(
                "TICKR_CONTROL_PLANE_BEARER_TOKEN",
                TRACER_CONTROL_PLANE_TOKEN,
            )
            .env("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true")
            .env("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1")
            .env("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1")
            .env("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2")
            .env("TICKR_LOG_BATCH_INTERVAL_MS", "10")
            .env("TICKR_LOG_FLUSH_DEADLINE_MS", "5000")
            .stdin(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .expect("launch independent Tickr Lite formation");
        let diagnostics = capture_tracer_stderr(
            child
                .stderr
                .take()
                .expect("capture Tickr Lite tracer stderr"),
        );

        let client = reqwest::Client::builder()
            .timeout(TRACER_LOOPBACK_REQUEST_LIMIT)
            .build()
            .expect("build tracer readiness client");
        let readiness = deadline.phase(
            TRACER_FORMATION_READINESS_LIMIT,
            "Tickr Lite formation readiness",
        );
        let mut last_health = "not observed".to_owned();
        loop {
            if let Some(status) = child.try_wait().expect("inspect Tickr Lite tracer") {
                tokio::task::yield_now().await;
                panic!(
                    "Tickr Lite exited before readiness: {status}; stderr={}",
                    tracer_stderr_tail(&diagnostics)
                );
            }
            if let TracerRelayState::Rejected(reason) = *relay_connected.borrow() {
                panic!(
                    "Tickr Lite relay rejected readiness: {reason}; stderr={}",
                    tracer_stderr_tail(&diagnostics)
                );
            }
            if Instant::now() >= readiness.phase_expires_at {
                panic!(
                    "Tickr Lite formation readiness expired: last health={last_health}; \
                     relay_state={:?}; stderr={}",
                    *relay_connected.borrow(),
                    tracer_stderr_tail(&diagnostics)
                );
            }

            match readiness
                .run_step(TRACER_LOOPBACK_REQUEST_LIMIT, async {
                    match client.get(format!("{endpoint}/health")).send().await {
                        Ok(response) => {
                            let status = response.status();
                            let body = response.text().await.unwrap_or_default();
                            (status == StatusCode::OK, format!("{status}: {body}"))
                        }
                        Err(error) => (false, error.to_string()),
                    }
                })
                .await
            {
                Some((ready, observation)) => {
                    last_health = observation;
                    if ready && matches!(*relay_connected.borrow(), TracerRelayState::Connected) {
                        break;
                    }
                }
                None => last_health = "loopback request exceeded 500ms".to_owned(),
            }
            tokio::select! {
                result = relay_connected.changed() => {
                    result.expect("Tickr Lite relay notification fixture remains available");
                }
                () = tokio::time::sleep(readiness.backoff(Duration::from_millis(50))) => {}
            }
        }

        Self {
            child,
            diagnostics,
            endpoint,
            workflow_source,
            terminal_workflow_source,
            relay_connected,
            live_subqueries_available,
            control_plane,
            _directory: directory,
        }
    }

    fn assert_alive(&mut self) {
        assert!(
            self.child
                .try_wait()
                .expect("inspect Tickr Lite process")
                .is_none(),
            "Tickr Lite formation stopped with MCP process"
        );
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        self.child
            .start_kill()
            .expect("request Tickr Lite termination");
        deadline
            .run(
                TRACER_SHUTDOWN_LIMIT,
                "Tickr Lite shutdown",
                self.child.wait(),
            )
            .await
            .expect("wait for Tickr Lite");
        self.control_plane.abort();
    }
}

impl Drop for TracerFormation {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "Tickr Lite tracer failure diagnostics: {}",
                tracer_stderr_tail(&self.diagnostics)
            );
        }
        let _ = self.child.start_kill();
        self.control_plane.abort();
    }
}

trait TracerFormationHarness {
    fn endpoint(&self) -> &str;
    fn workflow_source(&self) -> &str;
    fn terminal_workflow_source(&self) -> &str;
    fn expected_compaction_source(&self) -> &'static str;
    fn expected_compaction_source_reference_prefix(&self) -> &'static str;
    async fn prepare_terminal_compaction_scopes(
        &self,
        _workflow_instance_id: &str,
        _signal_id: &str,
    ) {
    }
    fn set_live_subqueries_available(&self, available: bool);
    fn relay_connected(&self) -> bool;
    fn diagnostics(&self) -> String;
    fn assert_alive(&mut self);
    async fn restart_recovery(&mut self, _deadline: TracerDeadline) {}
    async fn finish(&mut self, deadline: TracerDeadline);
}

impl TracerFormationHarness for TracerFormation {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn workflow_source(&self) -> &str {
        &self.workflow_source
    }

    fn terminal_workflow_source(&self) -> &str {
        &self.terminal_workflow_source
    }

    fn expected_compaction_source(&self) -> &'static str {
        "lite-local"
    }

    fn expected_compaction_source_reference_prefix(&self) -> &'static str {
        "workflow_instance_id="
    }

    fn set_live_subqueries_available(&self, available: bool) {
        self.live_subqueries_available
            .store(available, Ordering::Release);
    }

    fn relay_connected(&self) -> bool {
        matches!(*self.relay_connected.borrow(), TracerRelayState::Connected)
    }

    fn diagnostics(&self) -> String {
        tracer_stderr_tail(&self.diagnostics)
    }

    fn assert_alive(&mut self) {
        TracerFormation::assert_alive(self);
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        TracerFormation::finish(self, deadline).await;
    }
}

struct TracerProcess {
    label: &'static str,
    child: Child,
    diagnostics: Arc<Mutex<VecDeque<u8>>>,
    stdout_diagnostics: Arc<Mutex<VecDeque<u8>>>,
}

struct AllNatsTracerFormation {
    processes: Vec<TracerProcess>,
    endpoint: String,
    workflow_source: String,
    terminal_workflow_source: String,
    relay_connected: watch::Receiver<TracerRelayState>,
    live_subqueries_available: Arc<AtomicBool>,
    nats_client: async_nats::Client,
    prepared_compaction_scope: Mutex<Option<String>>,
    control_plane: JoinHandle<()>,
    _directory: tempfile::TempDir,
    _nats: ContainerAsync<Nats>,
    _postgres: ContainerAsync<Postgres>,
    _minio: ContainerAsync<MinIO>,
}

impl AllNatsTracerFormation {
    async fn spawn(deadline: TracerDeadline) -> Self {
        let nickel = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "Nickel prerequisite",
                Command::new("nickel").arg("--version").output(),
            )
            .await
            .expect("run Nickel prerequisite check");
        assert!(
            nickel.status.success(),
            "all-NATS MCP tracer requires a working nickel executable: {}",
            String::from_utf8_lossy(&nickel.stderr)
        );
        let workload = tracer_workload_fixture(deadline).await;

        let nats_command = NatsServerCmd::default().with_jetstream();
        let nats = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "isolated NATS provisioning",
                Nats::default()
                    .with_tag("2.11.11")
                    .with_cmd(&nats_command)
                    .start(),
            )
            .await
            .unwrap_or_else(|error| panic!("isolated NATS unavailable: {error}"));
        let nats_port = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "NATS endpoint resolution",
                nats.get_host_port_ipv4(4222),
            )
            .await
            .expect("map all-NATS tracer NATS port");
        let nats_url = format!("nats://127.0.0.1:{nats_port}");
        deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-NATS resource provisioning",
                tickr_conductor::all_nats_formation::connect_and_admit(&nats_url),
            )
            .await
            .expect("provision all-NATS formation resources");

        let nats_client = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-NATS tracer client connection",
                async_nats::connect(&nats_url),
            )
            .await
            .expect("connect all-NATS tracer fixture client");

        let postgres = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "isolated Postgres provisioning",
                Postgres::default().with_tag("16-alpine").start(),
            )
            .await
            .unwrap_or_else(|error| panic!("isolated Postgres unavailable: {error}"));
        let postgres_port = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "Postgres endpoint resolution",
                postgres.get_host_port_ipv4(5432),
            )
            .await
            .expect("map all-NATS tracer Postgres port");
        let postgres_url =
            format!("postgres://postgres:postgres@127.0.0.1:{postgres_port}/postgres");

        let minio = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "isolated MinIO provisioning",
                MinIO::default().start(),
            )
            .await
            .unwrap_or_else(|error| panic!("isolated MinIO unavailable: {error}"));
        let mut create_bucket = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "MinIO bucket provisioning",
                minio.exec(ExecCommand::new(["mkdir", "-p", "/data/tickr-logs"])),
            )
            .await
            .expect("create all-NATS tracer final-Log bucket");
        deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "MinIO bucket diagnostics",
                create_bucket.stdout_to_vec(),
            )
            .await
            .expect("read all-NATS tracer bucket command");
        assert_eq!(
            deadline
                .run(
                    TRACER_PREREQUISITE_PROVISION_LIMIT,
                    "MinIO bucket result",
                    create_bucket.exit_code(),
                )
                .await
                .expect("MinIO bucket command"),
            Some(0),
            "create all-NATS tracer final-Log bucket"
        );
        let minio_port = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "MinIO endpoint resolution",
                minio.get_host_port_ipv4(9000),
            )
            .await
            .expect("map all-NATS tracer MinIO port");
        let object_storage_url = format!("http://127.0.0.1:{minio_port}");

        let directory = tempfile::tempdir().expect("create all-NATS MCP tracer directory");
        let home = directory.path().join("home");
        let config_home = directory.path().join("config");
        let installation_data_home = directory.path().join("installation-data");
        for path in [&home, &config_home, &installation_data_home] {
            std::fs::create_dir(path).expect("create all-NATS tracer Installation directory");
        }

        let migration = deadline
            .run(
                TRACER_SETUP_MIGRATION_LIMIT,
                "all-NATS migration",
                Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
                    .arg("migrate")
                    .current_dir(env!("CARGO_MANIFEST_DIR"))
                    .env("HOME", &home)
                    .env("XDG_CONFIG_HOME", &config_home)
                    .env("XDG_DATA_HOME", &installation_data_home)
                    .env_remove("TICKR_SQL_BACKEND")
                    .env_remove("TICKR_SQL_TOPOLOGY")
                    .env_remove("TICKR_CONDUCTOR_SQLITE_URL")
                    .env("TICKR_CONDUCTOR_POSTGRES_URL", &postgres_url)
                    .output(),
            )
            .await
            .expect("run all-NATS tracer migration");
        assert!(
            migration.status.success(),
            "all-NATS tracer migration failed: {}",
            String::from_utf8_lossy(&migration.stderr)
        );
        deadline
            .run(
                TRACER_SETUP_MIGRATION_LIMIT,
                "controlled all-NATS Compaction quarantine staging",
                stage_all_nats_compaction_quarantine_fixture(&postgres_url),
            )
            .await;

        let workflow_source = tracer_workflow_source(&workload.root);
        let terminal_workflow_source = tracer_terminal_workflow_source(&workload.root);
        let (relay_connected_tx, mut relay_connected) = watch::channel(TracerRelayState::Pending);
        let live_subqueries_available = Arc::new(AtomicBool::new(true));
        let control_state = Arc::new(TracerControlState {
            connected: relay_connected_tx,
            live_subqueries_available: Arc::clone(&live_subqueries_available),
            model: Mutex::new(TracerControlModel::default()),
        });
        let control_listener = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-NATS Control-plane fixture bind",
                TcpListener::bind(("127.0.0.1", 0)),
            )
            .await
            .expect("bind all-NATS tracer Control-plane fixture");
        let control_address = control_listener
            .local_addr()
            .expect("all-NATS tracer Control-plane address");
        let control_endpoint = format!("http://{control_address}");
        let control_router = Router::new()
            .route(
                "/tickr.ConductorRelayService/StreamConductorRelay",
                post(accept_tracer_relay),
            )
            .route(
                "/api/internal/dispatched-gates",
                get(|| async { Json(Vec::<Value>::new()) }),
            )
            .route("/api/internal/events", get(tracer_control_plane_events))
            .route(
                "/api/internal/event-entity-contexts",
                post(tracer_control_plane_event_entity_contexts),
            )
            .route(
                "/api/workflows/instances",
                get(tracer_control_plane_instances),
            )
            .route(
                "/api/workflows/{workflow_id}/instances",
                get(tracer_control_plane_instances),
            )
            .route(
                "/api/workflows/instances/{instance_id}/tasks",
                get(tracer_control_plane_tasks),
            )
            .route(
                "/api/workflows/instances/{instance_id}",
                get(tracer_control_plane_detail),
            )
            .fallback(reject_tracer_control_plane_request)
            .with_state(control_state);
        let control_plane = tokio::spawn(async move {
            axum::serve(control_listener, control_router)
                .await
                .expect("serve all-NATS tracer Control-plane fixture");
        });

        let port_probe =
            std::net::TcpListener::bind("127.0.0.1:0").expect("reserve all-NATS API port");
        let api_address = port_probe
            .local_addr()
            .expect("all-NATS tracer API address");
        drop(port_probe);
        let endpoint = format!("http://{api_address}");

        let mut processes = Vec::with_capacity(3);
        for (label, subcommand) in [
            ("all-NATS Conductor", "conductor"),
            ("all-NATS API component", "api"),
            ("all-NATS Executor", "executor"),
        ] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
            command
                .arg(subcommand)
                .env("HOME", &home)
                .env("XDG_CONFIG_HOME", &config_home)
                .env("XDG_DATA_HOME", &installation_data_home);
            configure_all_nats_tracer_process(
                &mut command,
                &postgres_url,
                &nats_url,
                &object_storage_url,
                &control_endpoint,
            );
            if subcommand == "api" {
                command.env("TICKR_API_BIND_ADDR", api_address.to_string());
            }
            let mut child = deadline
                .run(
                    TRACER_FORMATION_READINESS_LIMIT,
                    "all-NATS child spawn",
                    async { command.spawn() },
                )
                .await
                .unwrap_or_else(|error| panic!("launch {label}: {error}"));
            let (stdout_diagnostics, mut stdout_changed) = capture_tracer_stdout(
                child
                    .stdout
                    .take()
                    .unwrap_or_else(|| panic!("capture {label} stdout")),
            );
            let diagnostics = capture_tracer_stderr(
                child
                    .stderr
                    .take()
                    .unwrap_or_else(|| panic!("capture {label} stderr")),
            );
            processes.push(TracerProcess {
                label,
                child,
                diagnostics,
                stdout_diagnostics,
            });
            if subcommand == "conductor" {
                let provisioning = deadline.phase(
                    TRACER_PREREQUISITE_PROVISION_LIMIT,
                    "all-NATS Conductor process provisioning",
                );
                loop {
                    let process = processes.last_mut().expect("spawned all-NATS Conductor");
                    if tracer_output_tail(&process.stdout_diagnostics)
                        .contains("Opening postgres data-plane SQL writer")
                    {
                        break;
                    }
                    if let Some(status) = process
                        .child
                        .try_wait()
                        .unwrap_or_else(|error| panic!("inspect {}: {error}", process.label))
                    {
                        tokio::task::yield_now().await;
                        panic!(
                            "{} exited during provisioning: {status}; stdout={}; stderr={}",
                            process.label,
                            tracer_output_tail(&process.stdout_diagnostics),
                            tracer_stderr_tail(&process.diagnostics)
                        );
                    }
                    if Instant::now() >= provisioning.phase_expires_at {
                        panic!(
                            "all-NATS Conductor provisioning expired: stdout={}; stderr={}",
                            tracer_output_tail(&process.stdout_diagnostics),
                            tracer_stderr_tail(&process.diagnostics)
                        );
                    }
                    match provisioning
                        .run_step(Duration::MAX, stdout_changed.changed())
                        .await
                    {
                        Some(Ok(())) | None => {}
                        Some(Err(_)) => {
                            panic!("all-NATS Conductor stdout closed during provisioning")
                        }
                    }
                }

                let relay_readiness = deadline.phase(
                    TRACER_FORMATION_READINESS_LIMIT,
                    "all-NATS Conductor relay readiness",
                );
                loop {
                    match *relay_connected.borrow() {
                        TracerRelayState::Connected => break,
                        TracerRelayState::Rejected(reason) => {
                            let process = processes.last().expect("spawned all-NATS Conductor");
                            panic!(
                                "all-NATS relay rejected readiness: {reason}; stdout={}; stderr={}",
                                tracer_output_tail(&process.stdout_diagnostics),
                                tracer_stderr_tail(&process.diagnostics)
                            );
                        }
                        TracerRelayState::Pending => {}
                    }
                    let process = processes.last_mut().expect("spawned all-NATS Conductor");
                    if let Some(status) = process
                        .child
                        .try_wait()
                        .unwrap_or_else(|error| panic!("inspect {}: {error}", process.label))
                    {
                        tokio::task::yield_now().await;
                        panic!(
                            "{} exited before relay readiness: {status}; stdout={}; stderr={}",
                            process.label,
                            tracer_output_tail(&process.stdout_diagnostics),
                            tracer_stderr_tail(&process.diagnostics)
                        );
                    }
                    if Instant::now() >= relay_readiness.phase_expires_at {
                        panic!(
                            "all-NATS Conductor relay readiness expired: stdout={}; stderr={}",
                            tracer_output_tail(&process.stdout_diagnostics),
                            tracer_stderr_tail(&process.diagnostics)
                        );
                    }
                    match relay_readiness
                        .run_step(Duration::MAX, relay_connected.changed())
                        .await
                    {
                        Some(Ok(())) | None => {}
                        Some(Err(_)) => {
                            panic!("all-NATS relay notification fixture closed before readiness")
                        }
                    }
                }
            }
        }

        let client = reqwest::Client::builder()
            .timeout(TRACER_LOOPBACK_REQUEST_LIMIT)
            .build()
            .expect("build all-NATS tracer readiness client");
        let readiness = deadline.phase(
            TRACER_FORMATION_READINESS_LIMIT,
            "all-NATS formation readiness",
        );
        let mut last_observation = json!({
            "api_health": "not observed",
            "command_bus_health": "not observed"
        });
        loop {
            for process in &mut processes {
                if let Some(status) = process
                    .child
                    .try_wait()
                    .unwrap_or_else(|error| panic!("inspect {}: {error}", process.label))
                {
                    tokio::task::yield_now().await;
                    panic!(
                        "{} exited before readiness: {status}; stderr={}",
                        process.label,
                        tracer_stderr_tail(&process.diagnostics)
                    );
                }
            }
            if let TracerRelayState::Rejected(reason) = *relay_connected.borrow() {
                let diagnostics = processes
                    .iter()
                    .map(|process| {
                        format!(
                            "{} stderr={}",
                            process.label,
                            tracer_stderr_tail(&process.diagnostics)
                        )
                    })
                    .collect::<Vec<_>>();
                panic!(
                    "all-NATS relay rejected formation readiness: {reason}; \
                     last observation={last_observation}; {}",
                    diagnostics.join("; ")
                );
            }
            if Instant::now() >= readiness.phase_expires_at {
                let diagnostics = processes
                    .iter()
                    .map(|process| {
                        format!(
                            "{} stderr={}",
                            process.label,
                            tracer_stderr_tail(&process.diagnostics)
                        )
                    })
                    .collect::<Vec<_>>();
                panic!(
                    "all-NATS formation readiness expired: last observation={last_observation}; \
                     relay_state={:?}; {}",
                    *relay_connected.borrow(),
                    diagnostics.join("; ")
                );
            }

            let (api_ready, api_observation) = match readiness
                .run_step(TRACER_LOOPBACK_REQUEST_LIMIT, async {
                    match client.get(format!("{endpoint}/health")).send().await {
                        Ok(response) => {
                            let status = response.status();
                            let body = response.text().await.unwrap_or_default();
                            (status == StatusCode::OK, format!("{status}: {body}"))
                        }
                        Err(error) => (false, error.to_string()),
                    }
                })
                .await
            {
                Some(observation) => observation,
                None => (false, "request exceeded 500ms".to_owned()),
            };
            let (command_bus_ready, command_bus_observation) = match readiness
                .run_step(TRACER_LOOPBACK_REQUEST_LIMIT, async {
                    match client.get(format!("{endpoint}/api/health")).send().await {
                        Ok(response) => {
                            let status = response.status();
                            let report = response.json::<Value>().await.ok();
                            let ready = status == StatusCode::OK
                                && report
                                    .as_ref()
                                    .is_some_and(|value| value["conductor"]["status"] == "healthy");
                            (ready, format!("{status}: {report:?}"))
                        }
                        Err(error) => (false, error.to_string()),
                    }
                })
                .await
            {
                Some(observation) => observation,
                None => (false, "request exceeded 500ms".to_owned()),
            };
            last_observation = json!({
                "api_health": api_observation,
                "command_bus_health": command_bus_observation
            });
            if api_ready
                && command_bus_ready
                && matches!(*relay_connected.borrow(), TracerRelayState::Connected)
            {
                break;
            }
            tokio::select! {
                result = relay_connected.changed() => {
                    result.expect("all-NATS relay notification fixture remains available");
                }
                () = tokio::time::sleep(readiness.backoff(Duration::from_millis(50))) => {}
            }
        }
        assert_eq!(
            processes.len(),
            3,
            "MCP must remain a separately launched opt-in process"
        );

        Self {
            processes,
            endpoint,
            workflow_source,
            terminal_workflow_source,
            relay_connected,
            live_subqueries_available,
            nats_client,
            prepared_compaction_scope: Mutex::new(None),
            control_plane,
            _directory: directory,
            _nats: nats,
            _postgres: postgres,
            _minio: minio,
        }
    }
}

fn configure_all_nats_tracer_process(
    command: &mut Command,
    postgres_url: &str,
    nats_url: &str,
    object_storage_url: &str,
    control_endpoint: &str,
) {
    command
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env_remove("TICKR_HOME")
        .env_remove("TICKR_SQL_BACKEND")
        .env_remove("TICKR_SQL_TOPOLOGY")
        .env_remove("TICKR_CONDUCTOR_SQLITE_URL")
        .env_remove("TICKR_CONSOLE_DIST")
        .env("TICKR_CONDUCTOR_POSTGRES_URL", postgres_url)
        .env("TICKR_NATS_URL", nats_url)
        .env("TICKR_TENANT_SLUG", "mcp-all-nats-tracer")
        .env(
            "TICKR_TENANT_ID",
            tickr_proto::TenantId::from_slug("mcp-all-nats-tracer").to_string(),
        )
        .env(
            "TICKR_DSL_PATHS",
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("dsl"),
        )
        .env("TICKR_CTRL_HTTP_URL", control_endpoint)
        .env("TICKR_CTRL_RELAY_URL", control_endpoint)
        .env(
            "TICKR_CONTROL_PLANE_BEARER_TOKEN",
            TRACER_CONTROL_PLANE_TOKEN,
        )
        .env("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true")
        .env("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1")
        .env("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1")
        .env("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2")
        .env("TICKR_LOG_STORAGE_ENDPOINT", object_storage_url)
        .env("TICKR_LOG_STORAGE_BUCKET", "tickr-logs")
        .env("TICKR_LOG_STORAGE_ACCESS_KEY_ID", "minioadmin")
        .env("TICKR_LOG_STORAGE_SECRET_ACCESS_KEY", "minioadmin")
        .env("TICKR_LOG_STORAGE_REGION", "us-east-1")
        .env("TICKR_LOG_BATCH_INTERVAL_MS", "10")
        .env("TICKR_LOG_FLUSH_DEADLINE_MS", "5000")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
}

impl TracerFormationHarness for AllNatsTracerFormation {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn workflow_source(&self) -> &str {
        &self.workflow_source
    }

    fn terminal_workflow_source(&self) -> &str {
        &self.terminal_workflow_source
    }

    fn expected_compaction_source(&self) -> &'static str {
        "all-nats"
    }

    fn expected_compaction_source_reference_prefix(&self) -> &'static str {
        "stream=TICKR_ALL_NATS_V2_COMPACTION_STAGING;"
    }

    fn set_live_subqueries_available(&self, available: bool) {
        self.live_subqueries_available
            .store(available, Ordering::Release);
    }

    async fn prepare_terminal_compaction_scopes(
        &self,
        workflow_instance_id: &str,
        signal_id: &str,
    ) {
        let scope_bucket = async_nats::jetstream::new(self.nats_client.clone())
            .get_key_value(tickr_proto::coord::all_nats::DEFAULT_SCOPE_BUCKET)
            .await
            .expect("open all-NATS tracer ScopeStore bucket");
        let scope = tickr_ctx::nats_scope::NatsScopeStore::new(scope_bucket, "default")
            .expect("open all-NATS tracer ScopeStore");
        for scope_id in [workflow_instance_id, signal_id] {
            scope
                .ensure_scope(scope_id)
                .await
                .expect("prepare all-NATS terminal Compaction scope");
        }
        *self
            .prepared_compaction_scope
            .lock()
            .expect("record prepared all-NATS Compaction scope") = Some(format!(
            "workflow={workflow_instance_id};signal={signal_id}"
        ));
    }

    fn relay_connected(&self) -> bool {
        matches!(*self.relay_connected.borrow(), TracerRelayState::Connected)
    }

    fn diagnostics(&self) -> String {
        let prepared_scope = self
            .prepared_compaction_scope
            .lock()
            .expect("read prepared all-NATS Compaction scope")
            .clone();
        let processes = self
            .processes
            .iter()
            .map(|process| {
                format!(
                    "{} stderr={}",
                    process.label,
                    tracer_stderr_tail(&process.diagnostics)
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!("prepared_compaction_scope={prepared_scope:?}\n{processes}")
    }

    fn assert_alive(&mut self) {
        for process in &mut self.processes {
            assert!(
                process
                    .child
                    .try_wait()
                    .unwrap_or_else(|error| panic!("inspect {}: {error}", process.label))
                    .is_none(),
                "{} stopped with MCP process",
                process.label
            );
        }
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        for process in &mut self.processes {
            process
                .child
                .start_kill()
                .unwrap_or_else(|error| panic!("request {} termination: {error}", process.label));
        }
        let shutdown = deadline.phase(TRACER_SHUTDOWN_LIMIT, "all-NATS shutdown");
        for process in &mut self.processes {
            shutdown
                .run(process.child.wait())
                .await
                .unwrap_or_else(|error| panic!("wait for {}: {error}", process.label));
        }
        self.control_plane.abort();
    }
}

impl Drop for AllNatsTracerFormation {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "all-NATS tracer failure diagnostics:\n{}",
                self.diagnostics()
            );
        }
        for process in &mut self.processes {
            let _ = process.child.start_kill();
        }
        self.control_plane.abort();
    }
}

#[derive(Clone)]
struct AllRedisSentinelRoleMaterial {
    role: CoordinationRole,
    identity: String,
    secret: String,
}

fn all_redis_sentinel_role_name(role: CoordinationRole) -> &'static str {
    match role {
        CoordinationRole::CommandBus => "command-bus",
        CoordinationRole::TaskDispatch => "task-dispatch",
        CoordinationRole::TaskEvents => "task-events",
        CoordinationRole::TaskCancellation => "task-cancellation",
        CoordinationRole::CompactionStaging => "compaction-staging",
        CoordinationRole::LifecycleWork => "lifecycle-work",
        CoordinationRole::LogStaging => "log-staging",
        CoordinationRole::ScopeStore => "scope-store",
        CoordinationRole::ScopeReader => "scope-reader",
        CoordinationRole::IngressIdempotencyStore => "ingress-idempotency-store",
        CoordinationRole::LivenessWatchdog => "liveness-watchdog",
        CoordinationRole::SignalAppliedNotifier => "signal-applied-notifier",
        CoordinationRole::ExecutorFleetStatus => "executor-fleet-status",
        CoordinationRole::EventIngress => "event-ingress",
    }
}

fn all_redis_sentinel_role_material() -> Vec<AllRedisSentinelRoleMaterial> {
    ALL_COORDINATION_ROLES
        .iter()
        .enumerate()
        .map(|(index, role)| AllRedisSentinelRoleMaterial {
            role: *role,
            identity: format!("mcp-all-redis-role-{index}"),
            secret: format!("mcp-all-redis-role-secret-{index}"),
        })
        .collect()
}

fn all_redis_sentinel_candidate(namespace: &str) -> RedisFormationAdmissionCandidate {
    let descriptor = resolve_formation(&FormationSelection::all_redis())
        .expect("resolve explicit all-Redis sentinel formation");
    let role_limits = ALL_COORDINATION_ROLES
        .iter()
        .map(|role| {
            RedisRoleLimits::new(
                *role,
                BTreeMap::from([(
                    ROLE_MEMORY_LIMIT_NAME.to_owned(),
                    calibrated_role_capacity(*role).default_bytes,
                )]),
                BTreeMap::from([(
                    "retention-seconds".to_owned(),
                    TRACER_ALL_REDIS_RETENTION_SECONDS,
                )]),
            )
            .expect("construct all-Redis sentinel role limits")
        })
        .collect();
    RedisFormationAdmissionCandidate::construct(
        &descriptor,
        canonical_redis_operation_manifests()
            .expect("construct all-Redis sentinel operation manifests"),
        RedisNamespaceIdentity::new(namespace).expect("construct all-Redis sentinel namespace"),
        role_limits,
        RedisDurabilityConfiguration::primary_local_aof(TRACER_ALL_REDIS_CAPACITY_BYTES),
    )
    .expect("construct all-Redis sentinel admission candidate")
}

fn all_redis_sentinel_acl_policy(
    candidate: &RedisFormationAdmissionCandidate,
    material: &[AllRedisSentinelRoleMaterial],
) -> String {
    let policy = RedisCanonicalAclPolicy::generate(
        candidate.operation_manifests(),
        candidate.namespace().as_str(),
    )
    .expect("generate all-Redis sentinel ACL policy");
    policy
        .roles()
        .iter()
        .map(|grants| {
            let role_material = material
                .iter()
                .find(|entry| entry.role == grants.role())
                .expect("all-Redis sentinel role material");
            let keys = grants
                .key_patterns()
                .iter()
                .map(|pattern| format!("~{pattern}"))
                .collect::<Vec<_>>()
                .join(" ");
            let channels = grants
                .channel_patterns()
                .iter()
                .map(|pattern| format!("&{pattern}"))
                .collect::<Vec<_>>()
                .join(" ");
            format!(
                "user {} on sanitize-payload >{} resetkeys resetchannels -@all {} {} {}",
                role_material.identity,
                role_material.secret,
                grants.command_rules().join(" "),
                keys,
                channels,
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn all_redis_sentinel_credentials_json(material: &[AllRedisSentinelRoleMaterial]) -> String {
    serde_json::to_string(
        &material
            .iter()
            .map(|entry| {
                json!({
                    "role": all_redis_sentinel_role_name(entry.role),
                    "identity": entry.identity,
                    "secret": entry.secret,
                })
            })
            .collect::<Vec<_>>(),
    )
    .expect("serialize all-Redis sentinel role credentials")
}

async fn run_all_redis_sentinel_command(
    deadline: TracerDeadline,
    phase_limit: Duration,
    description: &'static str,
    mut command: Command,
) -> std::process::Output {
    command.kill_on_drop(true);
    let output = deadline
        .run(phase_limit, description, command.output())
        .await
        .unwrap_or_else(|error| panic!("{description} could not start: {error}"));
    assert!(
        output.status.success(),
        "{description} failed with {}; stdout={}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    output
}

struct AllRedisSentinelTls {
    _directory: tempfile::TempDir,
    path: PathBuf,
    trust_roots: String,
}

impl AllRedisSentinelTls {
    async fn generate(deadline: TracerDeadline) -> Self {
        let directory = tempfile::Builder::new()
            .prefix("mcp-all-redis-tls-")
            .tempdir_in("/tmp")
            .expect("create all-Redis sentinel TLS directory");
        let path = directory.path().to_path_buf();
        let ca_key = path.join("ca.key");
        let ca_cert = path.join("ca.crt");
        let server_key = path.join("server.key");
        let server_request = path.join("server.csr");
        let server_cert = path.join("server.crt");
        let extensions = path.join("server.ext");

        let mut ca = Command::new("openssl");
        ca.args(["req", "-x509", "-newkey", "rsa:2048", "-nodes"])
            .arg("-keyout")
            .arg(&ca_key)
            .arg("-out")
            .arg(&ca_cert)
            .args([
                "-subj",
                "/CN=Tickr all-Redis sentinel CA",
                "-days",
                "1",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
            ]);
        run_all_redis_sentinel_command(
            deadline,
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "all-Redis sentinel CA generation",
            ca,
        )
        .await;

        let mut request = Command::new("openssl");
        request
            .args(["req", "-newkey", "rsa:2048", "-nodes"])
            .arg("-keyout")
            .arg(&server_key)
            .arg("-out")
            .arg(&server_request)
            .args(["-subj", "/CN=localhost"]);
        run_all_redis_sentinel_command(
            deadline,
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "all-Redis sentinel server certificate request",
            request,
        )
        .await;

        fs::write(
            &extensions,
            "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\nkeyUsage=digitalSignature,keyEncipherment\n",
        )
        .expect("write all-Redis sentinel certificate extensions");
        let mut certificate = Command::new("openssl");
        certificate
            .args(["x509", "-req"])
            .arg("-in")
            .arg(&server_request)
            .arg("-CA")
            .arg(&ca_cert)
            .arg("-CAkey")
            .arg(&ca_key)
            .arg("-CAcreateserial")
            .arg("-out")
            .arg(&server_cert)
            .args(["-days", "1", "-sha256", "-extfile"])
            .arg(&extensions);
        run_all_redis_sentinel_command(
            deadline,
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "all-Redis sentinel server certificate generation",
            certificate,
        )
        .await;

        let trust_roots = fs::read_to_string(ca_cert).expect("read all-Redis sentinel trust root");
        Self {
            _directory: directory,
            path,
            trust_roots,
        }
    }
}

struct AllRedisSentinelRedis {
    name: Option<String>,
    port: u16,
    descriptor_json: String,
}

impl AllRedisSentinelRedis {
    async fn start(deadline: TracerDeadline, tls: &AllRedisSentinelTls, role_policy: &str) -> Self {
        let suffix = uuid::Uuid::new_v4();
        let name = format!("tickr-mcp-all-redis-{suffix}");
        let config_name = format!("redis-{suffix}.conf");
        fs::write(
            tls.path.join(&config_name),
            format!(
                "port 0\n\
                 tls-port 6379\n\
                 tls-cert-file /tls/server.crt\n\
                 tls-key-file /tls/server.key\n\
                 tls-ca-cert-file /tls/ca.crt\n\
                 tls-auth-clients no\n\
                 protected-mode no\n\
                 requirepass {TRACER_ALL_REDIS_ADMIN_PASSWORD}\n\
                 appendonly yes\n\
                 appendfsync always\n\
                 maxmemory {TRACER_ALL_REDIS_CAPACITY_BYTES}\n\
                 maxmemory-policy noeviction\n\
                 {role_policy}\n"
            ),
        )
        .expect("write all-Redis sentinel Redis configuration");
        let mount = format!("{}:/tls:ro", tls.path.display());
        let mut start = Command::new("docker");
        start
            .args([
                "run",
                "--detach",
                "--name",
                &name,
                "--publish",
                "127.0.0.1::6379",
                "--volume",
                &mount,
                TRACER_ALL_REDIS_IMAGE,
                "redis-server",
            ])
            .arg(format!("/tls/{config_name}"));
        run_all_redis_sentinel_command(
            deadline,
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "isolated all-Redis sentinel provisioning",
            start,
        )
        .await;

        let mut port_command = Command::new("docker");
        port_command.args(["port", &name, "6379/tcp"]);
        let port_output = run_all_redis_sentinel_command(
            deadline,
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "all-Redis sentinel port discovery",
            port_command,
        )
        .await;
        let binding =
            String::from_utf8(port_output.stdout).expect("Docker port output must be UTF-8");
        let port = binding
            .trim()
            .rsplit_once(':')
            .and_then(|(_, value)| value.parse().ok())
            .expect("Docker must return all-Redis sentinel TCP port");
        let descriptor_json = json!({
            "topology": "direct",
            "endpoints": [{
                "url": format!("rediss://localhost:{port}/"),
                "username": "default",
                "password": TRACER_ALL_REDIS_ADMIN_PASSWORD,
            }],
            "trust_roots_pem": tls.trust_roots,
        })
        .to_string();
        let process = Self {
            name: Some(name),
            port,
            descriptor_json,
        };
        let readiness = deadline.phase(
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "isolated all-Redis sentinel readiness",
        );
        let mut last_error = "not attempted".to_owned();
        loop {
            if Instant::now() >= readiness.phase_expires_at {
                panic!("isolated all-Redis sentinel did not become ready: {last_error}");
            }
            match readiness
                .run_step(
                    Duration::from_millis(500),
                    all_redis_sentinel_admin_connection(&process, tls),
                )
                .await
            {
                Some(Ok(_)) => break,
                Some(Err(error)) => last_error = error.to_string(),
                None => last_error = "Redis connection attempt exceeded 500ms".to_owned(),
            }
            tokio::time::sleep(readiness.backoff(Duration::from_millis(50))).await;
        }
        process
    }

    async fn refresh_port(&mut self, readiness: TracerPhaseDeadline) {
        let name = self.name.as_deref().expect("running all-Redis container");
        let port_output = readiness
            .run(
                Command::new("docker")
                    .args(["port", name, "6379/tcp"])
                    .output(),
            )
            .await
            .expect("discover restarted all-Redis port");
        assert!(
            port_output.status.success(),
            "discover restarted all-Redis port failed: {}",
            String::from_utf8_lossy(&port_output.stderr)
        );
        let binding =
            String::from_utf8(port_output.stdout).expect("Docker port output must be UTF-8");
        self.port = binding
            .trim()
            .rsplit_once(':')
            .and_then(|(_, value)| value.parse().ok())
            .expect("Docker must return restarted all-Redis TCP port");
        let mut descriptor: Value = serde_json::from_str(&self.descriptor_json)
            .expect("decode all-Redis connection descriptor");
        descriptor["endpoints"][0]["url"] =
            Value::String(format!("rediss://localhost:{}/", self.port));
        self.descriptor_json =
            serde_json::to_string(&descriptor).expect("encode all-Redis connection descriptor");
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        let Some(name) = self.name.take() else {
            return;
        };
        let mut remove = Command::new("docker");
        remove.args(["rm", "--force", &name]);
        run_all_redis_sentinel_command(
            deadline,
            TRACER_SHUTDOWN_LIMIT,
            "all-Redis sentinel Redis teardown",
            remove,
        )
        .await;
    }
}

impl Drop for AllRedisSentinelRedis {
    fn drop(&mut self) {
        if let Some(name) = self.name.take() {
            let _ = std::process::Command::new("docker")
                .args(["rm", "--force", &name])
                .output();
        }
    }
}

async fn all_redis_sentinel_admin_connection(
    process: &AllRedisSentinelRedis,
    tls: &AllRedisSentinelTls,
) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let connection_info = format!(
        "rediss://default:{TRACER_ALL_REDIS_ADMIN_PASSWORD}@localhost:{}/",
        process.port
    )
    .parse::<redis::ConnectionInfo>()
    .expect("parse all-Redis sentinel administrator connection");
    let client = redis::Client::build_with_tls(
        connection_info,
        redis::TlsCertificates {
            client_tls: None,
            root_cert: Some(tls.trust_roots.as_bytes().to_vec()),
        },
    )
    .expect("build all-Redis sentinel administrator client");
    client.get_multiplexed_tokio_connection().await
}

async fn await_all_redis_server_ready(
    process: &AllRedisSentinelRedis,
    tls: &AllRedisSentinelTls,
    readiness: TracerPhaseDeadline,
) {
    let mut last_error = "not attempted".to_owned();
    loop {
        if Instant::now() >= readiness.phase_expires_at {
            let docker_logs = process
                .name
                .as_deref()
                .and_then(|name| {
                    std::process::Command::new("docker")
                        .args(["logs", name])
                        .output()
                        .ok()
                })
                .map(|output| {
                    format!(
                        "stdout={}; stderr={}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    )
                })
                .unwrap_or_else(|| "docker logs unavailable".to_owned());
            panic!("restarted all-Redis server did not become ready: {last_error}; {docker_logs}");
        }
        let attempt = async {
            let mut connection = all_redis_sentinel_admin_connection(process, tls).await?;
            redis::cmd("PING")
                .query_async::<String>(&mut connection)
                .await?;
            Ok::<(), redis::RedisError>(())
        };
        match readiness
            .run_step(Duration::from_millis(500), attempt)
            .await
        {
            Some(Ok(())) => return,
            Some(Err(error)) => last_error = error.to_string(),
            None => last_error = "Redis PING attempt exceeded 500ms".to_owned(),
        }
        tokio::time::sleep(readiness.backoff(Duration::from_millis(50))).await;
    }
}

struct NatsFailOnConnectRecorder {
    endpoint: String,
    connections: Arc<AtomicU64>,
    shutdown: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl NatsFailOnConnectRecorder {
    async fn bind(deadline: TracerDeadline) -> Self {
        let listener = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "fail-on-connect NATS recorder bind",
                TcpListener::bind(("127.0.0.1", 0)),
            )
            .await
            .expect("bind fail-on-connect NATS recorder");
        let endpoint = format!(
            "nats://{}",
            listener
                .local_addr()
                .expect("fail-on-connect NATS recorder address")
        );
        let connections = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&connections);
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = task_shutdown.cancelled() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                observed.fetch_add(1, Ordering::AcqRel);
                                drop(stream);
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });
        Self {
            endpoint,
            connections,
            shutdown,
            task: Some(task),
        }
    }

    fn connection_count(&self) -> u64 {
        self.connections.load(Ordering::Acquire)
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            deadline
                .run(
                    TRACER_SHUTDOWN_LIMIT,
                    "fail-on-connect NATS recorder teardown",
                    task,
                )
                .await
                .expect("join fail-on-connect NATS recorder");
        }
    }
}

impl Drop for NatsFailOnConnectRecorder {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn configure_all_redis_sentinel_process(
    command: &mut Command,
    subcommand: &'static str,
    home: &std::path::Path,
    config_home: &std::path::Path,
    data_home: &std::path::Path,
    postgres_url: &str,
    redis: &AllRedisSentinelRedis,
    redis_namespace: &str,
    redis_credentials: &str,
    nats_recorder_endpoint: &str,
    control_endpoint: &str,
    object_storage_url: &str,
) {
    command
        .args(["--formation", "all-redis", subcommand])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", config_home)
        .env("XDG_DATA_HOME", data_home)
        .env_remove("TICKR_HOME")
        .env_remove("TICKR_SQL_BACKEND")
        .env_remove("TICKR_SQL_TOPOLOGY")
        .env_remove("TICKR_CONDUCTOR_SQLITE_URL")
        .env_remove("TICKR_CONSOLE_DIST")
        .env("TICKR_FORMATION_PROFILE", "all-redis")
        .env_remove("NATS_URL")
        .env_remove("NATS_CREDS")
        .env_remove("NATS_NKEY")
        .env_remove("TICKR_TEST_INGRESS_NATS_URL")
        .env_remove("TICKR_TEST_COMPACTION_NATS_URL")
        .env_remove("TICKR_PARITY_NATS_URL")
        .env("TICKR_NATS_URL", nats_recorder_endpoint)
        .env("TICKR_CONDUCTOR_POSTGRES_URL", postgres_url)
        .env("TICKR_REDIS_CONNECTION_DESCRIPTOR", &redis.descriptor_json)
        .env("TICKR_REDIS_NAMESPACE", redis_namespace)
        .env(
            "TICKR_REDIS_CAPACITY_BYTES",
            TRACER_ALL_REDIS_CAPACITY_BYTES.to_string(),
        )
        .env("TICKR_REDIS_ROLE_CREDENTIALS", redis_credentials)
        .env("TICKR_TENANT_SLUG", TRACER_ALL_REDIS_TENANT_SLUG)
        .env(
            "TICKR_TENANT_ID",
            tickr_proto::TenantId::from_slug(TRACER_ALL_REDIS_TENANT_SLUG).to_string(),
        )
        .env(
            "TICKR_DSL_PATHS",
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("dsl"),
        )
        .env("TICKR_CTRL_HTTP_URL", control_endpoint)
        .env("TICKR_CTRL_RELAY_URL", control_endpoint)
        .env(
            "TICKR_CONTROL_PLANE_BEARER_TOKEN",
            TRACER_CONTROL_PLANE_TOKEN,
        )
        .env("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true")
        .env("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "1")
        .env("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "1")
        .env("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "2")
        .env("TICKR_LOG_STORAGE_ENDPOINT", object_storage_url)
        .env("TICKR_LOG_STORAGE_BUCKET", "tickr-logs")
        .env("TICKR_LOG_STORAGE_ACCESS_KEY_ID", "minioadmin")
        .env("TICKR_LOG_STORAGE_SECRET_ACCESS_KEY", "minioadmin")
        .env("TICKR_LOG_STORAGE_REGION", "us-east-1")
        .env("TICKR_LOG_BATCH_INTERVAL_MS", "10")
        .env("TICKR_LOG_FLUSH_DEADLINE_MS", "5000")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
}

fn assert_all_redis_sentinel_processes_alive(processes: &mut [TracerProcess]) {
    for process in processes {
        assert!(
            process
                .child
                .try_wait()
                .unwrap_or_else(|error| panic!("inspect {}: {error}", process.label))
                .is_none(),
            "{} exited before all-Redis sentinel completion; stdout={}; stderr={}",
            process.label,
            tracer_output_tail(&process.stdout_diagnostics),
            tracer_stderr_tail(&process.diagnostics),
        );
    }
}

fn all_redis_sentinel_diagnostics(processes: &[TracerProcess]) -> String {
    processes
        .iter()
        .map(|process| {
            format!(
                "{} stdout={}; stderr={}",
                process.label,
                tracer_output_tail(&process.stdout_diagnostics),
                tracer_stderr_tail(&process.diagnostics),
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn assert_all_redis_conductor_readiness_marker(marker: &Value) {
    assert_eq!(marker["event"], "conductor_readiness");
    assert_eq!(marker["formation"], "all-redis");
    assert!(
        marker["capability_generation"].as_u64().is_some(),
        "all-Redis Conductor readiness must expose capability generation"
    );
    let observed_roles = marker["admitted_roles"]
        .as_array()
        .expect("all-Redis Conductor readiness admitted roles");
    let descriptor = resolve_formation(&FormationSelection::all_redis())
        .expect("resolve expected all-Redis readiness descriptor");
    assert_eq!(observed_roles.len(), ALL_COORDINATION_ROLES.len());
    assert_eq!(observed_roles.len(), descriptor.roles.iter().count());
    for ((observed, role), resolved) in observed_roles
        .iter()
        .zip(ALL_COORDINATION_ROLES)
        .zip(descriptor.roles.iter())
    {
        assert_eq!(observed["role"], all_redis_sentinel_role_name(role));
        assert_eq!(observed["protocol"], resolved.protocol.name);
        assert_eq!(observed["version"], resolved.protocol.version);
    }
}

async fn await_all_redis_conductor_readiness(
    processes: &mut [TracerProcess],
    conductor_stdout_changed: &mut watch::Receiver<u64>,
    readiness: TracerPhaseDeadline,
    after_generation: Option<u64>,
) -> u64 {
    loop {
        assert_all_redis_sentinel_processes_alive(processes);
        let conductor = processes
            .iter()
            .find(|process| process.label == "all-Redis Conductor")
            .expect("all-Redis Conductor process");
        let output = tracer_output_tail(&conductor.stdout_diagnostics);
        if let Some(marker) = output.lines().find_map(|line| {
            serde_json::from_str::<Value>(line).ok().filter(|value| {
                value["event"] == "conductor_readiness"
                    && value["capability_generation"]
                        .as_u64()
                        .is_some_and(|generation| {
                            after_generation.is_none_or(|previous| generation > previous)
                        })
            })
        }) {
            assert_all_redis_conductor_readiness_marker(&marker);
            return marker["capability_generation"]
                .as_u64()
                .expect("validated all-Redis capability generation");
        }
        if Instant::now() >= readiness.phase_expires_at {
            panic!(
                "structured all-Redis Conductor readiness expired; {}",
                all_redis_sentinel_diagnostics(processes)
            );
        }
        match readiness
            .run_step(
                Duration::from_millis(100),
                conductor_stdout_changed.changed(),
            )
            .await
        {
            Some(Ok(())) | None => {}
            Some(Err(_)) => panic!(
                "all-Redis Conductor stdout closed before readiness; {}",
                all_redis_sentinel_diagnostics(processes)
            ),
        }
    }
}

async fn await_all_redis_api_health_status(
    processes: &mut [TracerProcess],
    endpoint: &str,
    expected_status: StatusCode,
    readiness: TracerPhaseDeadline,
) {
    let client = reqwest::Client::builder()
        .timeout(TRACER_LOOPBACK_REQUEST_LIMIT)
        .build()
        .expect("build all-Redis health client");
    let mut last_observation = "not observed".to_owned();
    loop {
        assert_all_redis_sentinel_processes_alive(processes);
        if Instant::now() >= readiness.phase_expires_at {
            panic!(
                "all-Redis API health expired awaiting {expected_status}: {last_observation}; {}",
                all_redis_sentinel_diagnostics(processes)
            );
        }
        match readiness
            .run_step(
                TRACER_LOOPBACK_REQUEST_LIMIT,
                client.get(format!("{endpoint}/health")).send(),
            )
            .await
        {
            Some(Ok(response)) if response.status() == expected_status => return,
            Some(Ok(response)) => last_observation = response.status().to_string(),
            Some(Err(error)) => last_observation = error.to_string(),
            None => last_observation = "health request exceeded 500ms".to_owned(),
        }
        tokio::time::sleep(readiness.backoff(Duration::from_millis(50))).await;
    }
}

async fn await_all_redis_api_health(
    processes: &mut [TracerProcess],
    endpoint: &str,
    deadline: TracerDeadline,
) {
    await_all_redis_api_health_status(
        processes,
        endpoint,
        StatusCode::OK,
        deadline.phase(TRACER_FORMATION_READINESS_LIMIT, "all-Redis API health"),
    )
    .await;
}

async fn spawn_all_redis_tracer_process(
    mut command: Command,
    label: &'static str,
    readiness: TracerPhaseDeadline,
) -> (TracerProcess, watch::Receiver<u64>) {
    let mut child = readiness
        .run(async { command.spawn() })
        .await
        .unwrap_or_else(|error| panic!("launch {label}: {error}"));
    let (stdout_diagnostics, stdout_changed) = capture_tracer_stdout(
        child
            .stdout
            .take()
            .unwrap_or_else(|| panic!("capture {label} stdout")),
    );
    let diagnostics = capture_tracer_stderr(
        child
            .stderr
            .take()
            .unwrap_or_else(|| panic!("capture {label} stderr")),
    );
    (
        TracerProcess {
            label,
            child,
            diagnostics,
            stdout_diagnostics,
        },
        stdout_changed,
    )
}

async fn await_all_redis_relay_readiness(
    processes: &mut [TracerProcess],
    relay_connected: &mut watch::Receiver<TracerRelayState>,
    readiness: TracerPhaseDeadline,
) {
    loop {
        match *relay_connected.borrow() {
            TracerRelayState::Connected => return,
            TracerRelayState::Rejected(reason) => {
                panic!(
                    "all-Redis relay rejected readiness: {reason}; {}",
                    all_redis_sentinel_diagnostics(processes)
                );
            }
            TracerRelayState::Pending => {}
        }
        assert_all_redis_sentinel_processes_alive(processes);
        if Instant::now() >= readiness.phase_expires_at {
            panic!(
                "all-Redis relay readiness expired; {}",
                all_redis_sentinel_diagnostics(processes)
            );
        }
        match readiness
            .run_step(Duration::from_millis(100), relay_connected.changed())
            .await
        {
            Some(Ok(())) | None => {}
            Some(Err(_)) => panic!(
                "all-Redis relay readiness channel closed; {}",
                all_redis_sentinel_diagnostics(processes)
            ),
        }
    }
}

struct AllRedisNoNatsSentinel {
    processes: Vec<TracerProcess>,
    endpoint: String,
    workflow_source: String,
    terminal_workflow_source: String,
    live_subqueries_available: Arc<AtomicBool>,
    relay_connected_tx: watch::Sender<TracerRelayState>,
    relay_connected: watch::Receiver<TracerRelayState>,
    home: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
    postgres_url: String,
    redis_namespace: String,
    redis_credentials: String,
    control_endpoint: String,
    object_storage_url: String,
    nats_recorder: NatsFailOnConnectRecorder,
    control_plane: Option<JoinHandle<()>>,
    redis: Option<AllRedisSentinelRedis>,
    postgres: Option<ContainerAsync<Postgres>>,
    minio: Option<ContainerAsync<MinIO>>,
    _tls: AllRedisSentinelTls,
    _directory: tempfile::TempDir,
}

impl AllRedisNoNatsSentinel {
    async fn spawn(deadline: TracerDeadline) -> Self {
        let nickel = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis Nickel prerequisite",
                Command::new("nickel").arg("--version").output(),
            )
            .await
            .expect("run all-Redis Nickel prerequisite check");
        assert!(
            nickel.status.success(),
            "all-Redis MCP tracer requires working nickel executable: {}",
            String::from_utf8_lossy(&nickel.stderr)
        );
        let workload = tracer_workload_fixture(deadline).await;

        let directory = tempfile::Builder::new()
            .prefix("mcp-all-redis-sentinel-")
            .tempdir_in("/tmp")
            .expect("create all-Redis sentinel directory");
        let home = directory.path().join("home");
        let config_home = directory.path().join("config");
        let data_home = directory.path().join("data");
        fs::create_dir_all(&home).expect("create all-Redis sentinel HOME");
        fs::create_dir_all(&config_home).expect("create all-Redis sentinel config home");
        fs::create_dir_all(&data_home).expect("create all-Redis sentinel data home");

        let tls = AllRedisSentinelTls::generate(deadline).await;
        let namespace = format!("mcp-all-redis-{}", uuid::Uuid::new_v4());
        let candidate = all_redis_sentinel_candidate(&namespace);
        let role_material = all_redis_sentinel_role_material();
        let role_policy = all_redis_sentinel_acl_policy(&candidate, &role_material);
        let redis = AllRedisSentinelRedis::start(deadline, &tls, &role_policy).await;
        let redis_credentials = all_redis_sentinel_credentials_json(&role_material);

        let postgres = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "isolated all-Redis sentinel Postgres provisioning",
                Postgres::default().with_tag("16-alpine").start(),
            )
            .await
            .unwrap_or_else(|error| {
                panic!("isolated all-Redis sentinel Postgres unavailable: {error}")
            });
        let postgres_port = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis sentinel Postgres port discovery",
                postgres.get_host_port_ipv4(5432),
            )
            .await
            .expect("map all-Redis sentinel Postgres port");
        let postgres_url =
            format!("postgres://postgres:postgres@127.0.0.1:{postgres_port}/postgres");

        let minio = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "isolated all-Redis MinIO provisioning",
                MinIO::default().start(),
            )
            .await
            .unwrap_or_else(|error| panic!("isolated all-Redis MinIO unavailable: {error}"));
        let mut create_bucket = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis MinIO bucket provisioning",
                minio.exec(ExecCommand::new(["mkdir", "-p", "/data/tickr-logs"])),
            )
            .await
            .expect("provision all-Redis MinIO bucket");
        let create_bucket_stdout = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis MinIO bucket stdout",
                create_bucket.stdout_to_vec(),
            )
            .await
            .expect("read all-Redis MinIO bucket provisioning output");
        let create_bucket_exit = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis MinIO bucket completion",
                create_bucket.exit_code(),
            )
            .await
            .expect("read all-Redis MinIO bucket provisioning exit");
        assert_eq!(
            create_bucket_exit,
            Some(0),
            "all-Redis MinIO bucket provisioning failed: {}",
            String::from_utf8_lossy(&create_bucket_stdout)
        );
        let minio_port = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis MinIO endpoint resolution",
                minio.get_host_port_ipv4(9000),
            )
            .await
            .expect("map all-Redis MinIO port");
        let object_storage_url = format!("http://127.0.0.1:{minio_port}");

        let mut migration = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        migration
            .args(["migrate", "--formation", "distributed"])
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", &config_home)
            .env("XDG_DATA_HOME", &data_home)
            .env("TICKR_CONDUCTOR_POSTGRES_URL", &postgres_url);
        run_all_redis_sentinel_command(
            deadline,
            TRACER_SETUP_MIGRATION_LIMIT,
            "all-Redis sentinel Postgres migration",
            migration,
        )
        .await;
        deadline
            .run(
                TRACER_SETUP_MIGRATION_LIMIT,
                "controlled all-Redis Compaction quarantine staging",
                stage_all_redis_compaction_quarantine_fixture(&postgres_url),
            )
            .await;

        let workflow_source = tracer_workflow_source(&workload.root);
        let terminal_workflow_source = tracer_terminal_workflow_source(&workload.root);
        let nats_recorder = NatsFailOnConnectRecorder::bind(deadline).await;
        let (relay_connected_tx, relay_connected) = watch::channel(TracerRelayState::Pending);
        let live_subqueries_available = Arc::new(AtomicBool::new(true));
        let control_state = Arc::new(TracerControlState {
            connected: relay_connected_tx.clone(),
            live_subqueries_available: live_subqueries_available.clone(),
            model: Mutex::new(TracerControlModel::default()),
        });
        let control_listener = deadline
            .run(
                TRACER_PREREQUISITE_PROVISION_LIMIT,
                "all-Redis sentinel Control-plane fixture bind",
                TcpListener::bind(("127.0.0.1", 0)),
            )
            .await
            .expect("bind all-Redis sentinel Control-plane fixture");
        let control_address = control_listener
            .local_addr()
            .expect("all-Redis sentinel Control-plane address");
        let control_endpoint = format!("http://{control_address}");
        let control_router = Router::new()
            .route(
                "/tickr.ConductorRelayService/StreamConductorRelay",
                post(accept_tracer_relay),
            )
            .route(
                "/api/internal/dispatched-gates",
                get(|| async { Json(Vec::<Value>::new()) }),
            )
            .route("/api/internal/events", get(tracer_control_plane_events))
            .route(
                "/api/internal/event-entity-contexts",
                post(tracer_control_plane_event_entity_contexts),
            )
            .route(
                "/api/workflows/instances",
                get(tracer_control_plane_instances),
            )
            .route(
                "/api/workflows/{workflow_id}/instances",
                get(tracer_control_plane_instances),
            )
            .route(
                "/api/workflows/instances/{instance_id}/tasks",
                get(tracer_control_plane_tasks),
            )
            .route(
                "/api/workflows/instances/{instance_id}",
                get(tracer_control_plane_detail),
            )
            .fallback(reject_tracer_control_plane_request)
            .with_state(control_state);
        let control_plane = tokio::spawn(async move {
            axum::serve(control_listener, control_router)
                .await
                .expect("serve all-Redis sentinel Control-plane fixture");
        });

        let port_probe =
            std::net::TcpListener::bind("127.0.0.1:0").expect("reserve all-Redis API port");
        let api_address = port_probe
            .local_addr()
            .expect("all-Redis sentinel API address");
        drop(port_probe);
        let endpoint = format!("http://{api_address}");
        let mut processes = Vec::with_capacity(3);
        for (label, subcommand) in [
            ("all-Redis Conductor", "conductor"),
            ("all-Redis API component", "api"),
            ("all-Redis Executor", "executor"),
        ] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
            configure_all_redis_sentinel_process(
                &mut command,
                subcommand,
                &home,
                &config_home,
                &data_home,
                &postgres_url,
                &redis,
                &namespace,
                &redis_credentials,
                &nats_recorder.endpoint,
                &control_endpoint,
                &object_storage_url,
            );
            if subcommand == "api" {
                command.env("TICKR_API_BIND_ADDR", api_address.to_string());
            }
            let child_readiness =
                deadline.phase(TRACER_FORMATION_READINESS_LIMIT, "all-Redis child spawn");
            let (process, mut stdout_changed) =
                spawn_all_redis_tracer_process(command, label, child_readiness).await;
            processes.push(process);
            if subcommand == "conductor" {
                let _ = await_all_redis_conductor_readiness(
                    &mut processes,
                    &mut stdout_changed,
                    deadline.phase(
                        TRACER_FORMATION_READINESS_LIMIT,
                        "structured all-Redis Conductor readiness",
                    ),
                    None,
                )
                .await;
            }
        }

        let launched_containers = ["postgres", "redis", "minio"];
        assert_eq!(launched_containers.len(), 3);
        assert!(!launched_containers.contains(&"nats"));
        assert_eq!(
            processes
                .iter()
                .map(|process| process.label)
                .collect::<Vec<_>>(),
            [
                "all-Redis Conductor",
                "all-Redis API component",
                "all-Redis Executor"
            ],
            "all-Redis tracer fixture must launch no NATS child process"
        );
        let mut relay_connected_for_readiness = relay_connected.clone();
        await_all_redis_relay_readiness(
            &mut processes,
            &mut relay_connected_for_readiness,
            deadline.phase(
                TRACER_FORMATION_READINESS_LIMIT,
                "all-Redis Conductor relay readiness",
            ),
        )
        .await;
        await_all_redis_api_health(&mut processes, &endpoint, deadline).await;

        Self {
            processes,
            endpoint,
            workflow_source,
            terminal_workflow_source,
            live_subqueries_available,
            relay_connected_tx,
            relay_connected,
            home,
            config_home,
            data_home,
            postgres_url,
            redis_namespace: namespace,
            redis_credentials,
            control_endpoint,
            object_storage_url,
            nats_recorder,
            control_plane: Some(control_plane),
            redis: Some(redis),
            postgres: Some(postgres),
            minio: Some(minio),
            _tls: tls,
            _directory: directory,
        }
    }

    fn assert_alive(&mut self) {
        assert_all_redis_sentinel_processes_alive(&mut self.processes);
    }

    fn nats_connection_count(&self) -> u64 {
        self.nats_recorder.connection_count()
    }

    async fn restart_recovery(&mut self, deadline: TracerDeadline) {
        let recovery = deadline.phase(
            TRACER_RESTART_READINESS_LIMIT,
            "all-Redis Redis and Conductor restart recovery",
        );
        let redis_name = self
            .redis
            .as_ref()
            .and_then(|redis| redis.name.as_deref())
            .expect("running all-Redis container")
            .to_owned();
        let stop = recovery
            .run(
                Command::new("docker")
                    .args(["stop", "--time", "1", &redis_name])
                    .output(),
            )
            .await
            .expect("stop all-Redis container for recovery");
        assert!(
            stop.status.success(),
            "stop all-Redis container for recovery failed: {}",
            String::from_utf8_lossy(&stop.stderr)
        );
        await_all_redis_api_health_status(
            &mut self.processes,
            &self.endpoint,
            StatusCode::SERVICE_UNAVAILABLE,
            recovery,
        )
        .await;

        let mut stopped_processes = std::mem::take(&mut self.processes);
        for process in &mut stopped_processes {
            process
                .child
                .start_kill()
                .unwrap_or_else(|error| panic!("request {} restart: {error}", process.label));
        }
        for process in &mut stopped_processes {
            recovery
                .run(process.child.wait())
                .await
                .unwrap_or_else(|error| panic!("wait for stopped {}: {error}", process.label));
        }
        self.relay_connected_tx
            .send_replace(TracerRelayState::Pending);
        let start = recovery
            .run(Command::new("docker").args(["start", &redis_name]).output())
            .await
            .expect("restart durable all-Redis container");
        assert!(
            start.status.success(),
            "restart durable all-Redis container failed: {}",
            String::from_utf8_lossy(&start.stderr)
        );
        self.redis
            .as_mut()
            .expect("running all-Redis container")
            .refresh_port(recovery)
            .await;
        await_all_redis_server_ready(
            self.redis.as_ref().expect("running all-Redis container"),
            &self._tls,
            recovery,
        )
        .await;

        let api_bind = self
            .endpoint
            .strip_prefix("http://")
            .expect("loopback all-Redis API endpoint")
            .to_owned();
        for (label, subcommand) in [
            ("all-Redis Conductor", "conductor"),
            ("all-Redis API component", "api"),
            ("all-Redis Executor", "executor"),
        ] {
            let redis = self.redis.as_ref().expect("running all-Redis container");
            let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
            configure_all_redis_sentinel_process(
                &mut command,
                subcommand,
                &self.home,
                &self.config_home,
                &self.data_home,
                &self.postgres_url,
                redis,
                &self.redis_namespace,
                &self.redis_credentials,
                &self.nats_recorder.endpoint,
                &self.control_endpoint,
                &self.object_storage_url,
            );
            if subcommand == "api" {
                command.env("TICKR_API_BIND_ADDR", &api_bind);
            }
            let (process, mut stdout_changed) =
                spawn_all_redis_tracer_process(command, label, recovery).await;
            self.processes.push(process);
            if subcommand == "conductor" {
                let _ = await_all_redis_conductor_readiness(
                    &mut self.processes,
                    &mut stdout_changed,
                    recovery,
                    None,
                )
                .await;
            }
        }
        await_all_redis_relay_readiness(&mut self.processes, &mut self.relay_connected, recovery)
            .await;
        await_all_redis_api_health_status(
            &mut self.processes,
            &self.endpoint,
            StatusCode::OK,
            recovery,
        )
        .await;
        assert_eq!(
            self.nats_connection_count(),
            0,
            "all-Redis restart recovery must make zero NATS connections"
        );
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        for process in &mut self.processes {
            process
                .child
                .start_kill()
                .unwrap_or_else(|error| panic!("request {} termination: {error}", process.label));
        }
        let shutdown = deadline.phase(TRACER_SHUTDOWN_LIMIT, "all-Redis child shutdown");
        for process in &mut self.processes {
            shutdown
                .run(process.child.wait())
                .await
                .unwrap_or_else(|error| panic!("wait for {}: {error}", process.label));
        }
        if let Some(control_plane) = self.control_plane.take() {
            control_plane.abort();
            let _ = shutdown.run(control_plane).await;
        }
        assert_eq!(
            self.nats_recorder.connection_count(),
            0,
            "all-Redis children must make zero NATS connections"
        );
        self.nats_recorder.finish(deadline).await;
        if let Some(postgres) = self.postgres.take() {
            deadline
                .run(
                    TRACER_SHUTDOWN_LIMIT,
                    "all-Redis sentinel Postgres teardown",
                    postgres.stop(),
                )
                .await
                .expect("stop all-Redis sentinel Postgres");
        }
        if let Some(minio) = self.minio.take() {
            deadline
                .run(
                    TRACER_SHUTDOWN_LIMIT,
                    "all-Redis MinIO teardown",
                    minio.stop(),
                )
                .await
                .expect("stop all-Redis MinIO");
        }
        if let Some(mut redis) = self.redis.take() {
            redis.finish(deadline).await;
        }
    }
}

impl TracerFormationHarness for AllRedisNoNatsSentinel {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn workflow_source(&self) -> &str {
        &self.workflow_source
    }

    fn terminal_workflow_source(&self) -> &str {
        &self.terminal_workflow_source
    }

    fn expected_compaction_source(&self) -> &'static str {
        "all-redis"
    }

    fn expected_compaction_source_reference_prefix(&self) -> &'static str {
        "stream_id="
    }

    fn set_live_subqueries_available(&self, available: bool) {
        self.live_subqueries_available
            .store(available, Ordering::Release);
    }

    fn relay_connected(&self) -> bool {
        matches!(*self.relay_connected.borrow(), TracerRelayState::Connected)
    }

    fn diagnostics(&self) -> String {
        all_redis_sentinel_diagnostics(&self.processes)
    }

    fn assert_alive(&mut self) {
        AllRedisNoNatsSentinel::assert_alive(self);
    }

    async fn restart_recovery(&mut self, deadline: TracerDeadline) {
        AllRedisNoNatsSentinel::restart_recovery(self, deadline).await;
    }

    async fn finish(&mut self, deadline: TracerDeadline) {
        AllRedisNoNatsSentinel::finish(self, deadline).await;
    }
}

impl Drop for AllRedisNoNatsSentinel {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "all-Redis no-NATS tracer failure diagnostics:\n{}",
                all_redis_sentinel_diagnostics(&self.processes)
            );
        }
        for process in &mut self.processes {
            let _ = process.child.start_kill();
        }
        if let Some(control_plane) = self.control_plane.take() {
            control_plane.abort();
        }
    }
}

fn tracer_workload_flake() -> &'static str {
    r#"{
  description = "MCP live tracer workloads";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  outputs = { nixpkgs, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      forEachSystem = f: builtins.listToAttrs (map (system: {
        name = system;
        value = f system;
      }) systems);
    in {
      packages = forEachSystem (system:
        let pkgs = import nixpkgs { inherit system; };
        in {
          emit = pkgs.writeShellApplication {
            name = "mcp-tracer-emit";
            text = ''
              printf 'mcp-tracer:first\nmcp-tracer:second\n'
            '';
          };
          wait = pkgs.writeShellApplication {
            name = "mcp-tracer-wait";
            text = ''
              printf 'mcp-tracer:waiting\n'
              sleep 300
            '';
          };
        });
    };
}"#
}

fn tracer_workflow_source(workloads: &std::path::Path) -> String {
    let canonical_workloads =
        std::fs::canonicalize(workloads).expect("canonicalize tracer workload path");
    let flake = canonical_workloads
        .to_str()
        .expect("tracer workload path must be UTF-8");
    format!(
        r#"let {{ mkTask, mkTaskGroup, mkWorkflow, chain, .. }} = import "lib.ncl" in
let emit = mkTask {{
  name = "emit-known-log",
  args = [],
  nix_expression_path = "path:{flake}#emit",
  outputs = [],
}} in
let wait = mkTask {{
  name = "wait-for-cancel",
  args = [],
  nix_expression_path = "path:{flake}#wait",
  outputs = [],
}} in
mkWorkflow {{
  slug = "mcp-live-tracer",
  name = "mcp-live-tracer",
  args = [],
  outputs = [],
  tasks = [
    mkTaskGroup {{
      name = "tracer",
      args = [],
      outputs = [],
      tasks = [ chain [ emit, wait ] ],
    }},
  ],
}}"#
    )
}

fn tracer_terminal_workflow_source(workloads: &std::path::Path) -> String {
    let canonical_workloads =
        std::fs::canonicalize(workloads).expect("canonicalize tracer workload path");
    let flake = canonical_workloads
        .to_str()
        .expect("tracer workload path must be UTF-8");
    format!(
        r#"let {{ mkTask, mkTaskGroup, mkWorkflow, .. }} = import "lib.ncl" in
let emit = mkTask {{
  name = "terminal-source",
  args = [],
  nix_expression_path = "path:{flake}#emit",
  outputs = [],
}} in
mkWorkflow {{
  slug = "mcp-terminal-source",
  name = "mcp-terminal-source",
  args = [],
  outputs = [],
  tasks = [
    mkTaskGroup {{
      name = "terminal-source",
      args = [],
      outputs = [],
      tasks = [ emit ],
    }},
  ],
}}"#
    )
}

async fn await_direct_http_state(
    client: &reqwest::Client,
    endpoint: &str,
    path: &str,
    description: &'static str,
    deadline: TracerDeadline,
    phase_limit: Duration,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    let phase = deadline.phase(phase_limit, description);
    let mut last_observation = json!({"status": "not observed"});
    loop {
        if Instant::now() >= phase.phase_expires_at {
            panic!(
                "timed out awaiting direct HTTP state: {description}; \
                 last observation: {last_observation}"
            );
        }
        match phase
            .run_step(TRACER_LOOPBACK_REQUEST_LIMIT, async {
                match client.get(format!("{endpoint}{path}")).send().await {
                    Ok(response) => {
                        let status = response.status();
                        let body = response.text().await.unwrap_or_default();
                        (status, body)
                    }
                    Err(error) => (StatusCode::SERVICE_UNAVAILABLE, error.to_string()),
                }
            })
            .await
        {
            Some((status, body)) => match serde_json::from_str::<Value>(&body) {
                Ok(value) if status == StatusCode::OK && predicate(&value) => return value,
                Ok(value) => {
                    last_observation = json!({"status": status.as_u16(), "body": value});
                }
                Err(_) => {
                    last_observation = json!({"status": status.as_u16(), "body": body});
                }
            },
            None => {
                last_observation = json!({"status": "loopback request exceeded 500ms"});
            }
        }
        tokio::time::sleep(phase.backoff(Duration::from_millis(50))).await;
    }
}

fn successful_tool_observation<'a>(
    response: &'a Value,
    expected_statuses: &[StatusCode],
) -> &'a Value {
    assert!(response.get("error").is_none(), "unexpected protocol error");
    assert_eq!(
        response["result"]["isError"], false,
        "unexpected failed MCP tool response: {response}"
    );
    let observation = &response["result"]["structuredContent"];
    let object = observation
        .as_object()
        .expect("structured operation envelope");
    assert_eq!(observation["ok"], true);
    let status = observation["http_status"]
        .as_u64()
        .expect("HTTP status in successful envelope");
    assert!(
        expected_statuses
            .iter()
            .any(|expected| u64::from(expected.as_u16()) == status),
        "unexpected successful HTTP status {status}"
    );
    chrono::DateTime::parse_from_rfc3339(
        observation["observed_at"]
            .as_str()
            .expect("facade observation time"),
    )
    .expect("RFC 3339 facade observation time");
    assert!(object.contains_key("data"));
    assert!(object.keys().all(|key| matches!(
        key.as_str(),
        "ok" | "observed_at" | "http_status" | "data" | "meta"
    )));
    assert!(
        serde_json::to_vec(observation)
            .expect("encode operation envelope")
            .len()
            <= 512 * 1024,
        "operation envelope exceeded MCP result bound"
    );
    observation
}

fn assert_live_facade_boundary(
    mcp: &McpChild,
    endpoint: &str,
    tools: &[Value],
    slice_observations: &[Value],
) {
    mcp.assert_facade_only_launch(endpoint);
    assert_eq!(tools.len(), 25, "sealed MCP facade tool count");
    for tool in tools {
        assert_eq!(
            tool["inputSchema"]["additionalProperties"], false,
            "every MCP input schema must remain sealed: {}",
            tool["name"]
        );
        for annotation in [
            "readOnlyHint",
            "destructiveHint",
            "idempotentHint",
            "openWorldHint",
        ] {
            assert!(
                tool["annotations"][annotation].is_boolean(),
                "missing {annotation} annotation for {}",
                tool["name"]
            );
        }
    }
    let list_description = tools[21]["description"]
        .as_str()
        .expect("Compaction list description");
    assert!(list_description.contains("one fresh"));
    assert!(list_description.contains("without decoding opaque continuation"));
    let redrive_description = tools[22]["description"]
        .as_str()
        .expect("Compaction redrive description");
    assert!(redrive_description.contains("exactly one canonical API component POST"));
    assert!(redrive_description.contains("never retried automatically"));

    assert_eq!(
        slice_observations.len(),
        3,
        "Patch, replay, and Compaction live slices must all contribute aggregate evidence"
    );
    for observation in slice_observations {
        let object = observation
            .as_object()
            .expect("aggregate slice common operation envelope");
        assert_eq!(observation["ok"], true);
        assert!(object.contains_key("observed_at"));
        assert!(object.contains_key("http_status"));
        assert!(object.contains_key("data"));
        assert!(
            serde_json::to_vec(observation)
                .expect("encode aggregate operation envelope")
                .len()
                <= 512 * 1024,
            "aggregate slice exceeded common MCP result bound"
        );
    }
}

fn rows(value: &Value) -> &[Value] {
    value.as_array().expect("bounded operation row array")
}

#[test]
fn live_tracer_harness_accepts_all_redis_budget_and_restart_cap() {
    let deadline = TracerDeadline::all_redis();
    let restart = deadline.phase(
        TRACER_RESTART_READINESS_LIMIT,
        "all-Redis restart readiness",
    );
    assert_eq!(deadline.expires_at, restart.overall_expires_at);
    assert!(
        restart
            .phase_expires_at
            .saturating_duration_since(Instant::now())
            <= TRACER_RESTART_READINESS_LIMIT
    );
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "MCP live tracer overall deadline expired during complete recipe MCP exchange"
)]
async fn live_tracer_complete_recipe_cannot_reset_overall_deadline() {
    let deadline = TracerDeadline::all_redis();
    deadline
        .run(
            TRACER_WORKLOAD_REALIZATION_LIMIT,
            "complete recipe workload realization",
            tokio::time::sleep(Duration::from_secs(29)),
        )
        .await;
    deadline
        .run(
            TRACER_PREREQUISITE_PROVISION_LIMIT,
            "complete recipe provisioning",
            tokio::time::sleep(Duration::from_secs(29)),
        )
        .await;
    deadline
        .run(
            TRACER_SETUP_MIGRATION_LIMIT,
            "complete recipe migration",
            tokio::time::sleep(Duration::from_secs(19)),
        )
        .await;
    deadline
        .run(
            TRACER_FORMATION_READINESS_LIMIT,
            "complete recipe formation readiness",
            tokio::time::sleep(Duration::from_secs(19)),
        )
        .await;
    deadline
        .run(
            TRACER_WORKFLOW_BUILD_LIMIT,
            "complete recipe Workflow build",
            tokio::time::sleep(Duration::from_secs(24)),
        )
        .await;
    deadline
        .run(
            TRACER_MCP_EXCHANGE_LIMIT,
            "complete recipe MCP exchange",
            tokio::time::sleep(Duration::from_secs(1)),
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run with `just mcp-live-lite`"]
async fn tickr_lite_mcp_tracer_proves_operational_read_and_targeted_control_core() {
    let deadline = TracerDeadline::new(TRACER_LITE_ALL_NATS_BUDGET);
    let formation = TracerFormation::spawn(deadline).await;
    run_mcp_tracer(formation, deadline).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run with `just mcp-live-all-nats`"]
async fn all_nats_mcp_tracer_matches_tickr_lite_protocol_and_fresh_state() {
    let deadline = TracerDeadline::new(TRACER_LITE_ALL_NATS_BUDGET);
    let formation = AllNatsTracerFormation::spawn(deadline).await;
    run_mcp_tracer(formation, deadline).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run with `just mcp-live-all-redis`"]
async fn all_redis_mcp_tracer_proves_native_restart_recovery_and_protocol_parity() {
    let deadline = TracerDeadline::all_redis();
    let formation = AllRedisNoNatsSentinel::spawn(deadline).await;
    run_mcp_tracer(formation, deadline).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run with `just all-redis-no-nats-sentinel`"]
async fn all_redis_api_to_conductor_sentinel_proves_zero_nats_connections() {
    let deadline = TracerDeadline::all_redis();
    let mut formation = AllRedisNoNatsSentinel::spawn(deadline).await;
    formation.assert_alive();
    assert_eq!(
        formation.nats_connection_count(),
        0,
        "all-Redis startup must not connect to configured NATS recorder"
    );

    let scenario_executed = Arc::new(AtomicBool::new(false));
    let client = reqwest::Client::builder()
        .timeout(TRACER_LOOPBACK_REQUEST_LIMIT)
        .build()
        .expect("build all-Redis sentinel Wakeup client");
    let endpoint = formation.endpoint.clone();
    let wakeup_name = format!("all-redis-no-subscriber-{}", uuid::Uuid::new_v4());
    let response = deadline
        .run(
            TRACER_LOOPBACK_REQUEST_LIMIT,
            "unkeyed all-Redis no-subscriber Wakeup",
            async {
                let response = client
                    .post(format!("{endpoint}/api/signals/wakeup"))
                    .json(&json!({
                        "name": wakeup_name,
                        "payload": {"sentinel": true},
                    }))
                    .send()
                    .await?;
                let status = response.status();
                let body = response.text().await?;
                Ok::<_, reqwest::Error>((status, body))
            },
        )
        .await
        .expect("submit canonical all-Redis Wakeup");
    assert_eq!(
        response.0,
        StatusCode::OK,
        "canonical all-Redis Wakeup failed: {}",
        response.1
    );
    let body: Value =
        serde_json::from_str(&response.1).expect("decode canonical all-Redis Wakeup response");
    uuid::Uuid::parse_str(
        body["signal_id"]
            .as_str()
            .expect("canonical Wakeup Signal identity"),
    )
    .expect("canonical Wakeup Signal identity must be UUID");
    assert_eq!(body["matched_workflows"], 0);
    assert_eq!(body["gates_matched"], 0);
    assert!(
        body.get("deduplicated").is_none(),
        "unkeyed Wakeup must not claim idempotent deduplication"
    );
    scenario_executed.store(true, Ordering::Release);

    formation.assert_alive();
    assert_eq!(
        formation.nats_connection_count(),
        0,
        "all-Redis Wakeup must not connect to configured NATS recorder"
    );
    assert!(
        scenario_executed.load(Ordering::Acquire),
        "mandatory all-Redis sentinel scenario did not execute"
    );
    formation.finish(deadline).await;
}

async fn live_mcp_call(
    mcp: &mut McpChild,
    deadline: TracerDeadline,
    id: u64,
    name: &'static str,
    arguments: Value,
) -> Value {
    deadline
        .run(
            TRACER_MCP_EXCHANGE_LIMIT,
            name,
            mcp.call_tool(id, name, arguments),
        )
        .await
}

async fn run_mcp_tracer(mut formation: impl TracerFormationHarness, deadline: TracerDeadline) {
    let tracer_nonce = uuid::Uuid::new_v4();
    let trigger_idempotency_key = format!("trigger-{tracer_nonce}");
    let task_cancel_idempotency_key = format!("task-cancel-{tracer_nonce}");
    let replay_idempotency_key = format!("replay-{tracer_nonce}");
    let second_replay_idempotency_key = format!("replay-second-{tracer_nonce}");
    let compaction_redrive_idempotency_key = format!("compaction-redrive-{tracer_nonce}");
    let direct = reqwest::Client::builder()
        .timeout(TRACER_LOOPBACK_REQUEST_LIMIT)
        .build()
        .expect("build direct HTTP synchronization client");
    formation.assert_alive();
    let mut mcp = deadline
        .run(
            TRACER_FORMATION_READINESS_LIMIT,
            "MCP child spawn",
            McpChild::spawn(Some(formation.endpoint()), None, None),
        )
        .await;

    let initialized = deadline
        .run(
            TRACER_MCP_EXCHANGE_LIMIT,
            "MCP initialize exchange",
            mcp.initialize(),
        )
        .await;
    assert_eq!(initialized["result"]["protocolVersion"], "2025-11-25");
    let listed_tools = deadline
        .run(
            TRACER_MCP_EXCHANGE_LIMIT,
            "MCP tools/list exchange",
            mcp.list_tools(800),
        )
        .await;
    let tools = rows(&listed_tools["result"]["tools"]);
    let tool_names = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name"))
        .collect::<Vec<_>>();
    assert_eq!(
        tool_names,
        [
            "register_workflow",
            "list_workflows",
            "trigger_workflow",
            "list_workflow_instances",
            "get_workflow_instance",
            "list_task_instances",
            "get_task_logs",
            "cancel_workflow_instance",
            "get_workflow",
            "get_workflow_calendar",
            "list_terminal_workflow_instances",
            "get_signal",
            "get_workflow_instance_context",
            "list_workflow_instance_events",
            "list_task_instance_events",
            "cancel_task",
            "replay_workflow_instance",
            "list_workflow_instance_replays",
            "patch_workflow_instance",
            "get_patch_status",
            "get_patch_source",
            "list_compaction_quarantine",
            "redrive_compaction_quarantine",
            "activate_workflow",
            "deactivate_workflow",
        ]
    );
    assert_register_tool(&tools[0]);
    assert_list_workflows_tool(&tools[1]);
    assert_trigger_workflow_tool(&tools[2]);
    assert_list_workflow_instances_tool(&tools[3]);
    assert_get_workflow_instance_tool(&tools[4]);
    assert_list_task_instances_tool(&tools[5]);
    assert_get_task_logs_tool(&tools[6]);
    assert_cancel_workflow_instance_tool(&tools[7]);
    assert_get_workflow_tool(&tools[8]);
    assert_get_workflow_calendar_tool(&tools[9]);
    assert_list_terminal_workflow_instances_tool(&tools[10]);
    assert_get_signal_tool(&tools[11]);
    assert_get_workflow_instance_context_tool(&tools[12]);
    assert_scoped_events_tool(&tools[13], "list_workflow_instance_events", false);
    assert_scoped_events_tool(&tools[14], "list_task_instance_events", true);
    assert_cancel_task_tool(&tools[15]);
    assert_replay_workflow_instance_tool(&tools[16]);
    assert_list_workflow_instance_replays_tool(&tools[17]);
    assert_patch_workflow_instance_tool(&tools[18]);
    assert_get_patch_status_tool(&tools[19]);
    assert_get_patch_source_tool(&tools[20]);
    assert_list_compaction_quarantine_tool(&tools[21]);
    assert_redrive_compaction_quarantine_tool(&tools[22]);
    assert_workflow_status_tool(&tools[23], "activate_workflow");
    assert_workflow_status_tool(&tools[24], "deactivate_workflow");
    assert!(formation.workflow_source().len() < 512 * 1024);

    let registered = live_mcp_call(
        &mut mcp,
        deadline,
        801,
        "register_workflow",
        json!({
            "nickel_source": formation.workflow_source(),
            "namespace": "mcp-tracer"
        }),
    )
    .await;
    let registered =
        successful_tool_observation(&registered, &[StatusCode::OK, StatusCode::ACCEPTED]);
    let workflow_id = registered["data"]["workflow_id"]
        .as_str()
        .expect("registered Workflow identity")
        .to_owned();

    await_direct_http_state(
        &direct,
        formation.endpoint(),
        "/api/workflows?limit=10",
        "registered Workflow build readiness",
        deadline,
        TRACER_WORKFLOW_BUILD_LIMIT,
        |value| {
            rows(value).iter().any(|row| {
                row["id"] == workflow_id && row["build_status"].as_str() == Some("Ready")
            })
        },
    )
    .await;

    let workflows = live_mcp_call(
        &mut mcp,
        deadline,
        802,
        "list_workflows",
        json!({"limit": 10}),
    )
    .await;
    let workflows = successful_tool_observation(&workflows, &[StatusCode::OK]);
    assert_eq!(workflows["meta"]["truncated"], false);
    assert!(
        rows(&workflows["data"])
            .iter()
            .any(|row| row["id"] == workflow_id),
        "bounded Workflow list did not locate registered Workflow"
    );

    let workflow = live_mcp_call(
        &mut mcp,
        deadline,
        803,
        "get_workflow",
        json!({"workflow_id": workflow_id}),
    )
    .await;
    let workflow = successful_tool_observation(&workflow, &[StatusCode::OK]);
    assert_eq!(workflow["data"]["workflow_id"], workflow_id);
    assert_eq!(
        workflow["data"]["nickel_source"],
        formation.workflow_source()
    );

    let calendar = live_mcp_call(
        &mut mcp,
        deadline,
        804,
        "get_workflow_calendar",
        json!({"workflow_id": workflow_id, "year": 2026, "tz": "UTC"}),
    )
    .await;
    let calendar = successful_tool_observation(&calendar, &[StatusCode::OK]);
    assert_eq!(calendar["data"]["year"], 2026);
    assert_eq!(calendar["data"]["tz"], "UTC");
    assert!(calendar["data"]["days"].is_array());

    let terminal = live_mcp_call(
        &mut mcp,
        deadline,
        805,
        "list_terminal_workflow_instances",
        json!({"workflow_id": workflow_id, "limit": 10}),
    )
    .await;
    let terminal = successful_tool_observation(&terminal, &[StatusCode::OK]);
    assert!(rows(&terminal["data"]["items"]).is_empty());
    assert!(terminal["data"]["next_cursor"].is_null());

    let initially_deactivated = live_mcp_call(
        &mut mcp,
        deadline,
        806,
        "deactivate_workflow",
        json!({"workflow_id": workflow_id}),
    )
    .await;
    let initially_deactivated =
        successful_tool_observation(&initially_deactivated, &[StatusCode::OK]);
    assert_eq!(initially_deactivated["data"]["workflow_id"], workflow_id);
    assert_eq!(initially_deactivated["data"]["status"], "Inactive");
    assert!(initially_deactivated["data"]["workflow_version"].is_number());
    assert!(initially_deactivated["data"]["application"].is_object());
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        "/api/workflows?limit=10",
        "Ready Inactive Workflow",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            rows(value)
                .iter()
                .any(|row| row["id"] == workflow_id && row["status"] == "Inactive")
        },
    )
    .await;

    let activated = live_mcp_call(
        &mut mcp,
        deadline,
        807,
        "activate_workflow",
        json!({"workflow_id": workflow_id}),
    )
    .await;
    let activated = successful_tool_observation(&activated, &[StatusCode::OK]);
    assert_eq!(activated["data"]["workflow_id"], workflow_id);
    assert_eq!(activated["data"]["status"], "Active");
    assert!(activated["data"]["workflow_version"].is_number());
    assert!(activated["data"]["application"].is_object());
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        "/api/workflows?limit=10",
        "activated Workflow admission",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            rows(value)
                .iter()
                .any(|row| row["id"] == workflow_id && row["status"] == "Active")
        },
    )
    .await;
    let triggered = live_mcp_call(
        &mut mcp,
        deadline,
        808,
        "trigger_workflow",
        json!({
            "workflow_id": workflow_id,
            "idempotency_key": trigger_idempotency_key,
            "name": "MCP live tracer instance"
        }),
    )
    .await;
    let triggered =
        successful_tool_observation(&triggered, &[StatusCode::OK, StatusCode::ACCEPTED]);
    assert_eq!(triggered["data"]["deduplicated"], false);
    let trigger_signal_id = triggered["data"]["signal_id"]
        .as_str()
        .expect("trigger Signal identity")
        .to_owned();

    let direct_instances_path = format!("/api/workflows/{workflow_id}/instances?limit=10");
    let direct_instances = await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_instances_path,
        "triggered Workflow instance",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| !rows(value).is_empty(),
    )
    .await;
    let direct_instance_id = rows(&direct_instances)[0]["id"]
        .as_str()
        .expect("direct Workflow-instance identity")
        .to_owned();

    let signal = live_mcp_call(
        &mut mcp,
        deadline,
        809,
        "get_signal",
        json!({"signal_id": trigger_signal_id}),
    )
    .await;
    let signal = successful_tool_observation(&signal, &[StatusCode::OK]);
    assert_eq!(signal["data"]["signal_id"], trigger_signal_id);
    assert!(signal["data"]["signal_code"]
        .as_str()
        .is_some_and(|code| code.starts_with("SG-")));
    assert_eq!(signal["data"]["workflow_id"], workflow_id);
    match signal["data"]["status"].as_str() {
        Some("pending") => {
            assert!(signal["data"].get("workflow_instance_id").is_none());
            assert!(signal["data"].get("workflow_instance_code").is_none());
        }
        Some("materialized") => {
            assert_eq!(signal["data"]["workflow_instance_id"], direct_instance_id);
            assert!(signal["data"]["workflow_instance_code"]
                .as_str()
                .is_some_and(|code| code.starts_with("WI-")));
        }
        status => panic!("unexpected Trigger Signal status: {status:?}"),
    }
    assert!(signal["data"].get("applied_count").is_none());
    assert!(signal["data"].get("name").is_none());
    assert!(signal["data"].get("matched_workflows").is_none());

    let instances = live_mcp_call(
        &mut mcp,
        deadline,
        810,
        "list_workflow_instances",
        json!({"workflow_id": workflow_id, "limit": 10}),
    )
    .await;
    let instances = successful_tool_observation(&instances, &[StatusCode::OK]);
    assert_eq!(instances["meta"]["truncated"], false);
    assert_eq!(instances["meta"]["live_data_available"], true);
    let instance_id = rows(&instances["data"])
        .iter()
        .find(|row| row["id"] == direct_instance_id)
        .and_then(|row| row["id"].as_str())
        .expect("MCP list located triggered Workflow instance")
        .to_owned();

    formation.set_live_subqueries_available(false);
    let degraded_instances = live_mcp_call(
        &mut mcp,
        deadline,
        8_101,
        "list_workflow_instances",
        json!({"workflow_id": workflow_id, "limit": 10}),
    )
    .await;
    let degraded_instances = successful_tool_observation(&degraded_instances, &[StatusCode::OK]);
    assert_eq!(degraded_instances["meta"]["live_data_available"], false);
    assert_eq!(degraded_instances["meta"]["truncated"], false);

    formation.set_live_subqueries_available(true);
    let restored_instances = live_mcp_call(
        &mut mcp,
        deadline,
        8_102,
        "list_workflow_instances",
        json!({"workflow_id": workflow_id, "limit": 10}),
    )
    .await;
    let restored_instances = successful_tool_observation(&restored_instances, &[StatusCode::OK]);
    assert_eq!(restored_instances["meta"]["live_data_available"], true);
    assert_eq!(restored_instances["meta"]["truncated"], false);
    assert!(rows(&restored_instances["data"])
        .iter()
        .any(|row| row["id"] == instance_id));

    let direct_tasks_path = format!("/api/workflows/instances/{instance_id}/tasks?limit=10");
    let direct_tasks = await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_tasks_path,
        "completed Log Task and cancellable later Task",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            let rows = rows(value);
            rows.iter().any(|row| {
                row["name"] == "emit-known-log" && row["state"].as_str() == Some("Completed")
            }) && rows.iter().any(|row| {
                row["name"] == "wait-for-cancel" && row["state"].as_str() == Some("Running")
            })
        },
    )
    .await;
    let log_task_id = rows(&direct_tasks)
        .iter()
        .find(|row| row["name"] == "emit-known-log")
        .and_then(|row| row["id"].as_str())
        .expect("completed Log Task-instance identity")
        .to_owned();
    let wait_task = rows(&direct_tasks)
        .iter()
        .find(|row| row["name"] == "wait-for-cancel")
        .expect("cancellable Task projection");
    let wait_task_instance_id = wait_task["id"]
        .as_str()
        .expect("cancellable Task-instance identity")
        .to_owned();
    let wait_task_id = wait_task["task_id"]
        .as_str()
        .expect("cancellable canonical Task identity")
        .to_owned();

    let initial_detail = live_mcp_call(
        &mut mcp,
        deadline,
        811,
        "get_workflow_instance",
        json!({"workflow_instance_id": instance_id}),
    )
    .await;
    let initial_detail = successful_tool_observation(&initial_detail, &[StatusCode::OK]);
    assert_eq!(initial_detail["data"]["id"], instance_id);
    assert_ne!(initial_detail["data"]["state"], "Cancelled");
    let initial_state = initial_detail["data"]["state"].clone();
    let initial_observed_at = chrono::DateTime::parse_from_rfc3339(
        initial_detail["observed_at"]
            .as_str()
            .expect("initial observation time"),
    )
    .expect("initial RFC 3339 observation time");

    let tasks = live_mcp_call(
        &mut mcp,
        deadline,
        812,
        "list_task_instances",
        json!({"workflow_instance_id": instance_id, "limit": 10}),
    )
    .await;
    let tasks = successful_tool_observation(&tasks, &[StatusCode::OK]);
    assert_eq!(tasks["meta"]["truncated"], false);
    assert_eq!(tasks["meta"]["live_data_available"], true);
    assert!(rows(&tasks["data"]).iter().any(|row| {
        row["name"] == "emit-known-log" && row["state"].as_str() == Some("Completed")
    }));
    assert!(rows(&tasks["data"]).iter().any(|row| {
        row["name"] == "wait-for-cancel" && row["state"].as_str() == Some("Running")
    }));

    let direct_logs_path = format!(
        "/api/workflows/{workflow_id}/instances/{instance_id}/tasks/{log_task_id}/logs?tail_batches=2"
    );
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_logs_path,
        "terminal bounded Log page",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            let text = rows(&value["batches"])
                .iter()
                .filter_map(|batch| batch["text"].as_str())
                .collect::<String>();
            text.contains(TRACER_LOG_SEQUENCE) && value["marker_present"] == true
        },
    )
    .await;

    let logs = live_mcp_call(
        &mut mcp,
        deadline,
        813,
        "get_task_logs",
        json!({
            "workflow_id": workflow_id,
            "workflow_instance_id": instance_id,
            "task_instance_id": log_task_id,
            "tail_batches": 2
        }),
    )
    .await;
    let logs = successful_tool_observation(&logs, &[StatusCode::OK]);
    let log_text = rows(&logs["data"]["batches"])
        .iter()
        .filter_map(|batch| batch["text"].as_str())
        .collect::<String>();
    assert!(
        log_text.contains(TRACER_LOG_SEQUENCE),
        "bounded Log page lost known line sequence: {log_text:?}"
    );
    assert!(logs["data"]["last_seq"].is_number());
    assert_eq!(logs["data"]["has_earlier"], false);
    assert_eq!(logs["data"]["marker_present"], true);
    assert_eq!(logs["data"]["exit_status"], 0);

    let context = live_mcp_call(
        &mut mcp,
        deadline,
        814,
        "get_workflow_instance_context",
        json!({"workflow_instance_id": instance_id}),
    )
    .await;
    assert_error_code(&context, "api_unavailable");
    assert_eq!(
        context["result"]["structuredContent"]["http_status"],
        StatusCode::SERVICE_UNAVAILABLE.as_u16()
    );

    let direct_workflow_events_path = format!("/api/workflows/instances/{instance_id}/events");
    let event_phase = deadline.phase(
        TRACER_STATE_TRANSITION_LIMIT,
        "Workflow-scoped Server event materialization",
    );
    let mut last_event_observation = json!({"status": "not observed"});
    loop {
        if Instant::now() >= event_phase.phase_expires_at {
            panic!(
                "timed out awaiting scoped Server events: {last_event_observation}; stderr={}",
                formation.diagnostics()
            );
        }
        match event_phase
            .run_step(TRACER_LOOPBACK_REQUEST_LIMIT, async {
                match direct
                    .get(format!(
                        "{}{}",
                        formation.endpoint(),
                        direct_workflow_events_path
                    ))
                    .send()
                    .await
                {
                    Ok(response) => {
                        let status = response.status();
                        let body = response.text().await.unwrap_or_default();
                        (status, body)
                    }
                    Err(error) => (StatusCode::SERVICE_UNAVAILABLE, error.to_string()),
                }
            })
            .await
        {
            Some((status, body)) if status != StatusCode::OK => {
                panic!(
                    "scoped Server event read failed: {status} {body}; stderr={}",
                    formation.diagnostics()
                );
            }
            Some((_, body)) => match serde_json::from_str::<Value>(&body) {
                Ok(value) if !rows(&value["items"]).is_empty() => break,
                Ok(value) => {
                    last_event_observation = value;
                }
                Err(_) => {
                    last_event_observation = json!({"body": body});
                }
            },
            None => {
                last_event_observation = json!({"status": "loopback request exceeded 500ms"});
            }
        }
        tokio::time::sleep(event_phase.backoff(Duration::from_millis(50))).await;
    }

    let workflow_events = live_mcp_call(
        &mut mcp,
        deadline,
        816,
        "list_workflow_instance_events",
        json!({"workflow_instance_id": instance_id}),
    )
    .await;
    let workflow_events = successful_tool_observation(&workflow_events, &[StatusCode::OK]);
    assert!(!rows(&workflow_events["data"]["items"]).is_empty());
    assert!(workflow_events["data"]["matching_count"]
        .as_u64()
        .is_some_and(|count| count > 0));
    assert!(workflow_events["data"]["snapshot_high_water"].is_number());
    assert!(workflow_events["data"].get("older_cursor").is_some());
    assert!(workflow_events["data"].get("newer_cursor").is_some());
    assert_eq!(workflow_events["data"]["at_live_head"], true);

    let task_events = live_mcp_call(
        &mut mcp,
        deadline,
        817,
        "list_task_instance_events",
        json!({
            "workflow_instance_id": instance_id,
            "task_instance_id": log_task_id
        }),
    )
    .await;
    let task_events = successful_tool_observation(&task_events, &[StatusCode::OK]);
    assert!(!rows(&task_events["data"]["items"]).is_empty());
    assert!(task_events["data"]["matching_count"]
        .as_u64()
        .is_some_and(|count| count > 0));
    assert!(task_events["data"]["snapshot_high_water"].is_number());
    assert_eq!(task_events["data"]["at_live_head"], true);

    let empty_task_events = live_mcp_call(
        &mut mcp,
        deadline,
        818,
        "list_task_instance_events",
        json!({
            "workflow_instance_id": instance_id,
            "task_instance_id": wait_task_instance_id
        }),
    )
    .await;
    let empty_task_events = successful_tool_observation(&empty_task_events, &[StatusCode::OK]);
    assert!(rows(&empty_task_events["data"]["items"]).is_empty());
    assert_eq!(empty_task_events["data"]["matching_count"], 0);
    assert_eq!(empty_task_events["data"]["at_live_head"], true);
    let nickel_patch_source = format!(
        r#"{{ truncate = {{ anchor = "{wait_task_id}" }}, reason = "MCP live safe tail truncation" }}"#
    );
    let submitted_patch = live_mcp_call(
        &mut mcp,
        deadline,
        819,
        "patch_workflow_instance",
        json!({
            "workflow_instance_id": instance_id,
            "nickel_source": nickel_patch_source
        }),
    )
    .await;
    let submitted_patch = successful_tool_observation(&submitted_patch, &[StatusCode::ACCEPTED]);
    assert_eq!(submitted_patch["data"]["status"], "accepted");
    let patch_id = submitted_patch["data"]["patch_id"]
        .as_str()
        .expect("submitted Patch identity")
        .to_owned();
    uuid::Uuid::parse_str(&patch_id).expect("canonical Patch identity");
    let patch_key = submitted_patch["data"]["patch_key"]
        .as_str()
        .expect("submitted Patch key")
        .to_owned();
    uuid::Uuid::parse_str(&patch_key).expect("canonical Patch key");

    let direct_patch_status_path = format!("/api/patches/{patch_id}");
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_patch_status_path,
        "terminal Patch lifecycle",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            matches!(
                value["status"].as_str(),
                Some("Applied" | "Rejected" | "BuildFailed")
            )
        },
    )
    .await;

    let patch_status = live_mcp_call(
        &mut mcp,
        deadline,
        820,
        "get_patch_status",
        json!({"patch_id": patch_id}),
    )
    .await;
    let patch_status = successful_tool_observation(&patch_status, &[StatusCode::OK]);
    assert_eq!(patch_status["data"]["patch_id"], patch_id);
    assert_eq!(patch_status["data"]["patch_key"], patch_key);
    assert_eq!(patch_status["data"]["workflow_instance_id"], instance_id);
    assert!(patch_status["data"]["workflow_instance_code"]
        .as_str()
        .is_some_and(|code| code.starts_with("WI-")));
    assert_eq!(patch_status["data"]["status"], "Applied");
    assert!(patch_status["data"]["applied_version"].is_number());
    assert_eq!(patch_status["data"]["outcome"], "applied");
    assert_eq!(
        patch_status["data"]["reason"],
        "MCP live safe tail truncation"
    );
    chrono::DateTime::parse_from_rfc3339(
        patch_status["data"]["updated_at"]
            .as_str()
            .expect("Patch update time"),
    )
    .expect("RFC 3339 Patch update time");

    let retained_patch = live_mcp_call(
        &mut mcp,
        deadline,
        821,
        "get_patch_source",
        json!({"patch_key": patch_key}),
    )
    .await;
    let retained_patch = successful_tool_observation(&retained_patch, &[StatusCode::OK]);
    assert_eq!(retained_patch["data"]["patch_key"], patch_key);
    assert_eq!(retained_patch["data"]["workflow_instance_id"], instance_id);
    assert_eq!(
        retained_patch["data"]["workflow_instance_code"],
        patch_status["data"]["workflow_instance_code"]
    );
    assert_eq!(
        retained_patch["data"]["applied_version"],
        patch_status["data"]["applied_version"]
    );
    assert_eq!(retained_patch["data"]["source"], nickel_patch_source);
    assert_eq!(retained_patch["data"]["source_format"], "nickel");

    let cancelled = live_mcp_call(
        &mut mcp,
        deadline,
        822,
        "cancel_task",
        json!({
            "workflow_instance_id": instance_id,
            "task_id": wait_task_id,
            "idempotency_key": task_cancel_idempotency_key,
            "note": "targeted MCP live tracer"
        }),
    )
    .await;
    let cancelled =
        successful_tool_observation(&cancelled, &[StatusCode::OK, StatusCode::ACCEPTED]);
    assert_eq!(cancelled["data"]["applied"], true);
    assert!(cancelled["data"].get("deduplicated").is_none());
    assert!(cancelled["data"]["signal_id"].as_str().is_some());

    await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_tasks_path,
        "canonical targeted Task cancellation",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            rows(value).iter().any(|row| {
                row["id"] == wait_task_instance_id && row["state"].as_str() == Some("Cancelled")
            })
        },
    )
    .await;

    formation.restart_recovery(deadline).await;

    let deactivated = live_mcp_call(
        &mut mcp,
        deadline,
        823,
        "deactivate_workflow",
        json!({"workflow_id": workflow_id}),
    )
    .await;
    let deactivated = successful_tool_observation(&deactivated, &[StatusCode::OK]);
    assert_eq!(deactivated["data"]["workflow_id"], workflow_id);
    assert_eq!(deactivated["data"]["status"], "Inactive");
    assert!(deactivated["data"]["workflow_version"].is_number());
    assert!(deactivated["data"]["application"].is_object());
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        "/api/workflows?limit=10",
        "deactivated Workflow admission",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            rows(value)
                .iter()
                .any(|row| row["id"] == workflow_id && row["status"] == "Inactive")
        },
    )
    .await;

    let direct_detail_path = format!("/api/workflows/instances/{instance_id}");
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_detail_path,
        "deactivation preserves existing Workflow instance",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            value["state"]
                .as_str()
                .is_some_and(|state| state != "Cancelled")
        },
    )
    .await;

    let final_detail = live_mcp_call(
        &mut mcp,
        deadline,
        824,
        "get_workflow_instance",
        json!({"workflow_instance_id": instance_id}),
    )
    .await;
    let final_detail = successful_tool_observation(&final_detail, &[StatusCode::OK]);
    assert_eq!(final_detail["data"]["id"], instance_id);
    assert_eq!(final_detail["data"]["state"], initial_state);
    assert_ne!(final_detail["data"]["state"], "Cancelled");
    let final_observed_at = chrono::DateTime::parse_from_rfc3339(
        final_detail["observed_at"]
            .as_str()
            .expect("final observation time"),
    )
    .expect("final RFC 3339 observation time");
    assert!(final_observed_at >= initial_observed_at);

    let terminal_registered = live_mcp_call(
        &mut mcp,
        deadline,
        825,
        "register_workflow",
        json!({
            "nickel_source": formation.terminal_workflow_source(),
            "namespace": "mcp-tracer"
        }),
    )
    .await;
    let terminal_registered = successful_tool_observation(
        &terminal_registered,
        &[StatusCode::OK, StatusCode::ACCEPTED],
    );
    let terminal_workflow_id = terminal_registered["data"]["workflow_id"]
        .as_str()
        .expect("terminal-source Workflow identity")
        .to_owned();

    await_direct_http_state(
        &direct,
        formation.endpoint(),
        "/api/workflows?limit=10",
        "terminal-source Workflow build readiness",
        deadline,
        TRACER_WORKFLOW_BUILD_LIMIT,
        |value| {
            rows(value).iter().any(|row| {
                row["id"] == terminal_workflow_id && row["build_status"].as_str() == Some("Ready")
            })
        },
    )
    .await;

    let terminal_triggered = live_mcp_call(
        &mut mcp,
        deadline,
        827,
        "trigger_workflow",
        json!({
            "workflow_id": terminal_workflow_id,
            "idempotency_key": format!("terminal-trigger-{tracer_nonce}"),
            "name": "MCP canonical terminal source"
        }),
    )
    .await;
    let terminal_triggered =
        successful_tool_observation(&terminal_triggered, &[StatusCode::OK, StatusCode::ACCEPTED]);
    assert_eq!(terminal_triggered["data"]["deduplicated"], false);
    let terminal_signal_id = terminal_triggered["data"]["signal_id"]
        .as_str()
        .expect("terminal-source Signal identity")
        .to_owned();

    let terminal_instances_path =
        format!("/api/workflows/{terminal_workflow_id}/instances?limit=10");
    let terminal_instances = await_direct_http_state(
        &direct,
        formation.endpoint(),
        &terminal_instances_path,
        "materialized terminal-source Workflow instance",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            rows(value)
                .iter()
                .any(|row| row["workflow_id"] == terminal_workflow_id)
        },
    )
    .await;
    let terminal_source_instance_id = rows(&terminal_instances)
        .iter()
        .find(|row| row["workflow_id"] == terminal_workflow_id)
        .and_then(|row| row["id"].as_str())
        .expect("canonical terminal Workflow-instance identity")
        .to_owned();
    formation
        .prepare_terminal_compaction_scopes(&terminal_source_instance_id, &terminal_signal_id)
        .await;

    let terminal_tasks_path =
        format!("/api/workflows/instances/{terminal_source_instance_id}/tasks?limit=10");
    let terminal_tasks = await_direct_http_state(
        &direct,
        formation.endpoint(),
        &terminal_tasks_path,
        "completed canonical terminal source Task",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            rows(value)
                .iter()
                .any(|row| row["state"].as_str() == Some("Completed"))
        },
    )
    .await;
    let terminal_task_id = rows(&terminal_tasks)
        .iter()
        .find(|row| row["state"].as_str() == Some("Completed"))
        .and_then(|row| row["task_id"].as_str())
        .expect("terminal source canonical Task identity")
        .to_owned();
    let terminal_runs_path =
        format!("/api/runs?workflow_id={terminal_workflow_id}&state=Completed&limit=10");
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        &terminal_runs_path,
        "canonical terminal Workflow instance",
        deadline,
        TRACER_STATE_TRANSITION_LIMIT,
        |value| {
            value["items"].as_array().is_some_and(|items| {
                items.iter().any(|row| {
                    row["id"] == terminal_source_instance_id && row["state"] == "Completed"
                })
            })
        },
    )
    .await;

    let first_replay_body = json!({
        "source_workflow_instance_id": terminal_source_instance_id,
        "idempotency_key": replay_idempotency_key,
        "resume_from": [terminal_task_id],
        "name": "MCP live replay one"
    });
    let first_replay = live_mcp_call(
        &mut mcp,
        deadline,
        828,
        "replay_workflow_instance",
        first_replay_body.clone(),
    )
    .await;
    let first_replay = successful_tool_observation(&first_replay, &[StatusCode::ACCEPTED]);
    assert_eq!(first_replay["data"]["status"], "accepted");
    let first_replay_id = first_replay["data"]["replay_instance_id"]
        .as_str()
        .expect("first replay Workflow-instance identity")
        .to_owned();
    let first_replay_code = first_replay["data"]["replay_instance_code"]
        .as_str()
        .expect("first replay Workflow-instance code")
        .to_owned();

    let repeated_replay = live_mcp_call(
        &mut mcp,
        deadline,
        829,
        "replay_workflow_instance",
        first_replay_body,
    )
    .await;
    let repeated_replay = successful_tool_observation(&repeated_replay, &[StatusCode::OK]);
    assert_eq!(repeated_replay["data"]["status"], "deduplicated");
    assert_eq!(
        repeated_replay["data"]["replay_instance_id"],
        first_replay_id
    );
    assert_eq!(
        repeated_replay["data"]["replay_instance_code"],
        first_replay_code
    );

    let second_replay = live_mcp_call(
        &mut mcp,
        deadline,
        830,
        "replay_workflow_instance",
        json!({
            "source_workflow_instance_id": terminal_source_instance_id,
            "idempotency_key": second_replay_idempotency_key,
            "resume_from": [terminal_task_id],
            "name": "MCP live replay two"
        }),
    )
    .await;
    let second_replay = successful_tool_observation(&second_replay, &[StatusCode::ACCEPTED]);
    assert_eq!(second_replay["data"]["status"], "accepted");
    let second_replay_id = second_replay["data"]["replay_instance_id"]
        .as_str()
        .expect("second replay Workflow-instance identity")
        .to_owned();
    let second_replay_code = second_replay["data"]["replay_instance_code"]
        .as_str()
        .expect("second replay Workflow-instance code")
        .to_owned();
    assert_ne!(second_replay_id, first_replay_id);

    let replay_links = live_mcp_call(
        &mut mcp,
        deadline,
        831,
        "list_workflow_instance_replays",
        json!({"source_workflow_instance_id": terminal_source_instance_id}),
    )
    .await;
    let replay_links = successful_tool_observation(&replay_links, &[StatusCode::OK]);
    let replay_rows = rows(&replay_links["data"]);
    assert!(
        replay_rows.len() >= 2,
        "terminal source must expose both replay rows"
    );
    assert_eq!(replay_rows[0]["replay_instance_id"], second_replay_id);
    assert_eq!(replay_rows[1]["replay_instance_id"], first_replay_id);
    assert_eq!(
        replay_rows[0]["source_instance_code"],
        replay_rows[1]["source_instance_code"]
    );
    let terminal_task_uuid =
        uuid::Uuid::parse_str(&terminal_task_id).expect("canonical terminal Task identity");
    let terminal_task_code = tickr_proto::identity_code(&terminal_task_uuid);

    for (row, expected_id, expected_code, expected_name) in [
        (
            &replay_rows[0],
            second_replay_id.as_str(),
            second_replay_code.as_str(),
            "MCP live replay two",
        ),
        (
            &replay_rows[1],
            first_replay_id.as_str(),
            first_replay_code.as_str(),
            "MCP live replay one",
        ),
    ] {
        assert_eq!(row["replay_instance_id"], expected_id);
        assert_eq!(row["replay_instance_code"], expected_code);
        assert_eq!(row["source_instance_id"], terminal_source_instance_id);
        assert!(row["source_instance_code"]
            .as_str()
            .is_some_and(|code| code.starts_with("WI-")));
        assert!(matches!(
            row["status"].as_str(),
            Some("Materializing" | "Released")
        ));
        assert_eq!(row["name"], expected_name);
        let resume_from = rows(&row["resume_from"]);
        assert_eq!(resume_from.len(), 1);
        assert_eq!(resume_from[0]["id"], terminal_task_id);
        assert_eq!(resume_from[0]["code"], terminal_task_code);
        assert!(rows(&row["shadowed_keys"]).is_empty());
        chrono::DateTime::parse_from_rfc3339(
            row["created_at"].as_str().expect("replay creation time"),
        )
        .expect("RFC 3339 replay creation time");
    }

    let compaction_observation = {
        let direct_quarantine = await_direct_http_state(
            &direct,
            formation.endpoint(),
            "/api/compaction/quarantine?state=quarantined&limit=1",
            "controlled local Compaction quarantine",
            deadline,
            TRACER_STATE_TRANSITION_LIMIT,
            |value| {
                value["items"]
                    .as_array()
                    .is_some_and(|items| items.len() == 1)
            },
        )
        .await;
        let direct_rows = rows(&direct_quarantine["items"]);
        assert_eq!(direct_rows.len(), 1);
        let quarantine_id = direct_rows[0]["id"]
            .as_str()
            .expect("controlled Compaction quarantine identity")
            .to_owned();
        uuid::Uuid::parse_str(&quarantine_id)
            .expect("canonical controlled Compaction quarantine identity");

        let invalid_bound = live_mcp_call(
            &mut mcp,
            deadline,
            832,
            "list_compaction_quarantine",
            json!({"limit": 101}),
        )
        .await;
        assert_error_code(&invalid_bound, "invalid_input");

        let listed = live_mcp_call(
            &mut mcp,
            deadline,
            833,
            "list_compaction_quarantine",
            json!({"state": "quarantined", "limit": 1}),
        )
        .await;
        let listed = successful_tool_observation(&listed, &[StatusCode::OK]);
        let page = &listed["data"];
        let listed_rows = rows(&page["items"]);
        assert_eq!(listed_rows.len(), 1);
        assert_eq!(listed_rows[0]["id"], quarantine_id);
        assert_eq!(listed_rows[0]["state"], "quarantined");
        assert!(page.get("next_cursor").is_some());
        assert_eq!(
            listed_rows[0]["source"],
            formation.expected_compaction_source()
        );
        assert!(listed_rows[0]["source_reference"]
            .as_str()
            .is_some_and(|reference| reference
                .starts_with(formation.expected_compaction_source_reference_prefix())));
        for retained_payload_field in ["payload", "compaction_envelope", "envelope", "bytes"] {
            assert!(
                listed_rows[0].get(retained_payload_field).is_none(),
                "MCP quarantine row exposed retained CompactionEnvelope field {retained_payload_field}"
            );
        }

        let redrive_arguments = json!({
            "quarantine_id": quarantine_id,
            "idempotency_key": compaction_redrive_idempotency_key
        });
        let requested = live_mcp_call(
            &mut mcp,
            deadline,
            834,
            "redrive_compaction_quarantine",
            redrive_arguments.clone(),
        )
        .await;
        let requested = successful_tool_observation(&requested, &[StatusCode::ACCEPTED]);
        assert_eq!(requested["data"]["id"], quarantine_id);
        let redrive_id = requested["data"]["redrive_id"]
            .as_str()
            .expect("controlled Compaction redrive identity")
            .to_owned();
        uuid::Uuid::parse_str(&redrive_id)
            .expect("canonical controlled Compaction redrive identity");

        let deduplicated = live_mcp_call(
            &mut mcp,
            deadline,
            835,
            "redrive_compaction_quarantine",
            redrive_arguments,
        )
        .await;
        let deduplicated = successful_tool_observation(&deduplicated, &[StatusCode::OK]);
        assert_eq!(deduplicated["data"]["id"], quarantine_id);
        assert_eq!(deduplicated["data"]["redrive_id"], redrive_id);

        let direct_redrive = deadline
            .run(
                TRACER_LOOPBACK_REQUEST_LIMIT,
                "direct HTTP Compaction redrive",
                direct
                    .post(format!(
                        "{}/api/compaction/quarantine/{quarantine_id}/redrive",
                        formation.endpoint()
                    ))
                    .header("Idempotency-Key", &compaction_redrive_idempotency_key)
                    .send(),
            )
            .await
            .expect("direct HTTP Compaction redrive response");
        let direct_redrive_status = direct_redrive.status();
        assert!(
            [StatusCode::OK, StatusCode::ACCEPTED].contains(&direct_redrive_status),
            "unexpected direct HTTP Compaction redrive status {direct_redrive_status}"
        );
        let direct_redrive = deadline
            .run(
                TRACER_LOOPBACK_REQUEST_LIMIT,
                "direct HTTP Compaction redrive body",
                direct_redrive.json::<Value>(),
            )
            .await
            .expect("decode direct HTTP Compaction redrive");
        assert_eq!(direct_redrive["id"], quarantine_id);
        assert_eq!(direct_redrive["redrive_id"], redrive_id);

        (*listed).clone()
    };

    let slice_observations = [
        (*submitted_patch).clone(),
        (*replay_links).clone(),
        compaction_observation,
    ];
    assert_live_facade_boundary(&mcp, formation.endpoint(), tools, &slice_observations);

    deadline
        .run(TRACER_SHUTDOWN_LIMIT, "MCP child shutdown", mcp.finish())
        .await;
    assert!(formation.relay_connected());
    formation.assert_alive();
    formation.finish(deadline).await;
}
