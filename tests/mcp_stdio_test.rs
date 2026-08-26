#![cfg(not(madsim))]

use std::{
    collections::VecDeque,
    convert::Infallible,
    os::unix::fs::PermissionsExt,
    process::Stdio,
    sync::{
        atomic::{AtomicBool, Ordering},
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
use testcontainers_modules::{
    minio::MinIO,
    nats::{Nats, NatsServerCmd},
    postgres::Postgres,
    testcontainers::{core::ExecCommand, runners::AsyncRunner, ContainerAsync, ImageExt},
};
use tickr_proto::installation::installation_bootstrap::Variant as InstallationVariant;
use tickr_proto::installation::{
    AuthenticatedBootstrap, AuthenticationMode, ControlPlaneEndpoints, FormationProfile,
    InstallationBootstrap, InstallationCredential, TenantTier, TickrLiteCompatibility,
    INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
};
use tickr_proto::{
    signal as sp, task as tc, workflow as wf, ConductorRelayMessage, EntityType, RelayDelivery,
    RelaySettlement, RelaySettlementState,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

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
}

impl McpChild {
    async fn spawn(
        cli_endpoint: Option<&str>,
        environment_endpoint: Option<&str>,
        bearer_token: Option<&str>,
    ) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        command
            .arg("mcp")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(endpoint) = cli_endpoint {
            command.arg("--api-endpoint").arg(endpoint);
        }
        if let Some(endpoint) = environment_endpoint {
            command.env(API_ENDPOINT_ENV, endpoint);
        }
        if let Some(bearer_token) = bearer_token {
            command.env(API_BEARER_TOKEN_ENV, bearer_token);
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
        }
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
        read_frame(&mut self.stdout).await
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
    assert_eq!(registry.len(), 23);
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
        Some(23)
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
    assert_eq!(registry.len(), 23);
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
    assert_eq!(tools["result"]["tools"].as_array().map(Vec::len), Some(23));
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

const TRACER_TIMEOUT: Duration = Duration::from_secs(240);
const TRACER_STATE_TIMEOUT: Duration = Duration::from_secs(60);
const TRACER_CONTROL_PLANE_TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TRACER_LOG_SEQUENCE: &str = "mcp-tracer:first\nmcp-tracer:second\n";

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
    tasks: Vec<TracerTaskProjection>,
}

#[derive(Default)]
struct TracerControlModel {
    workflow: Option<wf::WorkflowDefinition>,
    pending_trigger: Option<sp::Signal>,
    run: Option<TracerRunProjection>,
}

struct TracerControlState {
    connected: Arc<AtomicBool>,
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

fn materialize_tracer_trigger(
    model: &mut TracerControlModel,
    signal: sp::Signal,
) -> VecDeque<Bytes> {
    let Some(workflow) = model.workflow.clone() else {
        model.pending_trigger = Some(signal);
        return VecDeque::new();
    };
    let Some(sp::signal::Variant::Trigger(trigger)) = signal.variant else {
        return VecDeque::new();
    };
    let tasks = workflow
        .tasks
        .iter()
        .filter(|task| matches!(task.name.as_str(), "emit-known-log" | "wait-for-cancel"))
        .cloned()
        .map(|definition| TracerTaskProjection {
            definition,
            instance_id: uuid::Uuid::new_v4().to_string(),
            state: "Pending".to_owned(),
            executor_id: None,
        })
        .collect::<Vec<_>>();
    assert_eq!(tasks.len(), 2, "published tracer Workflow Task set");
    let scheduled_at = trigger
        .scheduled_at
        .filter(|scheduled_at| !scheduled_at.is_empty())
        .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
    model.run = Some(TracerRunProjection {
        workflow_id: workflow.id,
        workflow_version: workflow.version,
        instance_id: uuid::Uuid::new_v4().to_string(),
        signal_id: signal.signal_id,
        name: trigger
            .name
            .unwrap_or_else(|| "mcp-live-tracer-instance".to_owned()),
        state: "Running".to_owned(),
        scheduled_at,
        tasks,
    });
    let dispatch = tracer_dispatch(
        model.run.as_ref().expect("materialized tracer run"),
        "emit-known-log",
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
                Some(sp::signal::Variant::Cancel(_)) => {
                    let Some(run) = model.run.as_mut() else {
                        return VecDeque::new();
                    };
                    run.state = "Cancelled".to_owned();
                    let task = run
                        .tasks
                        .iter_mut()
                        .find(|task| task.definition.name == "wait-for-cancel")
                        .expect("cancellable tracer Task");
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
            let mut dispatch_later = false;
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
                    if task.definition.name == "emit-known-log" {
                        dispatch_later = true;
                    } else {
                        run.state = "Completed".to_owned();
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
            if dispatch_later {
                VecDeque::from([tracer_grpc_frame(tracer_dispatch(run, "wait-for-cancel"))])
            } else {
                VecDeque::new()
            }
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
    assert_eq!(
        headers.get(AUTHORIZATION),
        Some(&HeaderValue::from_static(
            "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ))
    );
    state.connected.store(true, Ordering::Release);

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
    let mut snapshot = instance_snapshot_fixture(&run.instance_id, "live", &run.state, &run.name);
    snapshot["workflow_id"] = Value::String(run.workflow_id.clone());
    snapshot["workflow_version"] = Value::from(run.workflow_version);
    snapshot["scheduled_at"] = Value::String(run.scheduled_at.clone());
    Json(snapshot).into_response()
}

struct TracerFormation {
    child: Child,
    endpoint: String,
    workflow_source: String,
    relay_connected: Arc<AtomicBool>,
    control_plane: JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl TracerFormation {
    async fn spawn() -> Self {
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

        let workloads = directory.path().join("workloads");
        std::fs::create_dir(&workloads).expect("create tracer workload flake");
        std::fs::write(workloads.join("flake.nix"), tracer_workload_flake())
            .expect("write tracer workload flake");
        std::fs::write(
            workloads.join("flake.lock"),
            include_str!("../examples/flake.lock"),
        )
        .expect("write locked tracer workload inputs");
        let workflow_source = tracer_workflow_source(&workloads);

        let relay_connected = Arc::new(AtomicBool::new(false));
        let control_state = Arc::new(TracerControlState {
            connected: Arc::clone(&relay_connected),
            model: Mutex::new(TracerControlModel::default()),
        });
        let control_listener = TcpListener::bind(("127.0.0.1", 0))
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
            .route(
                "/api/internal/events",
                get(|| async { Json(Vec::<Value>::new()) }),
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
        let setup = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
            .args(["setup", "--from"])
            .arg(&bootstrap_path)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", &config_home)
            .env("XDG_DATA_HOME", &installation_data_home)
            .output()
            .await
            .expect("setup MCP tracer Installation");
        assert!(
            setup.status.success(),
            "MCP tracer Installation setup failed: {}",
            String::from_utf8_lossy(&setup.stderr)
        );

        let migration = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
            .args(["migrate", "--formation", "tickr-lite"])
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", &config_home)
            .env("XDG_DATA_HOME", &installation_data_home)
            .env("TICKR_SQL_BACKEND", "sqlite")
            .env("TICKR_SQL_TOPOLOGY", "single-node")
            .env("TICKR_CONDUCTOR_SQLITE_URL", &sqlite_url)
            .output()
            .await
            .expect("run Tickr Lite migration");
        assert!(
            migration.status.success(),
            "Tickr Lite migration failed: {}",
            String::from_utf8_lossy(&migration.stderr)
        );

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
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .expect("launch independent Tickr Lite formation");

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .expect("build tracer readiness client");
        let readiness = timeout(Duration::from_secs(45), async {
            loop {
                if let Some(status) = child.try_wait().expect("inspect Tickr Lite tracer") {
                    panic!("Tickr Lite exited before readiness: {status}");
                }
                let ready = client
                    .get(format!("{endpoint}/health"))
                    .send()
                    .await
                    .map(|response| response.status() == StatusCode::OK)
                    .unwrap_or(false);
                if ready && relay_connected.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        if readiness.is_err() {
            let health = match client.get(format!("{endpoint}/health")).send().await {
                Ok(response) => {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    format!("{status}: {body}")
                }
                Err(error) => error.to_string(),
            };
            panic!(
                "Tickr Lite formation did not become ready: health={health}; relay_connected={}",
                relay_connected.load(Ordering::Acquire)
            );
        }

        Self {
            child,
            endpoint,
            workflow_source,
            relay_connected,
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

    async fn finish(&mut self) {
        self.child
            .start_kill()
            .expect("request Tickr Lite termination");
        timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("Tickr Lite did not terminate")
            .expect("wait for Tickr Lite");
        self.control_plane.abort();
    }
}

impl Drop for TracerFormation {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        self.control_plane.abort();
    }
}

trait TracerFormationHarness {
    fn endpoint(&self) -> &str;
    fn workflow_source(&self) -> &str;
    fn relay_connected(&self) -> bool;
    fn assert_alive(&mut self);
    async fn finish(&mut self);
}

impl TracerFormationHarness for TracerFormation {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn workflow_source(&self) -> &str {
        &self.workflow_source
    }

    fn relay_connected(&self) -> bool {
        self.relay_connected.load(Ordering::Acquire)
    }

    fn assert_alive(&mut self) {
        TracerFormation::assert_alive(self);
    }

    async fn finish(&mut self) {
        TracerFormation::finish(self).await;
    }
}

struct TracerProcess {
    label: &'static str,
    child: Child,
}

struct AllNatsTracerFormation {
    processes: Vec<TracerProcess>,
    endpoint: String,
    workflow_source: String,
    relay_connected: Arc<AtomicBool>,
    control_plane: JoinHandle<()>,
    _directory: tempfile::TempDir,
    _nats: ContainerAsync<Nats>,
    _postgres: ContainerAsync<Postgres>,
    _minio: ContainerAsync<MinIO>,
}

impl AllNatsTracerFormation {
    async fn spawn() -> Option<Self> {
        if !Command::new("nickel")
            .arg("--version")
            .output()
            .await
            .map(|output| output.status.success())
            .unwrap_or(false)
        {
            eprintln!("skipping all-NATS MCP tracer: nickel unavailable");
            return None;
        }

        let nats_command = NatsServerCmd::default().with_jetstream();
        let nats = match Nats::default()
            .with_tag("2.11.11")
            .with_cmd(&nats_command)
            .start()
            .await
        {
            Ok(container) => container,
            Err(error) => {
                eprintln!("skipping all-NATS MCP tracer: isolated NATS unavailable: {error}");
                return None;
            }
        };
        let nats_port = nats
            .get_host_port_ipv4(4222)
            .await
            .expect("map all-NATS tracer NATS port");
        let nats_url = format!("nats://127.0.0.1:{nats_port}");

        let postgres = match Postgres::default().with_tag("16-alpine").start().await {
            Ok(container) => container,
            Err(error) => {
                eprintln!("skipping all-NATS MCP tracer: isolated Postgres unavailable: {error}");
                return None;
            }
        };
        let postgres_port = postgres
            .get_host_port_ipv4(5432)
            .await
            .expect("map all-NATS tracer Postgres port");
        let postgres_url =
            format!("postgres://postgres:postgres@127.0.0.1:{postgres_port}/postgres");

        let minio = match MinIO::default().start().await {
            Ok(container) => container,
            Err(error) => {
                eprintln!("skipping all-NATS MCP tracer: isolated MinIO unavailable: {error}");
                return None;
            }
        };
        let mut create_bucket = minio
            .exec(ExecCommand::new(["mkdir", "-p", "/data/tickr-logs"]))
            .await
            .expect("create all-NATS tracer final-Log bucket");
        create_bucket
            .stdout_to_vec()
            .await
            .expect("read all-NATS tracer bucket command");
        assert_eq!(
            create_bucket
                .exit_code()
                .await
                .expect("MinIO bucket command"),
            Some(0),
            "create all-NATS tracer final-Log bucket"
        );
        let minio_port = minio
            .get_host_port_ipv4(9000)
            .await
            .expect("map all-NATS tracer MinIO port");
        let object_storage_url = format!("http://127.0.0.1:{minio_port}");

        let migration = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
            .arg("migrate")
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env_remove("TICKR_SQL_BACKEND")
            .env_remove("TICKR_SQL_TOPOLOGY")
            .env_remove("TICKR_CONDUCTOR_SQLITE_URL")
            .env("TICKR_CONDUCTOR_POSTGRES_URL", &postgres_url)
            .output()
            .await
            .expect("run all-NATS tracer migration");
        assert!(
            migration.status.success(),
            "all-NATS tracer migration failed: {}",
            String::from_utf8_lossy(&migration.stderr)
        );

        let directory = tempfile::tempdir().expect("create all-NATS MCP tracer directory");
        let workloads = directory.path().join("workloads");
        std::fs::create_dir(&workloads).expect("create all-NATS tracer workload flake");
        std::fs::write(workloads.join("flake.nix"), tracer_workload_flake())
            .expect("write all-NATS tracer workload flake");
        std::fs::write(
            workloads.join("flake.lock"),
            include_str!("../examples/flake.lock"),
        )
        .expect("write locked all-NATS tracer workload inputs");
        let workflow_source = tracer_workflow_source(&workloads);

        let relay_connected = Arc::new(AtomicBool::new(false));
        let control_state = Arc::new(TracerControlState {
            connected: Arc::clone(&relay_connected),
            model: Mutex::new(TracerControlModel::default()),
        });
        let control_listener = TcpListener::bind(("127.0.0.1", 0))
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
            .route(
                "/api/internal/events",
                get(|| async { Json(Vec::<Value>::new()) }),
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
            command.arg(subcommand);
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
            let child = command
                .spawn()
                .unwrap_or_else(|error| panic!("launch {label}: {error}"));
            processes.push(TracerProcess { label, child });
        }

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .expect("build all-NATS tracer readiness client");
        timeout(TRACER_TIMEOUT, async {
            loop {
                for process in &mut processes {
                    if let Some(status) = process
                        .child
                        .try_wait()
                        .unwrap_or_else(|error| panic!("inspect {}: {error}", process.label))
                    {
                        panic!("{} exited before readiness: {status}", process.label);
                    }
                }
                let api_ready = client
                    .get(format!("{endpoint}/health"))
                    .send()
                    .await
                    .ok()
                    .is_some_and(|response| response.status() == StatusCode::OK);
                let command_bus_ready =
                    match client.get(format!("{endpoint}/api/health")).send().await {
                        Ok(response) if response.status() == StatusCode::OK => response
                            .json::<Value>()
                            .await
                            .ok()
                            .is_some_and(|report| report["conductor"]["status"] == "healthy"),
                        _ => false,
                    };
                if api_ready && command_bus_ready && relay_connected.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("all-NATS tracer formation did not become ready");
        assert_eq!(
            processes.len(),
            3,
            "MCP must remain a separately launched opt-in process"
        );

        Some(Self {
            processes,
            endpoint,
            workflow_source,
            relay_connected,
            control_plane,
            _directory: directory,
            _nats: nats,
            _postgres: postgres,
            _minio: minio,
        })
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
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
}

impl TracerFormationHarness for AllNatsTracerFormation {
    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn workflow_source(&self) -> &str {
        &self.workflow_source
    }

    fn relay_connected(&self) -> bool {
        self.relay_connected.load(Ordering::Acquire)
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

    async fn finish(&mut self) {
        for process in &mut self.processes {
            process
                .child
                .start_kill()
                .unwrap_or_else(|error| panic!("request {} termination: {error}", process.label));
        }
        for process in &mut self.processes {
            timeout(Duration::from_secs(10), process.child.wait())
                .await
                .unwrap_or_else(|_| panic!("{} did not terminate", process.label))
                .unwrap_or_else(|error| panic!("wait for {}: {error}", process.label));
        }
        self.control_plane.abort();
    }
}

impl Drop for AllNatsTracerFormation {
    fn drop(&mut self) {
        for process in &mut self.processes {
            let _ = process.child.start_kill();
        }
        self.control_plane.abort();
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

async fn await_direct_http_state(
    client: &reqwest::Client,
    endpoint: &str,
    path: &str,
    description: &str,
    deadline: Duration,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    let mut last_observation = None;
    match timeout(deadline, async {
        loop {
            if let Ok(response) = client.get(format!("{endpoint}{path}")).send().await {
                if response.status() == StatusCode::OK {
                    if let Ok(value) = response.json::<Value>().await {
                        if predicate(&value) {
                            return value;
                        }
                        last_observation = Some(value);
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    {
        Ok(value) => value,
        Err(_) => panic!(
            "timed out awaiting direct HTTP state: {description}; last observation: {last_observation:?}"
        ),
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

fn rows(value: &Value) -> &[Value] {
    value.as_array().expect("bounded operation row array")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tickr_lite_mcp_tracer_registers_observes_logs_and_cancels_fresh_state() {
    run_mcp_tracer(TracerFormation::spawn().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_nats_mcp_tracer_matches_tickr_lite_protocol_and_fresh_state() {
    let Some(formation) = AllNatsTracerFormation::spawn().await else {
        return;
    };
    run_mcp_tracer(formation).await;
}

async fn run_mcp_tracer(mut formation: impl TracerFormationHarness) {
    let tracer_nonce = uuid::Uuid::new_v4();
    let trigger_idempotency_key = format!("trigger-{tracer_nonce}");
    let cancel_idempotency_key = format!("cancel-{tracer_nonce}");
    let direct = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .expect("build direct HTTP synchronization client");
    let mut mcp = McpChild::spawn(Some(formation.endpoint()), None, None).await;

    let initialized = mcp.initialize().await;
    assert_eq!(initialized["result"]["protocolVersion"], "2025-11-25");
    let listed_tools = mcp.list_tools(800).await;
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
    assert!(formation.workflow_source().len() < 512 * 1024);

    let registered = mcp
        .call_tool(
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
        TRACER_TIMEOUT,
        |value| {
            rows(value).iter().any(|row| {
                row["id"] == workflow_id && row["build_status"].as_str() == Some("Ready")
            })
        },
    )
    .await;

    let workflows = mcp
        .call_tool(802, "list_workflows", json!({"limit": 10}))
        .await;
    let workflows = successful_tool_observation(&workflows, &[StatusCode::OK]);
    assert_eq!(workflows["meta"]["truncated"], false);
    assert!(
        rows(&workflows["data"])
            .iter()
            .any(|row| row["id"] == workflow_id),
        "bounded Workflow list did not locate registered Workflow"
    );

    let triggered = mcp
        .call_tool(
            803,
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

    let direct_instances_path = format!("/api/workflows/{workflow_id}/instances?limit=10");
    let direct_instances = await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_instances_path,
        "triggered Workflow instance",
        TRACER_STATE_TIMEOUT,
        |value| !rows(value).is_empty(),
    )
    .await;
    let direct_instance_id = rows(&direct_instances)[0]["id"]
        .as_str()
        .expect("direct Workflow-instance identity")
        .to_owned();

    let instances = mcp
        .call_tool(
            804,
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

    let direct_tasks_path = format!("/api/workflows/instances/{instance_id}/tasks?limit=10");
    let direct_tasks = await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_tasks_path,
        "completed Log Task and cancellable later Task",
        TRACER_STATE_TIMEOUT,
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

    let initial_detail = mcp
        .call_tool(
            805,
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

    let tasks = mcp
        .call_tool(
            806,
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
        TRACER_STATE_TIMEOUT,
        |value| {
            let text = rows(&value["batches"])
                .iter()
                .filter_map(|batch| batch["text"].as_str())
                .collect::<String>();
            text.contains(TRACER_LOG_SEQUENCE) && value["marker_present"] == true
        },
    )
    .await;

    let logs = mcp
        .call_tool(
            807,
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

    let cancelled = mcp
        .call_tool(
            808,
            "cancel_workflow_instance",
            json!({
                "workflow_instance_id": instance_id,
                "idempotency_key": cancel_idempotency_key,
                "note": "complete MCP live tracer"
            }),
        )
        .await;
    successful_tool_observation(&cancelled, &[StatusCode::OK, StatusCode::ACCEPTED]);

    let direct_detail_path = format!("/api/workflows/instances/{instance_id}");
    await_direct_http_state(
        &direct,
        formation.endpoint(),
        &direct_detail_path,
        "canonical Workflow-instance cancellation",
        TRACER_STATE_TIMEOUT,
        |value| value["state"].as_str() == Some("Cancelled"),
    )
    .await;

    let final_detail = mcp
        .call_tool(
            809,
            "get_workflow_instance",
            json!({"workflow_instance_id": instance_id}),
        )
        .await;
    let final_detail = successful_tool_observation(&final_detail, &[StatusCode::OK]);
    assert_eq!(final_detail["data"]["id"], instance_id);
    assert_eq!(final_detail["data"]["state"], "Cancelled");
    assert_ne!(final_detail["data"]["state"], initial_state);
    let final_observed_at = chrono::DateTime::parse_from_rfc3339(
        final_detail["observed_at"]
            .as_str()
            .expect("final observation time"),
    )
    .expect("final RFC 3339 observation time");
    assert!(final_observed_at >= initial_observed_at);

    mcp.finish().await;
    assert!(formation.relay_connected());
    formation.assert_alive();
    formation.finish().await;
}
