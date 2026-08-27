use std::{borrow::Cow, env, future::Future, io, net::IpAddr, sync::Arc, time::Duration};

use anyhow::{bail, Context, Result};
use reqwest::{redirect::Policy, Client, StatusCode, Url};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ErrorCode, Implementation,
        JsonObject, ListToolsResult, PaginatedRequestParams, ProtocolVersion, ServerCapabilities,
        ServerInfo, Tool, ToolAnnotations,
    },
    service::RequestContext,
    transport::stdio,
    ErrorData, RoleServer, ServerHandler, ServiceExt,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

const SUPPORTED_PROTOCOL_VERSIONS: &[ProtocolVersion] = &[ProtocolVersion::V_2025_11_25];
const DEFAULT_API_ENDPOINT: &str = "http://127.0.0.1:6000";
const API_ENDPOINT_ENV: &str = "TICKR_MCP_API_ENDPOINT";
const API_BEARER_TOKEN_ENV: &str = "TICKR_MCP_API_BEARER_TOKEN";
const OPENAPI_ROUTE: &str = "/api-docs/openapi.json";
const REGISTER_ROUTE: &str = "/api/workflows/register";
const LIST_WORKFLOWS_ROUTE: &str = "/api/workflows";
const TRIGGER_ROUTE_SUFFIX: &str = "trigger";
const WORKFLOW_INSTANCES_ROUTE_SUFFIX: &str = "instances";
const CANCEL_ROUTE_SUFFIX: &str = "cancel";
const WORKFLOW_CALENDAR_ROUTE_SUFFIX: &str = "calendar";
const WORKFLOW_ACTIVATE_ROUTE: &str = "/api/workflows/{workflow_id}/activate";
const WORKFLOW_DEACTIVATE_ROUTE: &str = "/api/workflows/{workflow_id}/deactivate";
const WORKFLOW_STATUS_RESPONSE_SCHEMA: &str = "#/components/schemas/WorkflowStatusResponse";
const TERMINAL_WORKFLOW_INSTANCES_ROUTE: &str = "/api/runs";
const SIGNAL_ROUTE: &str = "/api/signals/{signal_id}";
const WORKFLOW_INSTANCE_CONTEXT_ROUTE: &str = "/api/workflows/instances/{id}/context";
const WORKFLOW_INSTANCE_EVENTS_ROUTE: &str = "/api/workflows/instances/{id}/events";
const TASK_INSTANCE_EVENTS_ROUTE: &str =
    "/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events";
const TASK_CANCEL_ROUTE: &str = "/api/workflows/instances/{id}/tasks/{task_id}/cancel";
const REPLAY_ROUTE: &str = "/api/workflows/instances/{id}/replay";
const REPLAY_LIST_ROUTE: &str = "/api/workflows/instances/{id}/replays";
const PATCH_ROUTE: &str = "/api/workflows/instances/{id}/patch";
const PATCH_STATUS_ROUTE: &str = "/api/patches/{patch_id}";
const PATCH_SOURCE_ROUTE: &str = "/api/patches/{patch_key}/source";
const COMPACTION_QUARANTINE_ROUTE: &str = "/api/compaction/quarantine";
const COMPACTION_REDRIVE_ROUTE: &str = "/api/compaction/quarantine/{id}/redrive";

#[derive(Clone, Copy)]
struct CompatibilityParameter {
    name: &'static str,
    location: &'static str,
    required: Option<bool>,
    schema_type: Option<&'static str>,
    min_length: Option<u64>,
    max_length: Option<u64>,
}

const fn query_parameter(name: &'static str) -> CompatibilityParameter {
    CompatibilityParameter {
        name,
        location: "query",
        required: None,
        schema_type: None,
        min_length: None,
        max_length: None,
    }
}

const fn optional_string_header(name: &'static str) -> CompatibilityParameter {
    CompatibilityParameter {
        name,
        location: "header",
        required: Some(false),
        schema_type: Some("string"),
        min_length: None,
        max_length: None,
    }
}

const fn required_bounded_string_header(
    name: &'static str,
    min_length: u64,
    max_length: u64,
) -> CompatibilityParameter {
    CompatibilityParameter {
        name,
        location: "header",
        required: Some(true),
        schema_type: Some("string"),
        min_length: Some(min_length),
        max_length: Some(max_length),
    }
}

const COMPACTION_QUARANTINE_QUERY_PARAMETERS: &[CompatibilityParameter] = &[
    query_parameter("state"),
    query_parameter("cursor"),
    query_parameter("limit"),
];
const COMPACTION_REDRIVE_PARAMETERS: &[CompatibilityParameter] =
    &[required_bounded_string_header("Idempotency-Key", 1, 200)];
const COMPACTION_QUARANTINE_STATES: &[&str] = &[
    "quarantined",
    "redrive-pending",
    "redriving",
    "recovered",
    "redrive-failed",
];
const WORKFLOW_EVENT_QUERY_PARAMETERS: &[CompatibilityParameter] = &[
    query_parameter("occurred_after"),
    query_parameter("occurred_before"),
    query_parameter("category"),
    query_parameter("event_type"),
    query_parameter("attention"),
    query_parameter("workflow_id"),
    query_parameter("task_instance_id"),
    query_parameter("edge_id"),
    query_parameter("signal_id"),
    query_parameter("patch_id"),
    query_parameter("cursor"),
];
const TASK_EVENT_QUERY_PARAMETERS: &[CompatibilityParameter] = &[
    query_parameter("occurred_after"),
    query_parameter("occurred_before"),
    query_parameter("category"),
    query_parameter("event_type"),
    query_parameter("attention"),
    query_parameter("workflow_id"),
    query_parameter("edge_id"),
    query_parameter("signal_id"),
    query_parameter("patch_id"),
    query_parameter("cursor"),
];
const EVENT_CATEGORIES: &[&str] = &["Workflow", "Task", "Gate"];
const EVENT_TYPES: &[&str] = &[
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
    "GateTimeoutFired",
];
const EVENT_ATTENTION_VALUES: &[&str] = &["Success", "Failure", "Cancellation", "Waiting"];
const RESULT_TRUNCATED_HEADER: &str = "x-tickr-result-truncated";
const LIVE_DATA_AVAILABLE_HEADER: &str = "x-live-data-available";
const EXPECTED_API_MAJOR: u64 = 0;
const EXPECTED_API_MINOR: u64 = 2;

type SuccessfulResponseValidator = fn(StatusCode, &[u8], &Value, Option<&str>) -> bool;

#[derive(Clone, Copy)]
struct OperationAnnotations {
    read_only: bool,
    destructive: bool,
    idempotent: bool,
    open_world: bool,
}

#[derive(Clone, Copy)]
struct CompatibilityRequirement {
    path: &'static str,
    method: &'static str,
    required_parameters: &'static [CompatibilityParameter],
}

#[derive(Clone, Copy)]
enum InputValidator {
    RegisterWorkflow,
    ListWorkflows,
    GetWorkflow,
    GetWorkflowCalendar,
    ListTerminalWorkflowInstances,
    GetSignal,
    GetWorkflowInstanceContext,
    ListWorkflowInstanceEvents,
    ListTaskInstanceEvents,
    TriggerWorkflow,
    ListWorkflowInstances,
    GetWorkflowInstance,
    ListTaskInstances,
    GetTaskLogs,
    CancelWorkflowInstance,
    CancelTask,
    ReplayWorkflowInstance,
    ListWorkflowInstanceReplays,
    PatchWorkflowInstance,
    GetPatchStatus,
    GetPatchSource,
    ListCompactionQuarantine,
    RedriveCompactionQuarantine,
    ActivateWorkflow,
    DeactivateWorkflow,
}

#[derive(Clone, Copy)]
enum OperationDispatch {
    RegisterWorkflow,
    ListWorkflows,
    GetWorkflow,
    GetWorkflowCalendar,
    ListTerminalWorkflowInstances,
    GetSignal,
    GetWorkflowInstanceContext,
    ListWorkflowInstanceEvents,
    ListTaskInstanceEvents,
    TriggerWorkflow,
    ListWorkflowInstances,
    GetWorkflowInstance,
    ListTaskInstances,
    GetTaskLogs,
    CancelWorkflowInstance,
    CancelTask,
    ReplayWorkflowInstance,
    ListWorkflowInstanceReplays,
    PatchWorkflowInstance,
    GetPatchStatus,
    GetPatchSource,
    ListCompactionQuarantine,
    RedriveCompactionQuarantine,
    ActivateWorkflow,
    DeactivateWorkflow,
}

enum OperationArguments {
    RegisterWorkflow(RegisterWorkflowArguments),
    ListWorkflows(ListWorkflowsArguments),
    GetWorkflow(GetWorkflowArguments),
    GetWorkflowCalendar(GetWorkflowCalendarArguments),
    ListTerminalWorkflowInstances(ListTerminalWorkflowInstancesArguments),
    GetSignal(GetSignalArguments),
    GetWorkflowInstanceContext(GetWorkflowInstanceContextArguments),
    ListWorkflowInstanceEvents(ScopedEventsArguments),
    ListTaskInstanceEvents(ScopedEventsArguments),
    TriggerWorkflow(TriggerWorkflowArguments),
    ListWorkflowInstances(ListWorkflowInstancesArguments),
    GetWorkflowInstance(GetWorkflowInstanceArguments),
    ListTaskInstances(ListTaskInstancesArguments),
    GetTaskLogs(GetTaskLogsArguments),
    CancelWorkflowInstance(CancelWorkflowInstanceArguments),
    CancelTask(CancelTaskArguments),
    ReplayWorkflowInstance(ReplayWorkflowInstanceArguments),
    ListWorkflowInstanceReplays(ListWorkflowInstanceReplaysArguments),
    PatchWorkflowInstance(PatchWorkflowInstanceArguments),
    GetPatchStatus(GetPatchStatusArguments),
    GetPatchSource(GetPatchSourceArguments),
    ListCompactionQuarantine(ListCompactionQuarantineArguments),
    RedriveCompactionQuarantine(RedriveCompactionQuarantineArguments),
    ActivateWorkflow(WorkflowStatusArguments),
    DeactivateWorkflow(WorkflowStatusArguments),
}

impl InputValidator {
    fn validate(
        self,
        request: CallToolRequestParams,
    ) -> std::result::Result<OperationArguments, CallToolResult> {
        match self {
            Self::RegisterWorkflow => validate_register_workflow_arguments(request)
                .map(OperationArguments::RegisterWorkflow),
            Self::ListWorkflows => {
                validate_list_workflows_arguments(request).map(OperationArguments::ListWorkflows)
            }
            Self::GetWorkflow => {
                validate_get_workflow_arguments(request).map(OperationArguments::GetWorkflow)
            }
            Self::GetWorkflowCalendar => validate_get_workflow_calendar_arguments(request)
                .map(OperationArguments::GetWorkflowCalendar),
            Self::ListTerminalWorkflowInstances => {
                validate_list_terminal_workflow_instances_arguments(request)
                    .map(OperationArguments::ListTerminalWorkflowInstances)
            }
            Self::GetSignal => {
                validate_get_signal_arguments(request).map(OperationArguments::GetSignal)
            }
            Self::GetWorkflowInstanceContext => {
                validate_get_workflow_instance_context_arguments(request)
                    .map(OperationArguments::GetWorkflowInstanceContext)
            }
            Self::ListWorkflowInstanceEvents => validate_scoped_events_arguments(request, false)
                .map(OperationArguments::ListWorkflowInstanceEvents),
            Self::ListTaskInstanceEvents => validate_scoped_events_arguments(request, true)
                .map(OperationArguments::ListTaskInstanceEvents),
            Self::TriggerWorkflow => validate_trigger_workflow_arguments(request)
                .map(OperationArguments::TriggerWorkflow),
            Self::ListWorkflowInstances => validate_list_workflow_instances_arguments(request)
                .map(OperationArguments::ListWorkflowInstances),
            Self::GetWorkflowInstance => validate_get_workflow_instance_arguments(request)
                .map(OperationArguments::GetWorkflowInstance),
            Self::ListTaskInstances => validate_list_task_instances_arguments(request)
                .map(OperationArguments::ListTaskInstances),
            Self::GetTaskLogs => {
                validate_get_task_logs_arguments(request).map(OperationArguments::GetTaskLogs)
            }
            Self::CancelWorkflowInstance => validate_cancel_workflow_instance_arguments(request)
                .map(OperationArguments::CancelWorkflowInstance),
            Self::CancelTask => {
                validate_cancel_task_arguments(request).map(OperationArguments::CancelTask)
            }
            Self::ReplayWorkflowInstance => validate_replay_workflow_instance_arguments(request)
                .map(OperationArguments::ReplayWorkflowInstance),
            Self::ListWorkflowInstanceReplays => {
                validate_list_workflow_instance_replays_arguments(request)
                    .map(OperationArguments::ListWorkflowInstanceReplays)
            }
            Self::PatchWorkflowInstance => validate_patch_workflow_instance_arguments(request)
                .map(OperationArguments::PatchWorkflowInstance),
            Self::GetPatchStatus => {
                validate_get_patch_status_arguments(request).map(OperationArguments::GetPatchStatus)
            }
            Self::GetPatchSource => {
                validate_get_patch_source_arguments(request).map(OperationArguments::GetPatchSource)
            }
            Self::ListCompactionQuarantine => {
                validate_list_compaction_quarantine_arguments(request)
                    .map(OperationArguments::ListCompactionQuarantine)
            }
            Self::RedriveCompactionQuarantine => {
                validate_redrive_compaction_quarantine_arguments(request)
                    .map(OperationArguments::RedriveCompactionQuarantine)
            }
            Self::ActivateWorkflow => {
                validate_workflow_status_arguments(request, "activate_workflow")
                    .map(OperationArguments::ActivateWorkflow)
            }
            Self::DeactivateWorkflow => {
                validate_workflow_status_arguments(request, "deactivate_workflow")
                    .map(OperationArguments::DeactivateWorkflow)
            }
        }
    }
}

#[derive(Clone, Copy)]
struct OperationCatalogEntry {
    name: &'static str,
    description: &'static str,
    annotations: OperationAnnotations,
    input_schema: fn() -> JsonObject,
    input_validator: InputValidator,
    compatibility: Option<CompatibilityRequirement>,
    dispatch: Option<OperationDispatch>,
    success_validator: SuccessfulResponseValidator,
}

const OPERATION_CATALOG: &[OperationCatalogEntry] = &[
    OperationCatalogEntry {
        name: "register_workflow",
        description: "Registers Workflow through the API component and mutates Data-plane state by potentially queuing a build. Registration has no Idempotency-Key semantics. The facade sends the mutation once and never retries automatically.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: false,
            open_world: true,
        },
        input_schema: register_input_schema,
        input_validator: InputValidator::RegisterWorkflow,
        compatibility: Some(CompatibilityRequirement { path: REGISTER_ROUTE, method: "post", required_parameters: &[] }),
        dispatch: Some(OperationDispatch::RegisterWorkflow),
        success_validator: register_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_workflows",
        description: "Lists one fresh bounded canonical Workflow projection through the API component. This is read-only, performs no polling, and reports known truncation in result metadata.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_workflows_input_schema,
        input_validator: InputValidator::ListWorkflows,
        compatibility: Some(CompatibilityRequirement { path: LIST_WORKFLOWS_ROUTE, method: "get", required_parameters: &[query_parameter("limit")] }),
        dispatch: Some(OperationDispatch::ListWorkflows),
        success_validator: list_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "trigger_workflow",
        description: "Triggers a Workflow through the API component and mutates Data-plane state. A caller-supplied Idempotency-Key is required; reuse the same key for explicit retries. The facade sends the mutation once and never retries automatically.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: true,
            open_world: true,
        },
        input_schema: trigger_workflow_input_schema,
        input_validator: InputValidator::TriggerWorkflow,
        compatibility: Some(CompatibilityRequirement { path: "/api/workflows/{workflow_id}/trigger", method: "post", required_parameters: &[] }),
        dispatch: Some(OperationDispatch::TriggerWorkflow),
        success_validator: trigger_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_workflow_instances",
        description: "Lists one fresh bounded canonical newest-first Workflow-instance projection through the API component. This read-only tool performs no polling and independently reports known truncation and live-data availability.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_workflow_instances_input_schema,
        input_validator: InputValidator::ListWorkflowInstances,
        compatibility: Some(CompatibilityRequirement { path: "/api/workflows/{id}/instances", method: "get", required_parameters: &[query_parameter("limit")] }),
        dispatch: Some(OperationDispatch::ListWorkflowInstances),
        success_validator: list_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_workflow_instance",
        description: "Gets one fresh complete canonical Instance snapshot through the API component. This read-only tool performs one detail read without polling, caching, or graph clipping; oversized snapshots fail explicitly.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_workflow_instance_input_schema,
        input_validator: InputValidator::GetWorkflowInstance,
        compatibility: Some(CompatibilityRequirement { path: "/api/workflows/instances/{id}", method: "get", required_parameters: &[] }),
        dispatch: Some(OperationDispatch::GetWorkflowInstance),
        success_validator: instance_snapshot_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_task_instances",
        description: "Lists one fresh bounded canonical Task-instance projection through the API component. This read-only tool preserves every Task-instance field and API ordering without adapter sorting or polling, and reports truncation independently from live-data availability.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_task_instances_input_schema,
        input_validator: InputValidator::ListTaskInstances,
        compatibility: Some(CompatibilityRequirement { path: "/api/workflows/instances/{id}/tasks", method: "get", required_parameters: &[query_parameter("limit")] }),
        dispatch: Some(OperationDispatch::ListTaskInstances),
        success_validator: list_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_task_logs",
        description: "Reads one fresh bounded tail page of one Task instance's Logs through the API component. This read-only tool preserves Log batches and terminal metadata without full-content download, cursor polling, hidden polling, or clipping.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_task_logs_input_schema,
        input_validator: InputValidator::GetTaskLogs,
        compatibility: Some(CompatibilityRequirement { path: "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs", method: "get", required_parameters: &[] }),
        dispatch: Some(OperationDispatch::GetTaskLogs),
        success_validator: task_log_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "cancel_workflow_instance",
        description: "Cancels one Workflow instance through the API component and mutates Data-plane state. A caller-supplied Idempotency-Key is required; reuse the same key for explicit retries. The facade sends the mutation once and never retries automatically.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: true,
            open_world: true,
        },
        input_schema: cancel_workflow_instance_input_schema,
        input_validator: InputValidator::CancelWorkflowInstance,
        compatibility: Some(CompatibilityRequirement { path: "/api/workflows/instances/{id}/cancel", method: "post", required_parameters: &[] }),
        dispatch: Some(OperationDispatch::CancelWorkflowInstance),
        success_validator: cancel_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_workflow",
        description: "Reads one exact Workflow definition through the API component. This read-only tool performs one fresh detail GET without polling or caching and preserves the complete public definition, including authored Nickel source; oversized definitions fail atomically.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_workflow_input_schema,
        input_validator: InputValidator::GetWorkflow,
        compatibility: Some(CompatibilityRequirement {
            path: "/api/workflows/{workflow_id}",
            method: "get",
            required_parameters: &[query_parameter("version")],
        }),
        dispatch: Some(OperationDispatch::GetWorkflow),
        success_validator: workflow_detail_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_workflow_calendar",
        description: "Reads one Workflow's bounded calendar year through one fresh API component GET. This read-only tool preserves the canonical IANA timezone projection and performs no polling or follow-up reads.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_workflow_calendar_input_schema,
        input_validator: InputValidator::GetWorkflowCalendar,
        compatibility: Some(CompatibilityRequirement {
            path: "/api/workflows/{id}/calendar",
            method: "get",
            required_parameters: &[query_parameter("year"), query_parameter("tz")],
        }),
        dispatch: Some(OperationDispatch::GetWorkflowCalendar),
        success_validator: workflow_calendar_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_terminal_workflow_instances",
        description: "Reads one fresh bounded canonical terminal Workflow-instance page through API component. This read-only tool preserves filters, ordering, and opaque continuation without polling or claiming complete snapshot-consistent history.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_terminal_workflow_instances_input_schema,
        input_validator: InputValidator::ListTerminalWorkflowInstances,
        compatibility: Some(CompatibilityRequirement {
            path: TERMINAL_WORKFLOW_INSTANCES_ROUTE,
            method: "get",
            required_parameters: &[
                query_parameter("workflow_id"),
                query_parameter("state"),
                query_parameter("scheduled_from"),
                query_parameter("scheduled_to"),
                query_parameter("cursor"),
                query_parameter("limit"),
            ],
        }),
        dispatch: Some(OperationDispatch::ListTerminalWorkflowInstances),
        success_validator: terminal_workflow_instances_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_signal",
        description: "Reads one Signal's canonical audit status through one fresh API component GET. This read-only tool preserves Trigger, Wakeup, and Cancel status fields without polling or follow-up reads.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_signal_input_schema,
        input_validator: InputValidator::GetSignal,
        compatibility: Some(CompatibilityRequirement {
            path: SIGNAL_ROUTE,
            method: "get",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::GetSignal),
        success_validator: signal_status_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_workflow_instance_context",
        description: "Reads one Workflow instance's complete canonical tickr-ctx scope projection through one fresh API component GET. This read-only tool preserves storage and per-scope availability without polling, caching, or follow-up reads.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_workflow_instance_context_input_schema,
        input_validator: InputValidator::GetWorkflowInstanceContext,
        compatibility: Some(CompatibilityRequirement {
            path: WORKFLOW_INSTANCE_CONTEXT_ROUTE,
            method: "get",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::GetWorkflowInstanceContext),
        success_validator: workflow_instance_context_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_workflow_instance_events",
        description: "Reads one fresh cursor-bounded Server event page for one Workflow instance through the scoped API component route. This read-only tool preserves canonical filters, API order, page fields, and projection unavailability without polling, caching, or client-side post-filtering.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_workflow_instance_events_input_schema,
        input_validator: InputValidator::ListWorkflowInstanceEvents,
        compatibility: Some(CompatibilityRequirement {
            path: WORKFLOW_INSTANCE_EVENTS_ROUTE,
            method: "get",
            required_parameters: WORKFLOW_EVENT_QUERY_PARAMETERS,
        }),
        dispatch: Some(OperationDispatch::ListWorkflowInstanceEvents),
        success_validator: event_history_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_task_instance_events",
        description: "Reads one fresh cursor-bounded Server event page for one Task instance under its required Workflow-instance parent through API component. This read-only tool preserves canonical filters, API order, page fields, and projection unavailability without polling, caching, or client-side post-filtering.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_task_instance_events_input_schema,
        input_validator: InputValidator::ListTaskInstanceEvents,
        compatibility: Some(CompatibilityRequirement {
            path: TASK_INSTANCE_EVENTS_ROUTE,
            method: "get",
            required_parameters: TASK_EVENT_QUERY_PARAMETERS,
        }),
        dispatch: Some(OperationDispatch::ListTaskInstanceEvents),
        success_validator: event_history_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "cancel_task",
        description: "Cancels one canonical Task within one Workflow instance through API component and mutates Data-plane state. Caller-supplied Idempotency-Key is required; reuse the same key for explicit retries. The facade sends the mutation once and never retries automatically.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: true,
            open_world: true,
        },
        input_schema: cancel_task_input_schema,
        input_validator: InputValidator::CancelTask,
        compatibility: Some(CompatibilityRequirement {
            path: TASK_CANCEL_ROUTE,
            method: "post",
            required_parameters: &[optional_string_header("Idempotency-Key")],
        }),
        dispatch: Some(OperationDispatch::CancelTask),
        success_validator: cancel_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "replay_workflow_instance",
        description: "Replays one terminal Workflow instance through the canonical API component pipeline and mutates Data-plane state. Caller-supplied idempotency key converges explicit same-key retries; facade sends one mutation and never retries automatically.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: true,
            open_world: true,
        },
        input_schema: replay_workflow_instance_input_schema,
        input_validator: InputValidator::ReplayWorkflowInstance,
        compatibility: Some(CompatibilityRequirement {
            path: REPLAY_ROUTE,
            method: "post",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::ReplayWorkflowInstance),
        success_validator: replay_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_workflow_instance_replays",
        description: "Lists one terminal Workflow instance's canonical newest-first replay reverse links through one fresh API component GET. This read-only tool performs no polling, caching, source-state preflight, or follow-up read.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_workflow_instance_replays_input_schema,
        input_validator: InputValidator::ListWorkflowInstanceReplays,
        compatibility: Some(CompatibilityRequirement {
            path: REPLAY_LIST_ROUTE,
            method: "get",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::ListWorkflowInstanceReplays),
        success_validator: replay_list_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "patch_workflow_instance",
        description: "Submits authored Nickel Patch source for one Workflow instance through the canonical asynchronous API pipeline. This destructive mutation is non-idempotent, accepts no idempotency key, and is sent exactly once without automatic retry after ambiguous transport failure.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: false,
            open_world: true,
        },
        input_schema: patch_workflow_instance_input_schema,
        input_validator: InputValidator::PatchWorkflowInstance,
        compatibility: Some(CompatibilityRequirement {
            path: PATCH_ROUTE,
            method: "post",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::PatchWorkflowInstance),
        success_validator: patch_submission_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_patch_status",
        description: "Reads one Patch's durable asynchronous lifecycle through one fresh API component GET. This read-only tool performs no polling, retry, caching, or follow-up read.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_patch_status_input_schema,
        input_validator: InputValidator::GetPatchStatus,
        compatibility: Some(CompatibilityRequirement {
            path: PATCH_STATUS_ROUTE,
            method: "get",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::GetPatchStatus),
        success_validator: patch_status_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "get_patch_source",
        description: "Reads one Patch's complete retained authored source by durable Patch key through one fresh API component GET. This read-only tool never clips source, polls, retries, caches, or performs a follow-up read.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: get_patch_source_input_schema,
        input_validator: InputValidator::GetPatchSource,
        compatibility: Some(CompatibilityRequirement {
            path: PATCH_SOURCE_ROUTE,
            method: "get",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::GetPatchSource),
        success_validator: patch_source_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "list_compaction_quarantine",
        description: "Reads one fresh tenant-scoped cursor-bounded Compaction-quarantine page through the API component. This read-only tool preserves lifecycle and bounded failure evidence without decoding opaque continuation or exposing retained CompactionEnvelope bytes.",
        annotations: OperationAnnotations {
            read_only: true,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: list_compaction_quarantine_input_schema,
        input_validator: InputValidator::ListCompactionQuarantine,
        compatibility: Some(CompatibilityRequirement {
            path: COMPACTION_QUARANTINE_ROUTE,
            method: "get",
            required_parameters: COMPACTION_QUARANTINE_QUERY_PARAMETERS,
        }),
        dispatch: Some(OperationDispatch::ListCompactionQuarantine),
        success_validator: compaction_quarantine_page_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "redrive_compaction_quarantine",
        description: "Requests redrive of one Compaction-quarantine record through exactly one canonical API component POST. This destructive mutation uses the caller's Idempotency-Key for explicit same-key retries and is never retried automatically after ambiguous failure.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: true,
            idempotent: true,
            open_world: true,
        },
        input_schema: redrive_compaction_quarantine_input_schema,
        input_validator: InputValidator::RedriveCompactionQuarantine,
        compatibility: Some(CompatibilityRequirement {
            path: COMPACTION_REDRIVE_ROUTE,
            method: "post",
            required_parameters: COMPACTION_REDRIVE_PARAMETERS,
        }),
        dispatch: Some(OperationDispatch::RedriveCompactionQuarantine),
        success_validator: compaction_redrive_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "activate_workflow",
        description: "Activates one Workflow through exactly one acknowledged API component status-version POST. This state-changing, non-destructive, idempotent tool sends no body or idempotency key and never retries, polls, or performs follow-up reads.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: workflow_status_input_schema,
        input_validator: InputValidator::ActivateWorkflow,
        compatibility: Some(CompatibilityRequirement {
            path: WORKFLOW_ACTIVATE_ROUTE,
            method: "post",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::ActivateWorkflow),
        success_validator: activate_workflow_success_response_is_valid,
    },
    OperationCatalogEntry {
        name: "deactivate_workflow",
        description: "Deactivates one Workflow through exactly one acknowledged API component status-version POST. This state-changing, non-destructive, idempotent tool sends no body or idempotency key and never retries, polls, or performs follow-up reads; existing Workflow instances continue.",
        annotations: OperationAnnotations {
            read_only: false,
            destructive: false,
            idempotent: true,
            open_world: true,
        },
        input_schema: workflow_status_input_schema,
        input_validator: InputValidator::DeactivateWorkflow,
        compatibility: Some(CompatibilityRequirement {
            path: WORKFLOW_DEACTIVATE_ROUTE,
            method: "post",
            required_parameters: &[],
        }),
        dispatch: Some(OperationDispatch::DeactivateWorkflow),
        success_validator: deactivate_workflow_success_response_is_valid,
    },
];

fn build_tool(operation: &OperationCatalogEntry) -> Tool {
    Tool::new(
        operation.name,
        operation.description,
        Arc::<JsonObject>::new((operation.input_schema)()),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(operation.annotations.read_only)
            .destructive(operation.annotations.destructive)
            .idempotent(operation.annotations.idempotent)
            .open_world(operation.annotations.open_world),
    )
}

fn validate_operation_catalog(catalog: &[OperationCatalogEntry]) -> Result<()> {
    for (index, operation) in catalog.iter().enumerate() {
        if catalog[..index]
            .iter()
            .any(|earlier| earlier.name == operation.name)
        {
            bail!(
                "MCP operation catalog contains duplicate tool name {}",
                operation.name
            );
        }
        if operation.dispatch.is_none() {
            bail!(
                "MCP operation catalog entry {} is missing dispatch",
                operation.name
            );
        }
        let Some(requirement) = operation.compatibility else {
            bail!(
                "MCP operation catalog entry {} is missing compatibility requirement",
                operation.name
            );
        };
        if catalog[..index].iter().any(|earlier| {
            earlier.compatibility.is_some_and(|candidate| {
                candidate.method == requirement.method && candidate.path == requirement.path
            })
        }) {
            bail!(
                "MCP operation catalog contains duplicate canonical operation {} {}",
                requirement.method,
                requirement.path
            );
        }
    }
    Ok(())
}
const MAX_NICKEL_SOURCE_BYTES: usize = 512 * 1024;
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_PUBLIC_ERROR_MESSAGE_BYTES: usize = 4 * 1024;
const MAX_ENCODED_RESULT_BYTES: usize = 512 * 1024;
const PUBLIC_ERROR_CODES: &[&str] = &[
    "invalid_input",
    "unauthenticated",
    "forbidden",
    "not_found",
    "conflict",
    "timeout",
    "api_unavailable",
    "incompatible_api",
    "response_too_large",
    "invalid_api_response",
    "internal",
];

#[derive(clap::Args)]
pub struct McpArgs {
    /// API component endpoint. Overrides TICKR_MCP_API_ENDPOINT.
    #[arg(long, value_name = "URL")]
    api_endpoint: Option<String>,
}

#[derive(Clone)]
struct McpFacade {
    client: Client,
    openapi_url: Url,
    api_endpoint: Url,
    register_url: Url,
    workflow_list_url: Url,
    bearer_token: Option<Arc<str>>,
    tools: Arc<[Tool]>,
    compatibility: Arc<OnceCell<ApiCompatibility>>,
}

#[derive(Clone, Copy)]
enum ApiCompatibility {
    Compatible,
    Incompatible,
}

#[derive(Clone, Copy)]
enum EventHistoryScope {
    WorkflowInstance,
    TaskInstance,
}

impl McpFacade {
    fn from_process(args: McpArgs) -> Result<Self> {
        validate_operation_catalog(OPERATION_CATALOG)?;
        let environment_endpoint = optional_environment(API_ENDPOINT_ENV)?;
        let endpoint = args
            .api_endpoint
            .or(environment_endpoint)
            .unwrap_or_else(|| DEFAULT_API_ENDPOINT.to_owned());
        let bearer_token = optional_environment(API_BEARER_TOKEN_ENV)?
            .filter(|value| !value.is_empty())
            .map(Arc::<str>::from);

        let endpoint =
            Url::parse(&endpoint).map_err(|_| anyhow::anyhow!("MCP API endpoint invalid"))?;
        validate_endpoint(&endpoint)?;
        let openapi_url = endpoint
            .join(OPENAPI_ROUTE)
            .map_err(|_| anyhow::anyhow!("MCP API endpoint cannot form OpenAPI route"))?;
        let register_url = endpoint
            .join(REGISTER_ROUTE)
            .map_err(|_| anyhow::anyhow!("MCP API endpoint cannot form Register route"))?;
        let workflow_list_url = endpoint
            .join(LIST_WORKFLOWS_ROUTE)
            .map_err(|_| anyhow::anyhow!("MCP API endpoint cannot form Workflow list route"))?;
        let client = Client::builder()
            .redirect(Policy::none())
            .timeout(HTTP_TIMEOUT)
            .build()
            .context("building MCP API client")?;

        Ok(Self {
            client,
            openapi_url,
            api_endpoint: endpoint,
            register_url,
            workflow_list_url,
            bearer_token,
            tools: OPERATION_CATALOG
                .iter()
                .map(build_tool)
                .collect::<Vec<_>>()
                .into(),
            compatibility: Arc::new(OnceCell::new()),
        })
    }

    async fn compatibility_failure(&self) -> Option<CallToolResult> {
        let compatibility = self
            .compatibility
            .get_or_try_init(|| self.fetch_compatibility())
            .await;
        match compatibility {
            Ok(ApiCompatibility::Compatible) => None,
            Ok(ApiCompatibility::Incompatible) => Some(failure_observation(
                None,
                "incompatible_api",
                "API component OpenAPI contract is incompatible",
            )),
            Err(()) => Some(failure_observation(
                None,
                "api_unavailable",
                "API component OpenAPI document is unavailable",
            )),
        }
    }

    async fn fetch_compatibility(&self) -> Result<ApiCompatibility, ()> {
        let mut request = self.client.get(self.openapi_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }
        let response = request.send().await.map_err(|_| ())?;
        if !response.status().is_success() {
            return Err(());
        }
        let body = response.bytes().await.map_err(|_| ())?;
        let document = serde_json::from_slice::<Value>(&body).map_err(|_| ())?;
        Ok(if openapi_is_compatible(&document, OPERATION_CATALOG) {
            ApiCompatibility::Compatible
        } else {
            ApiCompatibility::Incompatible
        })
    }
    async fn dispatch_operation(
        &self,
        operation: &OperationCatalogEntry,
        arguments: OperationArguments,
    ) -> CallToolResult {
        let Some(dispatch) = operation.dispatch else {
            return failure_observation(
                None,
                "internal",
                "MCP operation catalog entry missing dispatch",
            );
        };
        match (dispatch, arguments) {
            (
                OperationDispatch::RegisterWorkflow,
                OperationArguments::RegisterWorkflow(arguments),
            ) => {
                self.register_workflow(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::ListWorkflows, OperationArguments::ListWorkflows(arguments)) => {
                self.list_workflows(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::GetWorkflow, OperationArguments::GetWorkflow(arguments)) => {
                self.get_workflow(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::GetWorkflowCalendar,
                OperationArguments::GetWorkflowCalendar(arguments),
            ) => {
                self.get_workflow_calendar(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ListTerminalWorkflowInstances,
                OperationArguments::ListTerminalWorkflowInstances(arguments),
            ) => {
                self.list_terminal_workflow_instances(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::GetSignal, OperationArguments::GetSignal(arguments)) => {
                self.get_signal(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::GetWorkflowInstanceContext,
                OperationArguments::GetWorkflowInstanceContext(arguments),
            ) => {
                self.get_workflow_instance_context(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ListWorkflowInstanceEvents,
                OperationArguments::ListWorkflowInstanceEvents(arguments),
            ) => {
                self.list_scoped_events(
                    arguments,
                    EventHistoryScope::WorkflowInstance,
                    operation.success_validator,
                )
                .await
            }
            (
                OperationDispatch::ListTaskInstanceEvents,
                OperationArguments::ListTaskInstanceEvents(arguments),
            ) => {
                self.list_scoped_events(
                    arguments,
                    EventHistoryScope::TaskInstance,
                    operation.success_validator,
                )
                .await
            }
            (
                OperationDispatch::TriggerWorkflow,
                OperationArguments::TriggerWorkflow(arguments),
            ) => {
                self.trigger_workflow(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ListWorkflowInstances,
                OperationArguments::ListWorkflowInstances(arguments),
            ) => {
                self.list_workflow_instances(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::GetWorkflowInstance,
                OperationArguments::GetWorkflowInstance(arguments),
            ) => {
                self.get_workflow_instance(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ListTaskInstances,
                OperationArguments::ListTaskInstances(arguments),
            ) => {
                self.list_task_instances(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::GetTaskLogs, OperationArguments::GetTaskLogs(arguments)) => {
                self.get_task_logs(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::CancelWorkflowInstance,
                OperationArguments::CancelWorkflowInstance(arguments),
            ) => {
                self.cancel_workflow_instance(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::CancelTask, OperationArguments::CancelTask(arguments)) => {
                self.cancel_task(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ReplayWorkflowInstance,
                OperationArguments::ReplayWorkflowInstance(arguments),
            ) => {
                self.replay_workflow_instance(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ListWorkflowInstanceReplays,
                OperationArguments::ListWorkflowInstanceReplays(arguments),
            ) => {
                self.list_workflow_instance_replays(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::PatchWorkflowInstance,
                OperationArguments::PatchWorkflowInstance(arguments),
            ) => {
                self.patch_workflow_instance(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::GetPatchStatus, OperationArguments::GetPatchStatus(arguments)) => {
                self.get_patch_status(arguments, operation.success_validator)
                    .await
            }
            (OperationDispatch::GetPatchSource, OperationArguments::GetPatchSource(arguments)) => {
                self.get_patch_source(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ListCompactionQuarantine,
                OperationArguments::ListCompactionQuarantine(arguments),
            ) => {
                self.list_compaction_quarantine(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::RedriveCompactionQuarantine,
                OperationArguments::RedriveCompactionQuarantine(arguments),
            ) => {
                self.redrive_compaction_quarantine(arguments, operation.success_validator)
                    .await
            }
            (
                OperationDispatch::ActivateWorkflow,
                OperationArguments::ActivateWorkflow(arguments),
            ) => {
                self.set_workflow_status(
                    arguments,
                    "activate",
                    "activation",
                    operation.success_validator,
                )
                .await
            }
            (
                OperationDispatch::DeactivateWorkflow,
                OperationArguments::DeactivateWorkflow(arguments),
            ) => {
                self.set_workflow_status(
                    arguments,
                    "deactivate",
                    "deactivation",
                    operation.success_validator,
                )
                .await
            }
            _ => failure_observation(
                None,
                "internal",
                "MCP operation catalog dispatch did not match validated arguments",
            ),
        }
    }
    async fn register_workflow(
        &self,
        arguments: RegisterWorkflowArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let mut request = self.client.post(self.register_url.clone()).json(&arguments);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component response could not be read",
                );
            }
        };

        if status != StatusCode::OK && status != StatusCode::ACCEPTED {
            let (code, fallback_message) = classify_http_failure(status);
            let sensitive_values = [
                arguments.nickel_source.as_str(),
                arguments.namespace.as_deref().unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                self.register_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Register response",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Register response",
            );
        }
        success_observation(status, data)
    }

    async fn trigger_workflow(
        &self,
        arguments: TriggerWorkflowArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{}/{}",
            arguments.workflow_id, TRIGGER_ROUTE_SUFFIX
        );
        let trigger_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Trigger route",
                );
            }
        };
        let body = TriggerWorkflowBody {
            scheduled_at: arguments.scheduled_at.as_deref(),
            inputs: arguments.inputs.as_ref(),
            name: arguments.name.as_deref(),
        };
        let mut request = self
            .client
            .post(trigger_url.clone())
            .header("Idempotency-Key", arguments.idempotency_key.as_str())
            .json(&body);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_trigger_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_trigger_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };

        if status != StatusCode::OK && status != StatusCode::ACCEPTED {
            let (code, fallback_message) = classify_trigger_http_failure(status);
            let serialized_inputs = arguments
                .inputs
                .as_ref()
                .and_then(|inputs| serde_json::to_string(inputs).ok());
            let sensitive_values = [
                arguments.workflow_id.as_str(),
                arguments.idempotency_key.as_str(),
                arguments.scheduled_at.as_deref().unwrap_or_default(),
                serialized_inputs.as_deref().unwrap_or_default(),
                arguments.name.as_deref().unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                trigger_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Trigger response",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Trigger response",
            );
        }

        success_observation(status, data)
    }

    async fn cancel_workflow_instance(
        &self,
        arguments: CancelWorkflowInstanceArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{WORKFLOW_INSTANCES_ROUTE_SUFFIX}/{}/{CANCEL_ROUTE_SUFFIX}",
            arguments.workflow_instance_id
        );
        self.execute_cancel(
            &route,
            &arguments.workflow_instance_id,
            None,
            &arguments.idempotency_key,
            arguments.note.as_deref(),
            success_validator,
        )
        .await
    }

    async fn cancel_task(
        &self,
        arguments: CancelTaskArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{WORKFLOW_INSTANCES_ROUTE_SUFFIX}/{}/tasks/{}/{CANCEL_ROUTE_SUFFIX}",
            arguments.workflow_instance_id, arguments.task_id
        );
        self.execute_cancel(
            &route,
            &arguments.workflow_instance_id,
            Some(&arguments.task_id),
            &arguments.idempotency_key,
            arguments.note.as_deref(),
            success_validator,
        )
        .await
    }

    async fn replay_workflow_instance(
        &self,
        arguments: ReplayWorkflowInstanceArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{WORKFLOW_INSTANCES_ROUTE_SUFFIX}/{}/replay",
            arguments.source_workflow_instance_id
        );
        let replay_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form replay route",
                );
            }
        };
        let body = ReplayWorkflowInstanceBody {
            idempotency_key: &arguments.idempotency_key,
            resume_from: arguments.resume_from.as_deref(),
            name: arguments.name.as_deref(),
            inputs: arguments.inputs.as_ref(),
        };
        let mut request = self.client.post(replay_url.clone()).json(&body);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_replay_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_replay_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };

        if !matches!(status, StatusCode::OK | StatusCode::ACCEPTED) {
            let (code, fallback_message) = classify_replay_http_failure(status);
            let serialized_resume_from = arguments
                .resume_from
                .as_ref()
                .and_then(|resume_from| serde_json::to_string(resume_from).ok());
            let serialized_inputs = arguments
                .inputs
                .as_ref()
                .and_then(|inputs| serde_json::to_string(inputs).ok());
            let sensitive_values = [
                arguments.source_workflow_instance_id.as_str(),
                arguments.idempotency_key.as_str(),
                serialized_resume_from.as_deref().unwrap_or_default(),
                arguments.name.as_deref().unwrap_or_default(),
                serialized_inputs.as_deref().unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                replay_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid replay response",
                );
            }
        };
        if !success_validator(status, &response_body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid replay response",
            );
        }
        success_observation(status, data)
    }

    async fn list_workflow_instance_replays(
        &self,
        arguments: ListWorkflowInstanceReplaysArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{WORKFLOW_INSTANCES_ROUTE_SUFFIX}/{}/replays",
            arguments.source_workflow_instance_id
        );
        let replay_list_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form replay reverse-link route",
                );
            }
        };
        let mut request = self.client.get(replay_list_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_replay_list_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_replay_list_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_replay_list_http_failure(status);
            let sensitive_values = [
                arguments.source_workflow_instance_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                replay_list_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid replay reverse-link response",
                );
            }
        };
        if !success_validator(
            status,
            &response_body,
            &data,
            Some(&arguments.source_workflow_instance_id),
        ) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid replay reverse-link response",
            );
        }
        success_observation(status, data)
    }

    async fn patch_workflow_instance(
        &self,
        arguments: PatchWorkflowInstanceArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{WORKFLOW_INSTANCES_ROUTE_SUFFIX}/{}/patch",
            arguments.workflow_instance_id
        );
        let patch_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Patch submission route",
                );
            }
        };
        let body = PatchWorkflowInstanceBody {
            nickel_source: &arguments.nickel_source,
        };
        let mut request = self.client.post(patch_url.clone()).json(&body);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_patch_submission_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_patch_submission_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };

        if status != StatusCode::ACCEPTED {
            let (code, fallback_message) = classify_patch_submission_http_failure(status);
            let sensitive_values = [
                arguments.workflow_instance_id.as_str(),
                arguments.nickel_source.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                patch_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Patch submission response",
                );
            }
        };
        if !success_validator(status, &response_body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Patch submission response",
            );
        }
        success_observation(status, data)
    }

    async fn get_patch_status(
        &self,
        arguments: GetPatchStatusArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!("/api/patches/{}", arguments.patch_id);
        let patch_status_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Patch status route",
                );
            }
        };
        let mut request = self.client.get(patch_status_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_patch_status_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_patch_status_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_patch_status_http_failure(status);
            let sensitive_values = [
                arguments.patch_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                patch_status_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Patch status response",
                );
            }
        };
        if !success_validator(status, &response_body, &data, Some(&arguments.patch_id)) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Patch status response",
            );
        }
        success_observation(status, data)
    }

    async fn get_patch_source(
        &self,
        arguments: GetPatchSourceArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!("/api/patches/{}/source", arguments.patch_key);
        let patch_source_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Patch source route",
                );
            }
        };
        let mut request = self.client.get(patch_source_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_patch_source_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_patch_source_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };

        if status != StatusCode::OK {
            let (code, message) = classify_patch_source_http_failure(status);
            return failure_observation(Some(status), code, message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Patch source response",
                );
            }
        };
        if !success_validator(status, &response_body, &data, Some(&arguments.patch_key)) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Patch source response",
            );
        }
        success_observation(status, data)
    }

    async fn list_compaction_quarantine(
        &self,
        arguments: ListCompactionQuarantineArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let quarantine_url = match self.api_endpoint.join(COMPACTION_QUARANTINE_ROUTE) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Compaction-quarantine route",
                );
            }
        };
        let mut query: Vec<(&str, Cow<'_, str>)> = Vec::with_capacity(3);
        if let Some(state) = &arguments.state {
            query.push(("state", Cow::Borrowed(state)));
        }
        if let Some(cursor) = &arguments.cursor {
            query.push(("cursor", Cow::Borrowed(cursor)));
        }
        query.push(("limit", Cow::Owned(arguments.limit.to_string())));

        let mut request = self.client.get(quarantine_url.clone()).query(&query);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_compaction_quarantine_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_compaction_quarantine_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };
        if status != StatusCode::OK {
            let (code, fallback_message) = classify_compaction_quarantine_http_failure(status);
            let limit = arguments.limit.to_string();
            let sensitive_values = [
                arguments.cursor.as_deref().unwrap_or_default(),
                limit.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                quarantine_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Compaction-quarantine page",
                );
            }
        };
        if !success_validator(status, &response_body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Compaction-quarantine page",
            );
        }
        success_observation(status, data)
    }

    async fn redrive_compaction_quarantine(
        &self,
        arguments: RedriveCompactionQuarantineArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/compaction/quarantine/{}/redrive",
            arguments.quarantine_id
        );
        let redrive_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Compaction-quarantine redrive route",
                );
            }
        };
        let mut request = self
            .client
            .post(redrive_url.clone())
            .header("Idempotency-Key", &arguments.idempotency_key);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_compaction_redrive_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) = classify_compaction_redrive_transport_failure(&error);
                return failure_observation(Some(status), code, message);
            }
        };
        if !matches!(status, StatusCode::OK | StatusCode::ACCEPTED) {
            let (code, fallback_message) = classify_compaction_redrive_http_failure(status);
            let sensitive_values = [
                arguments.idempotency_key.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                redrive_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Compaction-quarantine redrive response",
                );
            }
        };
        if !success_validator(
            status,
            &response_body,
            &data,
            Some(&arguments.quarantine_id),
        ) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Compaction-quarantine redrive response",
            );
        }
        success_observation(status, data)
    }

    async fn set_workflow_status(
        &self,
        arguments: WorkflowStatusArguments,
        route_suffix: &str,
        operation_label: &str,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!("/api/workflows/{}/{}", arguments.workflow_id, route_suffix);
        let status_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Workflow status route",
                );
            }
        };
        let mut request = self.client.post(status_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) =
                    classify_workflow_status_transport_failure(&error, operation_label);
                return failure_observation(None, code, &message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                let (code, message) =
                    classify_workflow_status_transport_failure(&error, operation_label);
                return failure_observation(Some(status), code, &message);
            }
        };
        if status != StatusCode::OK {
            let (code, fallback_message) =
                classify_workflow_status_http_failure(status, operation_label);
            let sensitive_values = [
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                status_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or(fallback_message);
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Workflow status response",
                );
            }
        };
        if !success_validator(status, &response_body, &data, Some(&arguments.workflow_id)) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow status response",
            );
        }
        success_observation(status, data)
    }

    async fn execute_cancel(
        &self,
        route: &str,
        workflow_instance_id: &str,
        task_id: Option<&str>,
        idempotency_key: &str,
        note: Option<&str>,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let cancel_url = match self.api_endpoint.join(route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Cancel route",
                );
            }
        };
        let body = CancelBody { note };
        let mut request = self
            .client
            .post(cancel_url.clone())
            .header("Idempotency-Key", idempotency_key)
            .json(&body);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_cancel_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let response_body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component Cancel response could not be read",
                );
            }
        };

        if status != StatusCode::OK && status != StatusCode::ACCEPTED {
            let (code, fallback_message) = classify_cancel_http_failure(status);
            let sensitive_values = [
                workflow_instance_id,
                task_id.unwrap_or_default(),
                idempotency_key,
                note.unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                cancel_url.as_str(),
            ];
            let message = safe_api_error_message(&response_body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&response_body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Cancel response",
                );
            }
        };
        if !success_validator(status, &response_body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Cancel response",
            );
        }
        success_observation(status, data)
    }

    async fn list_workflows(
        &self,
        arguments: ListWorkflowsArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let mut request = self
            .client
            .get(self.workflow_list_url.clone())
            .query(&[("limit", arguments.limit)]);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_list_workflows_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let truncated = parse_result_truncated(response.headers());
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_list_workflows_http_failure(status);
            let sensitive_values = [
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                self.workflow_list_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let Some(truncated) = truncated else {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow list truncation header",
            );
        };
        let data = match serde_json::from_slice::<Vec<Value>>(&body) {
            Ok(rows) => Value::Array(rows),
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Workflow list response",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow list response",
            );
        }

        finalize_observation(
            json!({
                "ok": true,
                "observed_at": observation_time(),
                "http_status": status.as_u16(),
                "data": data,
                "meta": {
                    "truncated": truncated,
                },
            }),
            false,
        )
    }

    async fn get_workflow(
        &self,
        arguments: GetWorkflowArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!("/api/workflows/{}", arguments.workflow_id);
        let workflow_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Workflow detail route",
                );
            }
        };
        let mut request = self.client.get(workflow_url.clone());
        if let Some(version) = arguments.version {
            request = request.query(&[("version", version)]);
        }
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_get_workflow_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component Workflow detail response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_get_workflow_http_failure(status);
            let requested_version = arguments.version.map(|version| version.to_string());
            let sensitive_values = [
                arguments.workflow_id.as_str(),
                requested_version.as_deref().unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                workflow_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Workflow detail",
                );
            }
        };
        if !success_validator(status, &body, &data, Some(&arguments.workflow_id))
            || arguments
                .version
                .is_some_and(|version| data.get("version").and_then(Value::as_i64) != Some(version))
        {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow detail",
            );
        }
        success_observation(status, data)
    }

    async fn get_signal(
        &self,
        arguments: GetSignalArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!("/api/signals/{}", arguments.signal_id);
        let signal_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Signal status route",
                );
            }
        };
        let mut request = self.client.get(signal_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_get_signal_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component Signal status response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_get_signal_http_failure(status);
            let sensitive_values = [
                arguments.signal_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                signal_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned invalid Signal status",
                );
            }
        };
        if !success_validator(status, &body, &data, Some(&arguments.signal_id)) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned invalid Signal status",
            );
        }
        success_observation(status, data)
    }

    async fn get_workflow_instance_context(
        &self,
        arguments: GetWorkflowInstanceContextArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/instances/{}/context",
            arguments.workflow_instance_id
        );
        let context_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Workflow-instance context route",
                );
            }
        };
        let mut request = self.client.get(context_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) =
                    classify_get_workflow_instance_context_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component Workflow-instance context response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) =
                classify_get_workflow_instance_context_http_failure(status);
            let sensitive_values = [
                arguments.workflow_instance_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                context_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned invalid Workflow-instance context",
                );
            }
        };
        if !success_validator(status, &body, &data, Some(&arguments.workflow_instance_id)) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned invalid Workflow-instance context",
            );
        }
        success_observation(status, data)
    }

    async fn list_scoped_events(
        &self,
        arguments: ScopedEventsArguments,
        scope: EventHistoryScope,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = match scope {
            EventHistoryScope::WorkflowInstance => format!(
                "/api/workflows/instances/{}/events",
                arguments.workflow_instance_id
            ),
            EventHistoryScope::TaskInstance => {
                let Some(task_instance_id) = arguments.task_instance_id.as_deref() else {
                    return failure_observation(
                        None,
                        "internal",
                        "MCP facade missing validated Task-instance identity",
                    );
                };
                format!(
                    "/api/workflows/instances/{}/tasks/{task_instance_id}/events",
                    arguments.workflow_instance_id
                )
            }
        };
        let event_history_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form scoped Server event route",
                );
            }
        };

        let repeated_filter_count = arguments.category.as_ref().map_or(0, Vec::len)
            + arguments.event_type.as_ref().map_or(0, Vec::len)
            + arguments.attention.as_ref().map_or(0, Vec::len);
        let mut query: Vec<(&str, Cow<'_, str>)> = Vec::with_capacity(8 + repeated_filter_count);
        if let Some(occurred_after) = &arguments.occurred_after {
            query.push(("occurred_after", Cow::Borrowed(occurred_after)));
        }
        if let Some(occurred_before) = &arguments.occurred_before {
            query.push(("occurred_before", Cow::Borrowed(occurred_before)));
        }
        if let Some(categories) = &arguments.category {
            query.extend(
                categories
                    .iter()
                    .map(|value| ("category", Cow::Borrowed(value.as_str()))),
            );
        }
        if let Some(event_types) = &arguments.event_type {
            query.extend(
                event_types
                    .iter()
                    .map(|value| ("event_type", Cow::Borrowed(value.as_str()))),
            );
        }
        if let Some(attention_values) = &arguments.attention {
            query.extend(
                attention_values
                    .iter()
                    .map(|value| ("attention", Cow::Borrowed(value.as_str()))),
            );
        }
        if let Some(workflow_id) = &arguments.workflow_id {
            query.push(("workflow_id", Cow::Borrowed(workflow_id)));
        }
        if matches!(scope, EventHistoryScope::WorkflowInstance) {
            if let Some(task_instance_id) = &arguments.task_instance_id {
                query.push(("task_instance_id", Cow::Borrowed(task_instance_id)));
            }
        }
        if let Some(edge_id) = &arguments.edge_id {
            query.push(("edge_id", Cow::Borrowed(edge_id)));
        }
        if let Some(signal_id) = &arguments.signal_id {
            query.push(("signal_id", Cow::Borrowed(signal_id)));
        }
        if let Some(patch_id) = &arguments.patch_id {
            query.push(("patch_id", Cow::Borrowed(patch_id)));
        }
        if let Some(cursor) = &arguments.cursor {
            query.push(("cursor", Cow::Borrowed(cursor)));
        }

        let mut request = self.client.get(event_history_url.clone()).query(&query);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_event_history_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component scoped Server event response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_event_history_http_failure(status);
            let mut sensitive_values = vec![
                arguments.workflow_instance_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                event_history_url.as_str(),
            ];
            for value in [
                arguments.occurred_after.as_deref(),
                arguments.occurred_before.as_deref(),
                arguments.workflow_id.as_deref(),
                arguments.task_instance_id.as_deref(),
                arguments.edge_id.as_deref(),
                arguments.signal_id.as_deref(),
                arguments.patch_id.as_deref(),
                arguments.cursor.as_deref(),
            ]
            .into_iter()
            .flatten()
            {
                sensitive_values.push(value);
            }
            for values in [
                arguments.category.as_deref(),
                arguments.event_type.as_deref(),
                arguments.attention.as_deref(),
            ]
            .into_iter()
            .flatten()
            {
                sensitive_values.extend(values.iter().map(String::as_str));
            }
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned invalid scoped Server event history",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned invalid scoped Server event history",
            );
        }
        success_observation(status, data)
    }

    async fn get_workflow_calendar(
        &self,
        arguments: GetWorkflowCalendarArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{}/{}",
            arguments.workflow_id, WORKFLOW_CALENDAR_ROUTE_SUFFIX
        );
        let calendar_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Workflow calendar route",
                );
            }
        };
        let mut query: Vec<(&str, Cow<'_, str>)> =
            vec![("year", Cow::Owned(arguments.year.to_string()))];
        if let Some(timezone) = &arguments.tz {
            query.push(("tz", Cow::Borrowed(timezone)));
        }
        let mut request = self.client.get(calendar_url.clone()).query(&query);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_workflow_calendar_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component Workflow calendar response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_workflow_calendar_http_failure(status);
            let requested_year = arguments.year.to_string();
            let sensitive_values = [
                arguments.workflow_id.as_str(),
                requested_year.as_str(),
                arguments.tz.as_deref().unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                calendar_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Workflow calendar",
                );
            }
        };
        let expected_timezone = arguments.tz.as_deref().unwrap_or("UTC");
        let requested_projection_matches = data.as_object().is_some_and(|calendar| {
            calendar.get("year").and_then(Value::as_i64) == Some(i64::from(arguments.year))
                && calendar.get("tz").and_then(Value::as_str) == Some(expected_timezone)
                && calendar
                    .get("days")
                    .and_then(Value::as_array)
                    .is_some_and(|days| {
                        days.iter().all(|day| {
                            day.get("date")
                                .and_then(Value::as_str)
                                .and_then(|date| {
                                    chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()
                                })
                                .is_some_and(|date| chrono::Datelike::year(&date) == arguments.year)
                        })
                    })
        });
        if !success_validator(status, &body, &data, None) || !requested_projection_matches {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow calendar",
            );
        }
        success_observation(status, data)
    }

    async fn list_terminal_workflow_instances(
        &self,
        arguments: ListTerminalWorkflowInstancesArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let terminal_instances_url = match self.api_endpoint.join(TERMINAL_WORKFLOW_INSTANCES_ROUTE)
        {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form terminal Workflow-instance route",
                );
            }
        };
        let mut query: Vec<(&str, Cow<'_, str>)> = Vec::with_capacity(6);
        if let Some(workflow_id) = &arguments.workflow_id {
            query.push(("workflow_id", Cow::Borrowed(workflow_id)));
        }
        if let Some(state) = &arguments.state {
            query.push(("state", Cow::Borrowed(state)));
        }
        if let Some(scheduled_from) = &arguments.scheduled_from {
            query.push(("scheduled_from", Cow::Borrowed(scheduled_from)));
        }
        if let Some(scheduled_to) = &arguments.scheduled_to {
            query.push(("scheduled_to", Cow::Borrowed(scheduled_to)));
        }
        if let Some(cursor) = &arguments.cursor {
            query.push(("cursor", Cow::Borrowed(cursor)));
        }
        query.push(("limit", Cow::Owned(arguments.limit.to_string())));

        let mut request = self
            .client
            .get(terminal_instances_url.clone())
            .query(&query);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) =
                    classify_terminal_workflow_instances_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component terminal Workflow-instance response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) =
                classify_terminal_workflow_instances_http_failure(status);
            let limit = arguments.limit.to_string();
            let sensitive_values = [
                arguments.workflow_id.as_deref().unwrap_or_default(),
                arguments.state.as_deref().unwrap_or_default(),
                arguments.scheduled_from.as_deref().unwrap_or_default(),
                arguments.scheduled_to.as_deref().unwrap_or_default(),
                arguments.cursor.as_deref().unwrap_or_default(),
                limit.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                terminal_instances_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid terminal Workflow-instance page",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid terminal Workflow-instance page",
            );
        }
        success_observation(status, data)
    }
    async fn list_workflow_instances(
        &self,
        arguments: ListWorkflowInstancesArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{}/{}",
            arguments.workflow_id, WORKFLOW_INSTANCES_ROUTE_SUFFIX
        );
        let workflow_instances_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Workflow-instance list route",
                );
            }
        };
        let mut query = vec![("limit", arguments.limit.to_string())];
        if let Some(date) = &arguments.date {
            query.push(("date", date.clone()));
        }
        if let Some(timezone) = &arguments.tz {
            query.push(("tz", timezone.clone()));
        }
        let mut request = self
            .client
            .get(workflow_instances_url.clone())
            .query(&query);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_list_workflow_instances_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let truncated = parse_result_truncated(response.headers());
        let live_data_available = parse_live_data_available(response.headers());
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_list_workflow_instances_http_failure(status);
            let sensitive_values = [
                arguments.workflow_id.as_str(),
                arguments.date.as_deref().unwrap_or_default(),
                arguments.tz.as_deref().unwrap_or_default(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                workflow_instances_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let Some(truncated) = truncated else {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow-instance list truncation header",
            );
        };
        let Some(live_data_available) = live_data_available else {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow-instance live-data header",
            );
        };
        let data = match serde_json::from_slice::<Vec<Value>>(&body) {
            Ok(rows) => Value::Array(rows),
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Workflow-instance list response",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Workflow-instance list response",
            );
        }

        finalize_observation(
            json!({
                "ok": true,
                "observed_at": observation_time(),
                "http_status": status.as_u16(),
                "data": data,
                "meta": {
                    "truncated": truncated,
                    "live_data_available": live_data_available,
                },
            }),
            false,
        )
    }

    async fn list_task_instances(
        &self,
        arguments: ListTaskInstancesArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/instances/{}/tasks",
            arguments.workflow_instance_id
        );
        let task_instances_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Task-instance list route",
                );
            }
        };
        let mut request = self
            .client
            .get(task_instances_url.clone())
            .query(&[("limit", arguments.limit)]);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_list_task_instances_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let truncated = parse_result_truncated(response.headers());
        let live_data_available = parse_live_data_available(response.headers());
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_list_task_instances_http_failure(status);
            let sensitive_values = [
                arguments.workflow_instance_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                task_instances_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let Some(truncated) = truncated else {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Task-instance list truncation header",
            );
        };
        let Some(live_data_available) = live_data_available else {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Task-instance live-data header",
            );
        };
        let data = match serde_json::from_slice::<Vec<Value>>(&body) {
            Ok(rows) => Value::Array(rows),
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Task-instance list response",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Task-instance list response",
            );
        }

        finalize_observation(
            json!({
                "ok": true,
                "observed_at": observation_time(),
                "http_status": status.as_u16(),
                "data": data,
                "meta": {
                    "truncated": truncated,
                    "live_data_available": live_data_available,
                },
            }),
            false,
        )
    }

    async fn get_task_logs(
        &self,
        arguments: GetTaskLogsArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{}/instances/{}/tasks/{}/logs",
            arguments.workflow_id, arguments.workflow_instance_id, arguments.task_instance_id
        );
        let task_logs_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Task-instance Log route",
                );
            }
        };
        let mut query = vec![("tail_batches", arguments.tail_batches.to_string())];
        if let Some(before_seq) = arguments.before_seq {
            query.push(("before_seq", before_seq.to_string()));
        }
        let mut request = self.client.get(task_logs_url.clone()).query(&query);
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_task_logs_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component Log response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_task_logs_http_failure(status);
            let sensitive_values = [
                arguments.workflow_id.as_str(),
                arguments.workflow_instance_id.as_str(),
                arguments.task_instance_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                task_logs_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Task-instance Log page",
                );
            }
        };
        if !success_validator(status, &body, &data, None) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Task-instance Log page",
            );
        }

        finalize_observation(
            json!({
                "ok": true,
                "observed_at": observation_time(),
                "http_status": status.as_u16(),
                "data": data,
            }),
            false,
        )
    }

    async fn get_workflow_instance(
        &self,
        arguments: GetWorkflowInstanceArguments,
        success_validator: SuccessfulResponseValidator,
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/instances/{}",
            arguments.workflow_instance_id
        );
        let workflow_instance_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Workflow-instance detail route",
                );
            }
        };
        let mut request = self.client.get(workflow_instance_url.clone());
        if let Some(bearer_token) = &self.bearer_token {
            request = request.bearer_auth(bearer_token.as_ref());
        }

        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let (code, message) = classify_get_workflow_instance_transport_failure(&error);
                return failure_observation(None, code, message);
            }
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component response could not be read",
                );
            }
        };

        if status != StatusCode::OK {
            let (code, fallback_message) = classify_get_workflow_instance_http_failure(status);
            let sensitive_values = [
                arguments.workflow_instance_id.as_str(),
                self.bearer_token.as_deref().unwrap_or_default(),
                self.openapi_url.as_str(),
                workflow_instance_url.as_str(),
            ];
            let message = safe_api_error_message(&body, &sensitive_values)
                .unwrap_or_else(|| fallback_message.to_owned());
            return failure_observation(Some(status), code, &message);
        }

        let data = match serde_json::from_slice::<Value>(&body) {
            Ok(data) => data,
            Err(_) => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Instance snapshot",
                );
            }
        };
        if !success_validator(status, &body, &data, Some(&arguments.workflow_instance_id)) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Instance snapshot",
            );
        }

        success_observation(status, data)
    }
}

fn openapi_is_compatible(document: &Value, catalog: &[OperationCatalogEntry]) -> bool {
    let Some(version) = document
        .get("info")
        .and_then(|info| info.get("version"))
        .and_then(Value::as_str)
    else {
        return false;
    };
    let mut version_components = version.split('.');
    let major = version_components
        .next()
        .and_then(|component| component.parse::<u64>().ok());
    let minor = version_components
        .next()
        .and_then(|component| component.parse::<u64>().ok());
    if major != Some(EXPECTED_API_MAJOR) || minor != Some(EXPECTED_API_MINOR) {
        return false;
    }

    let Some(paths) = document.get("paths").and_then(Value::as_object) else {
        return false;
    };
    catalog.iter().all(|entry| {
        let Some(requirement) = entry.compatibility else {
            return false;
        };
        let Some(operation) = paths
            .get(requirement.path)
            .and_then(|path_item| path_item.get(requirement.method))
            .filter(|operation| operation.is_object())
        else {
            return false;
        };
        let parameters_are_compatible = requirement.required_parameters.iter().all(|expected| {
            operation
                .get("parameters")
                .and_then(Value::as_array)
                .is_some_and(|parameters| {
                    parameters
                        .iter()
                        .any(|parameter| openapi_parameter_is_compatible(parameter, *expected))
                })
        });
        let success_schema_is_compatible = match requirement.path {
            WORKFLOW_ACTIVATE_ROUTE | WORKFLOW_DEACTIVATE_ROUTE => {
                workflow_status_openapi_is_compatible(document, operation)
            }
            _ => true,
        };
        parameters_are_compatible && success_schema_is_compatible
    })
}

fn workflow_status_openapi_is_compatible(document: &Value, operation: &Value) -> bool {
    let required_fields = document
        .pointer("/components/schemas/WorkflowStatusResponse/required")
        .and_then(Value::as_array);
    let required_fields_are_present = required_fields.is_some_and(|required| {
        [
            "application",
            "created",
            "effect_id",
            "status",
            "workflow_id",
            "workflow_version",
        ]
        .iter()
        .all(|field| required.iter().any(|value| value.as_str() == Some(field)))
    });
    let application_variants = document
        .pointer("/components/schemas/WorkflowStatusApplication/oneOf")
        .and_then(Value::as_array);
    let application_variants_are_present = application_variants.is_some_and(|variants| {
        ["Applied", "Superseded"].iter().all(|variant| {
            variants.iter().any(|schema| {
                schema
                    .pointer("/properties/kind/enum")
                    .and_then(Value::as_array)
                    .is_some_and(|values| {
                        values.iter().any(|value| value.as_str() == Some(variant))
                    })
            })
        })
    });
    let application_shapes_are_compatible = application_variants.is_some_and(|variants| {
        let variant = |kind: &str| {
            variants.iter().find(|schema| {
                schema
                    .pointer("/properties/kind/enum")
                    .and_then(Value::as_array)
                    .is_some_and(|values| values.iter().any(|value| value.as_str() == Some(kind)))
            })
        };
        let requires = |schema: &Value, field: &str| {
            schema
                .get("required")
                .and_then(Value::as_array)
                .is_some_and(|required| required.iter().any(|value| value.as_str() == Some(field)))
        };
        variant("Applied").is_some_and(|schema| requires(schema, "kind"))
            && variant("Superseded").is_some_and(|schema| {
                requires(schema, "kind")
                    && requires(schema, "current_version")
                    && schema
                        .pointer("/properties/current_version/type")
                        .and_then(Value::as_str)
                        == Some("integer")
            })
    });
    let status_variants = document
        .pointer("/components/schemas/WorkflowDefinitionStatus/enum")
        .and_then(Value::as_array);
    let status_variants_are_present = status_variants.is_some_and(|variants| {
        ["Active", "Inactive"]
            .iter()
            .all(|variant| variants.iter().any(|value| value.as_str() == Some(variant)))
    });

    operation
        .pointer("/responses/200/content/application~1json/schema/$ref")
        .and_then(Value::as_str)
        == Some(WORKFLOW_STATUS_RESPONSE_SCHEMA)
        && document
            .pointer("/components/schemas/WorkflowStatusResponse/type")
            .and_then(Value::as_str)
            == Some("object")
        && required_fields_are_present
        && [
            (
                "/components/schemas/WorkflowStatusResponse/properties/created/type",
                "boolean",
            ),
            (
                "/components/schemas/WorkflowStatusResponse/properties/effect_id/type",
                "string",
            ),
            (
                "/components/schemas/WorkflowStatusResponse/properties/workflow_id/type",
                "string",
            ),
            (
                "/components/schemas/WorkflowStatusResponse/properties/workflow_version/type",
                "integer",
            ),
        ]
        .iter()
        .all(|(pointer, expected_type)| {
            document.pointer(pointer).and_then(Value::as_str) == Some(*expected_type)
        })
        && document
            .pointer("/components/schemas/WorkflowStatusResponse/properties/application/$ref")
            .and_then(Value::as_str)
            == Some("#/components/schemas/WorkflowStatusApplication")
        && document
            .pointer("/components/schemas/WorkflowStatusResponse/properties/status/$ref")
            .and_then(Value::as_str)
            == Some("#/components/schemas/WorkflowDefinitionStatus")
        && application_variants_are_present
        && application_shapes_are_compatible
        && document
            .pointer("/components/schemas/WorkflowDefinitionStatus/type")
            .and_then(Value::as_str)
            == Some("string")
        && status_variants_are_present
}

fn openapi_parameter_is_compatible(parameter: &Value, expected: CompatibilityParameter) -> bool {
    parameter.get("name").and_then(Value::as_str) == Some(expected.name)
        && parameter.get("in").and_then(Value::as_str) == Some(expected.location)
        && expected.required.is_none_or(|required| {
            parameter.get("required").and_then(Value::as_bool) == Some(required)
        })
        && expected.schema_type.is_none_or(|schema_type| {
            parameter.pointer("/schema/type").and_then(Value::as_str) == Some(schema_type)
        })
        && expected.min_length.is_none_or(|min_length| {
            parameter
                .pointer("/schema/minLength")
                .and_then(Value::as_u64)
                == Some(min_length)
        })
        && expected.max_length.is_none_or(|max_length| {
            parameter
                .pointer("/schema/maxLength")
                .and_then(Value::as_u64)
                == Some(max_length)
        })
}

fn validate_register_workflow_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<RegisterWorkflowArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<RegisterWorkflowArguments>(Value::Object(arguments))
        .map_err(|_| {
        failure_observation(
            None,
            "invalid_input",
            "register_workflow arguments do not match declared schema",
        )
    })?;

    if arguments.nickel_source.len() > MAX_NICKEL_SOURCE_BYTES {
        return Err(failure_observation(
            None,
            "invalid_input",
            "nickel_source exceeds 512 KiB limit",
        ));
    }

    Ok(arguments)
}

fn validate_trigger_workflow_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<TriggerWorkflowArguments, CallToolResult> {
    let raw_arguments = request.arguments.unwrap_or_default();
    let optional_fields_match_schema = raw_arguments
        .get("scheduled_at")
        .is_none_or(Value::is_string)
        && raw_arguments.get("inputs").is_none_or(Value::is_object)
        && raw_arguments.get("name").is_none_or(Value::is_string);
    if !optional_fields_match_schema {
        return Err(failure_observation(
            None,
            "invalid_input",
            "trigger_workflow arguments do not match declared schema",
        ));
    }
    let arguments = serde_json::from_value::<TriggerWorkflowArguments>(Value::Object(
        raw_arguments,
    ))
    .map_err(|_| {
        failure_observation(
            None,
            "invalid_input",
            "trigger_workflow arguments do not match declared schema",
        )
    })?;

    if uuid::Uuid::parse_str(&arguments.workflow_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a valid Workflow identity",
        ));
    }
    if arguments.idempotency_key.is_empty()
        || reqwest::header::HeaderValue::from_str(&arguments.idempotency_key).is_err()
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "idempotency_key must be a non-empty valid Idempotency-Key value",
        ));
    }
    if arguments
        .scheduled_at
        .as_deref()
        .is_some_and(|scheduled_at| chrono::DateTime::parse_from_rfc3339(scheduled_at).is_err())
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "scheduled_at must be an RFC 3339 timestamp",
        ));
    }
    if arguments
        .name
        .as_deref()
        .is_some_and(|name| name.chars().count() > 200)
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "name exceeds 200-character limit",
        ));
    }

    Ok(arguments)
}

fn validate_cancel_workflow_instance_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<CancelWorkflowInstanceArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<CancelWorkflowInstanceArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "cancel_workflow_instance arguments do not match declared schema",
                )
            })?;
    validate_cancel_arguments(
        &arguments.workflow_instance_id,
        None,
        &arguments.idempotency_key,
        arguments.note.as_deref(),
    )?;
    Ok(arguments)
}

fn validate_cancel_task_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<CancelTaskArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<CancelTaskArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "cancel_task arguments do not match declared schema",
            )
        })?;
    validate_cancel_arguments(
        &arguments.workflow_instance_id,
        Some(&arguments.task_id),
        &arguments.idempotency_key,
        arguments.note.as_deref(),
    )?;
    Ok(arguments)
}

fn validate_replay_workflow_instance_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ReplayWorkflowInstanceArguments, CallToolResult> {
    let raw_arguments = request.arguments.unwrap_or_default();
    let optional_fields_match_schema = raw_arguments.get("resume_from").is_none_or(Value::is_array)
        && raw_arguments.get("name").is_none_or(Value::is_string)
        && raw_arguments.get("inputs").is_none_or(Value::is_object);
    if !optional_fields_match_schema {
        return Err(failure_observation(
            None,
            "invalid_input",
            "replay_workflow_instance arguments do not match declared schema",
        ));
    }
    let arguments =
        serde_json::from_value::<ReplayWorkflowInstanceArguments>(Value::Object(raw_arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "replay_workflow_instance arguments do not match declared schema",
                )
            })?;

    if uuid::Uuid::parse_str(&arguments.source_workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "source_workflow_instance_id must be a valid Workflow-instance identity",
        ));
    }
    if arguments.idempotency_key.is_empty() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "idempotency_key must be non-empty",
        ));
    }
    if arguments.resume_from.as_ref().is_some_and(|resume_from| {
        resume_from
            .iter()
            .any(|task_id| uuid::Uuid::parse_str(task_id).is_err())
    }) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "resume_from entries must be valid Task identities",
        ));
    }
    if arguments
        .name
        .as_deref()
        .is_some_and(|name| name.chars().count() > 200)
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "name exceeds 200-character limit",
        ));
    }
    Ok(arguments)
}

fn validate_list_workflow_instance_replays_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ListWorkflowInstanceReplaysArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<ListWorkflowInstanceReplaysArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "list_workflow_instance_replays arguments do not match declared schema",
                )
            })?;
    if uuid::Uuid::parse_str(&arguments.source_workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "source_workflow_instance_id must be a valid Workflow-instance identity",
        ));
    }
    Ok(arguments)
}

fn validate_patch_workflow_instance_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<PatchWorkflowInstanceArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<PatchWorkflowInstanceArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "patch_workflow_instance arguments do not match declared schema",
                )
            })?;
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be valid Workflow-instance identity",
        ));
    }
    if arguments.nickel_source.trim().is_empty() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "nickel_source must be non-empty authored Patch source",
        ));
    }
    if arguments.nickel_source.len() > MAX_NICKEL_SOURCE_BYTES {
        return Err(failure_observation(
            None,
            "invalid_input",
            "nickel_source exceeds 512 KiB UTF-8 byte limit",
        ));
    }
    Ok(arguments)
}

fn validate_get_patch_status_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetPatchStatusArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetPatchStatusArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "get_patch_status arguments do not match declared schema",
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.patch_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "patch_id must be valid Patch identity",
        ));
    }
    Ok(arguments)
}

fn validate_get_patch_source_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetPatchSourceArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetPatchSourceArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "get_patch_source arguments do not match declared schema",
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.patch_key).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "patch_key must be valid Patch key",
        ));
    }
    Ok(arguments)
}

fn validate_list_compaction_quarantine_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ListCompactionQuarantineArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<ListCompactionQuarantineArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "list_compaction_quarantine arguments do not match declared schema",
                )
            })?;
    if arguments
        .state
        .as_deref()
        .is_some_and(|state| !COMPACTION_QUARANTINE_STATES.contains(&state))
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "state must be a canonical Compaction-quarantine lifecycle state",
        ));
    }
    if arguments
        .cursor
        .as_deref()
        .is_some_and(|cursor| cursor.is_empty())
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "cursor must be a non-empty opaque continuation",
        ));
    }
    if !(1..=100).contains(&arguments.limit) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "limit must be between 1 and 100",
        ));
    }
    Ok(arguments)
}

fn validate_redrive_compaction_quarantine_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<RedriveCompactionQuarantineArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<RedriveCompactionQuarantineArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "redrive_compaction_quarantine arguments do not match declared schema",
                )
            })?;
    if uuid::Uuid::parse_str(&arguments.quarantine_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "quarantine_id must be valid Compaction-quarantine identity",
        ));
    }
    if arguments.idempotency_key.trim().is_empty()
        || arguments.idempotency_key.chars().count() > 200
        || reqwest::header::HeaderValue::from_str(&arguments.idempotency_key).is_err()
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "idempotency_key must contain 1 to 200 characters and be a valid HTTP header value",
        ));
    }
    Ok(arguments)
}

fn validate_cancel_arguments(
    workflow_instance_id: &str,
    task_id: Option<&str>,
    idempotency_key: &str,
    note: Option<&str>,
) -> std::result::Result<(), CallToolResult> {
    if uuid::Uuid::parse_str(workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be UUID",
        ));
    }
    if task_id.is_some_and(|task_id| uuid::Uuid::parse_str(task_id).is_err()) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "task_id must be UUID",
        ));
    }
    if idempotency_key.is_empty()
        || reqwest::header::HeaderValue::from_str(idempotency_key).is_err()
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "idempotency_key must be non-empty valid HTTP header value",
        ));
    }
    if note.is_some_and(|note| note.len() > 4 * 1024) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "note exceeds 4 KiB UTF-8 byte limit",
        ));
    }
    Ok(())
}

fn validate_list_workflows_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ListWorkflowsArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<ListWorkflowsArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "list_workflows arguments do not match declared schema",
            )
        })?;
    if !(1..=200).contains(&arguments.limit) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "limit must be between 1 and 200",
        ));
    }
    Ok(arguments)
}

fn validate_get_workflow_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetWorkflowArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetWorkflowArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "get_workflow arguments do not match declared schema",
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.workflow_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a UUID",
        ));
    }
    if arguments.version.is_some_and(|version| version < 1) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "version must be a positive integer",
        ));
    }
    Ok(arguments)
}

fn validate_workflow_status_arguments(
    request: CallToolRequestParams,
    tool_name: &str,
) -> std::result::Result<WorkflowStatusArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<WorkflowStatusArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                &format!("{tool_name} arguments do not match declared schema"),
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.workflow_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a UUID",
        ));
    }
    Ok(arguments)
}

fn validate_get_signal_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetSignalArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetSignalArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "get_signal arguments do not match declared schema",
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.signal_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "signal_id must be a valid Signal identity",
        ));
    }
    Ok(arguments)
}

fn validate_get_workflow_instance_context_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetWorkflowInstanceContextArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<GetWorkflowInstanceContextArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "get_workflow_instance_context arguments do not match declared schema",
                )
            })?;
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be a valid Workflow-instance identity",
        ));
    }
    Ok(arguments)
}

fn validate_scoped_events_arguments(
    request: CallToolRequestParams,
    task_instance_required: bool,
) -> std::result::Result<ScopedEventsArguments, CallToolResult> {
    let tool_name = if task_instance_required {
        "list_task_instance_events"
    } else {
        "list_workflow_instance_events"
    };
    let raw_arguments = request.arguments.unwrap_or_default();
    let optional_strings_are_valid = [
        "occurred_after",
        "occurred_before",
        "workflow_id",
        "task_instance_id",
        "edge_id",
        "signal_id",
        "patch_id",
        "cursor",
    ]
    .into_iter()
    .all(|name| raw_arguments.get(name).is_none_or(Value::is_string));
    let optional_arrays_are_valid =
        ["category", "event_type", "attention"]
            .into_iter()
            .all(|name| {
                raw_arguments.get(name).is_none_or(|value| {
                    value
                        .as_array()
                        .is_some_and(|values| values.iter().all(Value::is_string))
                })
            });
    let required_identities_are_valid = raw_arguments
        .get("workflow_instance_id")
        .is_some_and(Value::is_string)
        && (!task_instance_required
            || raw_arguments
                .get("task_instance_id")
                .is_some_and(Value::is_string));
    if !optional_strings_are_valid || !optional_arrays_are_valid || !required_identities_are_valid {
        return Err(failure_observation(
            None,
            "invalid_input",
            &format!("{tool_name} arguments do not match declared schema"),
        ));
    }

    let arguments = serde_json::from_value::<ScopedEventsArguments>(Value::Object(raw_arguments))
        .map_err(|_| {
        failure_observation(
            None,
            "invalid_input",
            &format!("{tool_name} arguments do not match declared schema"),
        )
    })?;
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be a valid Workflow-instance identity",
        ));
    }
    if task_instance_required && arguments.task_instance_id.is_none() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "task_instance_id is required for Task-instance event history",
        ));
    }
    for (name, value) in [
        ("workflow_id", arguments.workflow_id.as_deref()),
        ("task_instance_id", arguments.task_instance_id.as_deref()),
        ("edge_id", arguments.edge_id.as_deref()),
        ("signal_id", arguments.signal_id.as_deref()),
        ("patch_id", arguments.patch_id.as_deref()),
    ] {
        if value.is_some_and(|value| uuid::Uuid::parse_str(value).is_err()) {
            return Err(failure_observation(
                None,
                "invalid_input",
                &format!("{name} must be a valid UUID"),
            ));
        }
    }
    for (name, value) in [
        ("occurred_after", arguments.occurred_after.as_deref()),
        ("occurred_before", arguments.occurred_before.as_deref()),
    ] {
        if value.is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_err()) {
            return Err(failure_observation(
                None,
                "invalid_input",
                &format!("{name} must be an RFC 3339 timestamp"),
            ));
        }
    }
    for (name, values, supported) in [
        ("category", arguments.category.as_deref(), EVENT_CATEGORIES),
        ("event_type", arguments.event_type.as_deref(), EVENT_TYPES),
        (
            "attention",
            arguments.attention.as_deref(),
            EVENT_ATTENTION_VALUES,
        ),
    ] {
        if !event_filter_values_are_valid(values, supported) {
            return Err(failure_observation(
                None,
                "invalid_input",
                &format!("{name} contains an unsupported or duplicate value"),
            ));
        }
    }
    if arguments.cursor.as_deref().is_some_and(str::is_empty) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "cursor must be non-empty when supplied",
        ));
    }
    Ok(arguments)
}

fn event_filter_values_are_valid(values: Option<&[String]>, supported: &[&str]) -> bool {
    values.is_none_or(|values| {
        !values.is_empty()
            && values.len() <= supported.len()
            && values.iter().enumerate().all(|(index, value)| {
                supported.contains(&value.as_str()) && !values[..index].contains(value)
            })
    })
}
fn validate_get_workflow_calendar_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetWorkflowCalendarArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetWorkflowCalendarArguments>(Value::Object(
        arguments,
    ))
    .map_err(|_| {
        failure_observation(
            None,
            "invalid_input",
            "get_workflow_calendar arguments do not match declared schema",
        )
    })?;
    if uuid::Uuid::parse_str(&arguments.workflow_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a UUID",
        ));
    }
    let year_is_valid = chrono::NaiveDate::from_ymd_opt(arguments.year, 1, 1).is_some()
        && arguments
            .year
            .checked_add(1)
            .is_some_and(|next_year| chrono::NaiveDate::from_ymd_opt(next_year, 1, 1).is_some());
    if !year_is_valid {
        return Err(failure_observation(
            None,
            "invalid_input",
            "year must identify one valid calendar year",
        ));
    }
    if arguments
        .tz
        .as_deref()
        .is_some_and(|timezone| timezone.parse::<chrono_tz::Tz>().is_err())
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "tz must be an IANA timezone",
        ));
    }
    Ok(arguments)
}

fn validate_list_terminal_workflow_instances_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ListTerminalWorkflowInstancesArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<ListTerminalWorkflowInstancesArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "list_terminal_workflow_instances arguments do not match declared schema",
                )
            })?;
    if arguments
        .workflow_id
        .as_deref()
        .is_some_and(|workflow_id| uuid::Uuid::parse_str(workflow_id).is_err())
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a UUID",
        ));
    }
    if arguments
        .state
        .as_deref()
        .is_some_and(|state| !matches!(state, "Completed" | "Failed" | "Cancelled"))
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "state must be Completed, Failed, or Cancelled",
        ));
    }
    let scheduled_from = arguments
        .scheduled_from
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "scheduled_from must be an RFC 3339 timestamp",
            )
        })?;
    let scheduled_to = arguments
        .scheduled_to
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "scheduled_to must be an RFC 3339 timestamp",
            )
        })?;
    if scheduled_from
        .zip(scheduled_to)
        .is_some_and(|(from, to)| from > to)
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "scheduled_from must not exceed scheduled_to",
        ));
    }
    if arguments.cursor.as_deref().is_some_and(str::is_empty) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "cursor must be a non-empty opaque string",
        ));
    }
    if !(1..=100).contains(&arguments.limit) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "limit must be between 1 and 100",
        ));
    }
    Ok(arguments)
}

fn validate_list_workflow_instances_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ListWorkflowInstancesArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments =
        serde_json::from_value::<ListWorkflowInstancesArguments>(Value::Object(arguments))
            .map_err(|_| {
                failure_observation(
                    None,
                    "invalid_input",
                    "list_workflow_instances arguments do not match declared schema",
                )
            })?;
    if uuid::Uuid::parse_str(&arguments.workflow_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a UUID",
        ));
    }
    if !(1..=200).contains(&arguments.limit) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "limit must be between 1 and 200",
        ));
    }
    if arguments
        .date
        .as_deref()
        .is_some_and(|date| !local_date_has_query_envelope(date))
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "date must be a valid local date in YYYY-MM-DD format",
        ));
    }
    if arguments
        .tz
        .as_deref()
        .is_some_and(|timezone| timezone.parse::<chrono_tz::Tz>().is_err())
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "tz must be an IANA timezone",
        ));
    }
    Ok(arguments)
}

fn validate_get_workflow_instance_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetWorkflowInstanceArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetWorkflowInstanceArguments>(Value::Object(
        arguments,
    ))
    .map_err(|_| {
        failure_observation(
            None,
            "invalid_input",
            "get_workflow_instance arguments do not match declared schema",
        )
    })?;
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be a UUID",
        ));
    }
    Ok(arguments)
}

fn validate_list_task_instances_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<ListTaskInstancesArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<ListTaskInstancesArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "list_task_instances arguments do not match declared schema",
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be a UUID",
        ));
    }
    if !(1..=200).contains(&arguments.limit) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "limit must be between 1 and 200",
        ));
    }
    Ok(arguments)
}

fn validate_get_task_logs_arguments(
    request: CallToolRequestParams,
) -> std::result::Result<GetTaskLogsArguments, CallToolResult> {
    let arguments = request.arguments.unwrap_or_default();
    let arguments = serde_json::from_value::<GetTaskLogsArguments>(Value::Object(arguments))
        .map_err(|_| {
            failure_observation(
                None,
                "invalid_input",
                "get_task_logs arguments do not match declared schema",
            )
        })?;
    if uuid::Uuid::parse_str(&arguments.workflow_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_id must be a UUID",
        ));
    }
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be a UUID",
        ));
    }
    if uuid::Uuid::parse_str(&arguments.task_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "task_instance_id must be a UUID",
        ));
    }
    if !(1..=200).contains(&arguments.tail_batches) {
        return Err(failure_observation(
            None,
            "invalid_input",
            "tail_batches must be between 1 and 200",
        ));
    }
    Ok(arguments)
}

fn local_date_has_query_envelope(value: &str) -> bool {
    let Ok(start) = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") else {
        return false;
    };
    let Some(end) = start.checked_add_days(chrono::Days::new(1)) else {
        return false;
    };
    let margin = chrono::TimeDelta::days(1);
    start
        .and_hms_opt(0, 0, 0)
        .and_then(|instant| instant.and_utc().checked_sub_signed(margin))
        .is_some()
        && end
            .and_hms_opt(0, 0, 0)
            .and_then(|instant| instant.and_utc().checked_add_signed(margin))
            .is_some()
}

impl ServerHandler for McpFacade {
    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(SUPPORTED_PROTOCOL_VERSIONS)
    }

    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            .with_protocol_version(ProtocolVersion::V_2025_11_25)
            .with_server_info(Implementation::new("tickr-cli", env!("CARGO_PKG_VERSION")))
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, ErrorData>> + Send + '_ {
        std::future::ready(Ok(ListToolsResult::with_all_items(
            self.tools.iter().cloned().collect(),
        )))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.tools
            .iter()
            .find(|tool| tool.name.as_ref() == name)
            .cloned()
    }

    fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_ {
        async move {
            let Some(operation) = OPERATION_CATALOG
                .iter()
                .find(|operation| operation.name == request.name.as_ref())
            else {
                return Err(ErrorData::new(
                    ErrorCode::METHOD_NOT_FOUND,
                    "MCP tool is not registered",
                    None,
                ));
            };
            let arguments = match operation.input_validator.validate(request) {
                Ok(arguments) => arguments,
                Err(failure) => return Ok(failure.into()),
            };
            if let Some(failure) = self.compatibility_failure().await {
                return Ok(failure.into());
            }
            Ok(self.dispatch_operation(operation, arguments).await.into())
        }
    }
}

/// Runs the opt-in MCP facade until stdio closes or the process is cancelled.
pub async fn run(args: McpArgs, shutdown: CancellationToken) -> Result<()> {
    init_diagnostics();
    let facade = McpFacade::from_process(args)?;
    tracing::info!(transport = "stdio", "MCP facade ready");

    let service = facade
        .serve_with_ct(stdio(), shutdown)
        .await
        .context("starting MCP facade on stdio")?;
    let reason = service
        .waiting()
        .await
        .context("joining MCP facade stdio session")?;
    tracing::debug!(?reason, "MCP facade stopped");
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RegisterWorkflowArguments {
    nickel_source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TriggerWorkflowArguments {
    workflow_id: String,
    idempotency_key: String,
    scheduled_at: Option<String>,
    inputs: Option<JsonObject>,
    name: Option<String>,
}

#[derive(Serialize)]
struct TriggerWorkflowBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    scheduled_at: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inputs: Option<&'a JsonObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelWorkflowInstanceArguments {
    workflow_instance_id: String,
    idempotency_key: String,
    note: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelTaskArguments {
    workflow_instance_id: String,
    task_id: String,
    idempotency_key: String,
    note: Option<String>,
}

#[derive(Serialize)]
struct CancelBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayWorkflowInstanceArguments {
    source_workflow_instance_id: String,
    idempotency_key: String,
    resume_from: Option<Vec<String>>,
    name: Option<String>,
    inputs: Option<JsonObject>,
}

#[derive(Serialize)]
struct ReplayWorkflowInstanceBody<'a> {
    idempotency_key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    resume_from: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inputs: Option<&'a JsonObject>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListWorkflowInstanceReplaysArguments {
    source_workflow_instance_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchWorkflowInstanceArguments {
    workflow_instance_id: String,
    nickel_source: String,
}

#[derive(Serialize)]
struct PatchWorkflowInstanceBody<'a> {
    nickel_source: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetPatchStatusArguments {
    patch_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetPatchSourceArguments {
    patch_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListCompactionQuarantineArguments {
    state: Option<String>,
    cursor: Option<String>,
    #[serde(default = "default_compaction_quarantine_limit")]
    limit: u16,
}

const fn default_compaction_quarantine_limit() -> u16 {
    50
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RedriveCompactionQuarantineArguments {
    quarantine_id: String,
    idempotency_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListWorkflowsArguments {
    #[serde(default = "default_workflow_list_limit")]
    limit: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetWorkflowArguments {
    workflow_id: String,
    version: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkflowStatusArguments {
    workflow_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetSignalArguments {
    signal_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetWorkflowInstanceContextArguments {
    workflow_instance_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedEventsArguments {
    workflow_instance_id: String,
    task_instance_id: Option<String>,
    occurred_after: Option<String>,
    occurred_before: Option<String>,
    category: Option<Vec<String>>,
    event_type: Option<Vec<String>>,
    attention: Option<Vec<String>>,
    workflow_id: Option<String>,
    edge_id: Option<String>,
    signal_id: Option<String>,
    patch_id: Option<String>,
    cursor: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetWorkflowCalendarArguments {
    workflow_id: String,
    year: i32,
    tz: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListTerminalWorkflowInstancesArguments {
    workflow_id: Option<String>,
    state: Option<String>,
    scheduled_from: Option<String>,
    scheduled_to: Option<String>,
    cursor: Option<String>,
    #[serde(default = "default_terminal_workflow_instance_limit")]
    limit: u16,
}

const fn default_terminal_workflow_instance_limit() -> u16 {
    50
}

const fn default_workflow_list_limit() -> u16 {
    50
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListWorkflowInstancesArguments {
    workflow_id: String,
    #[serde(default = "default_workflow_list_limit")]
    limit: u16,
    date: Option<String>,
    tz: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetWorkflowInstanceArguments {
    workflow_instance_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListTaskInstancesArguments {
    workflow_instance_id: String,
    #[serde(default = "default_workflow_list_limit")]
    limit: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetTaskLogsArguments {
    workflow_id: String,
    workflow_instance_id: String,
    task_instance_id: String,
    #[serde(default = "default_workflow_list_limit")]
    tail_batches: u16,
    before_seq: Option<u64>,
}

fn register_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "nickel_source": {
                "type": "string",
                "description": "Required Nickel source for the Workflow; maximum 512 KiB."
            },
            "namespace": {
                "type": "string",
                "description": "Optional Namespace. Omission preserves the API component default."
            }
        },
        "required": ["nickel_source"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Register tool schema is an object")
    .clone()
}

fn trigger_workflow_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow identity."
            },
            "idempotency_key": {
                "type": "string",
                "minLength": 1,
                "description": "Required caller-supplied value forwarded exactly in Idempotency-Key. Reuse the same value for an explicit retry."
            },
            "scheduled_at": {
                "type": "string",
                "format": "date-time",
                "description": "Optional RFC 3339 scheduling time."
            },
            "inputs": {
                "type": "object",
                "additionalProperties": true,
                "description": "Optional JSON input object."
            },
            "name": {
                "type": "string",
                "maxLength": 200,
                "description": "Optional display name; maximum 200 characters."
            }
        },
        "required": ["workflow_id", "idempotency_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Trigger Workflow tool schema is an object")
    .clone()
}

fn cancel_workflow_instance_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance identity."
            },
            "idempotency_key": {
                "type": "string",
                "minLength": 1,
                "description": "Required caller-supplied value forwarded exactly in Idempotency-Key. Reuse the same value for an explicit retry."
            },
            "note": {
                "type": "string",
                "description": "Optional cancellation note; maximum 4 KiB measured in UTF-8 bytes."
            }
        },
        "required": ["workflow_instance_id", "idempotency_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Cancel Workflow instance tool schema is an object")
    .clone()
}

fn cancel_task_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance identity."
            },
            "task_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required canonical Task identity."
            },
            "idempotency_key": {
                "type": "string",
                "minLength": 1,
                "description": "Required caller-supplied value forwarded exactly in Idempotency-Key. Reuse the same value for an explicit retry."
            },
            "note": {
                "type": "string",
                "description": "Optional Task cancellation note; maximum 4 KiB measured in UTF-8 bytes."
            }
        },
        "required": ["workflow_instance_id", "task_id", "idempotency_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Cancel Task tool schema is an object")
    .clone()
}

fn replay_workflow_instance_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "source_workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required source Workflow-instance identity."
            },
            "idempotency_key": {
                "type": "string",
                "minLength": 1,
                "description": "Required caller-supplied key sent exactly once in the replay JSON body. Reuse the same value for an explicit retry."
            },
            "resume_from": {
                "type": "array",
                "items": {
                    "type": "string",
                    "format": "uuid"
                },
                "description": "Optional canonical Task identities defining the replay frontier."
            },
            "name": {
                "type": "string",
                "maxLength": 200,
                "description": "Optional Workflow-instance name; maximum 200 characters."
            },
            "inputs": {
                "type": "object",
                "additionalProperties": true,
                "description": "Optional fresh values for declared Event variables."
            }
        },
        "required": ["source_workflow_instance_id", "idempotency_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Replay Workflow instance tool schema is an object")
    .clone()
}

fn list_workflow_instance_replays_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "source_workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required source Workflow-instance identity."
            }
        },
        "required": ["source_workflow_instance_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow-instance replay list tool schema is an object")
    .clone()
}

fn patch_workflow_instance_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance identity."
            },
            "nickel_source": {
                "type": "string",
                "minLength": 1,
                "description": "Required authored Nickel Patch source; maximum 512 KiB measured in UTF-8 bytes."
            }
        },
        "required": ["workflow_instance_id", "nickel_source"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Patch Workflow instance tool schema is an object")
    .clone()
}

fn get_patch_status_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "patch_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Patch identity."
            }
        },
        "required": ["patch_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Patch status tool schema is an object")
    .clone()
}

fn get_patch_source_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "patch_key": {
                "type": "string",
                "format": "uuid",
                "description": "Required durable Patch key returned by accepted submission or status."
            }
        },
        "required": ["patch_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Patch source tool schema is an object")
    .clone()
}

fn list_compaction_quarantine_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "state": {
                "type": "string",
                "enum": COMPACTION_QUARANTINE_STATES,
                "description": "Optional canonical Compaction-quarantine lifecycle state."
            },
            "cursor": {
                "type": "string",
                "minLength": 1,
                "description": "Optional opaque continuation returned by the API component. The facade does not decode it."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": 100,
                "default": 50,
                "description": "Maximum Compaction-quarantine records returned in this canonical page."
            }
        },
        "required": [],
        "additionalProperties": false
    })
    .as_object()
    .expect("Compaction-quarantine list tool schema is an object")
    .clone()
}

fn redrive_compaction_quarantine_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "quarantine_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Compaction-quarantine identity."
            },
            "idempotency_key": {
                "type": "string",
                "minLength": 1,
                "maxLength": 200,
                "description": "Required caller-supplied value forwarded only in Idempotency-Key. Reuse the same value for explicit retry."
            }
        },
        "required": ["quarantine_id", "idempotency_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Compaction-quarantine redrive tool schema is an object")
    .clone()
}

fn list_workflows_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": 200,
                "default": 50,
                "description": "Maximum Workflows returned from the canonical ordered top projection."
            }
        },
        "required": [],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow list tool schema is an object")
    .clone()
}

fn get_workflow_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow identity."
            },
            "version": {
                "type": "integer",
                "minimum": 1,
                "description": "Optional canonical Workflow version selector. Omission selects the API component's Default version."
            }
        },
        "required": ["workflow_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow detail tool schema is an object")
    .clone()
}

fn workflow_status_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow identity."
            }
        },
        "required": ["workflow_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow status tool schema is an object")
    .clone()
}

fn get_signal_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "signal_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Signal identity."
            }
        },
        "required": ["signal_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Signal status tool schema is an object")
    .clone()
}

fn get_workflow_instance_context_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance identity."
            }
        },
        "required": ["workflow_instance_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow-instance context tool schema is an object")
    .clone()
}

fn list_workflow_instance_events_input_schema() -> JsonObject {
    scoped_events_input_schema(false)
}

fn list_task_instance_events_input_schema() -> JsonObject {
    scoped_events_input_schema(true)
}

fn scoped_events_input_schema(task_instance_required: bool) -> JsonObject {
    let required = if task_instance_required {
        vec!["workflow_instance_id", "task_instance_id"]
    } else {
        vec!["workflow_instance_id"]
    };
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance parent identity."
            },
            "task_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Task-instance identity. Required as the scoped parent for list_task_instance_events; optional exact entity filter for list_workflow_instance_events."
            },
            "occurred_after": {
                "type": "string",
                "format": "date-time",
                "description": "Optional inclusive RFC 3339 Server event occurrence-time lower bound."
            },
            "occurred_before": {
                "type": "string",
                "format": "date-time",
                "description": "Optional exclusive RFC 3339 Server event occurrence-time upper bound."
            },
            "category": {
                "type": "array",
                "items": {"type": "string", "enum": EVENT_CATEGORIES},
                "minItems": 1,
                "maxItems": EVENT_CATEGORIES.len(),
                "uniqueItems": true,
                "description": "Optional repeated Server event category filter; values are ORed."
            },
            "event_type": {
                "type": "array",
                "items": {"type": "string", "enum": EVENT_TYPES},
                "minItems": 1,
                "maxItems": EVENT_TYPES.len(),
                "uniqueItems": true,
                "description": "Optional repeated exact Server event type filter; values are ORed."
            },
            "attention": {
                "type": "array",
                "items": {"type": "string", "enum": EVENT_ATTENTION_VALUES},
                "minItems": 1,
                "maxItems": EVENT_ATTENTION_VALUES.len(),
                "uniqueItems": true,
                "description": "Optional repeated operator-attention filter; values are ORed."
            },
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Optional exact Workflow identity filter."
            },
            "edge_id": {
                "type": "string",
                "format": "uuid",
                "description": "Optional exact Edge identity filter."
            },
            "signal_id": {
                "type": "string",
                "format": "uuid",
                "description": "Optional exact Signal identity filter."
            },
            "patch_id": {
                "type": "string",
                "format": "uuid",
                "description": "Optional exact Patch identity filter."
            },
            "cursor": {
                "type": "string",
                "minLength": 1,
                "description": "Optional opaque older_cursor or newer_cursor returned by a prior scoped Server event page."
            }
        },
        "required": required,
        "additionalProperties": false
    })
    .as_object()
    .expect("scoped Server event tool schema is an object")
    .clone()
}
fn get_workflow_calendar_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow identity."
            },
            "year": {
                "type": "integer",
                "description": "Required canonical calendar year."
            },
            "tz": {
                "type": "string",
                "description": "Optional canonical IANA timezone. Omission preserves API component UTC default."
            }
        },
        "required": ["workflow_id", "year"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow calendar tool schema is an object")
    .clone()
}

fn list_terminal_workflow_instances_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Optional Workflow identity filter."
            },
            "state": {
                "type": "string",
                "enum": ["Completed", "Failed", "Cancelled"],
                "description": "Optional canonical terminal Workflow-instance state."
            },
            "scheduled_from": {
                "type": "string",
                "format": "date-time",
                "description": "Optional inclusive scheduled-time lower bound."
            },
            "scheduled_to": {
                "type": "string",
                "format": "date-time",
                "description": "Optional inclusive scheduled-time upper bound."
            },
            "cursor": {
                "type": "string",
                "minLength": 1,
                "description": "Optional opaque continuation cursor returned by API component. The facade does not decode it."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": 100,
                "default": 50,
                "description": "Maximum terminal Workflow instances returned in this canonical page."
            }
        },
        "required": [],
        "additionalProperties": false
    })
    .as_object()
    .expect("Terminal Workflow-instance list tool schema is an object")
    .clone()
}

fn list_workflow_instances_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow identity."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": 200,
                "default": 50,
                "description": "Maximum Workflow instances returned in the canonical newest-first top projection."
            },
            "date": {
                "type": "string",
                "format": "date",
                "description": "Optional local date filter in YYYY-MM-DD format."
            },
            "tz": {
                "type": "string",
                "description": "Optional IANA timezone for the local-date filter. Omission preserves the API component UTC default."
            }
        },
        "required": ["workflow_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow-instance list tool schema is an object")
    .clone()
}

fn get_workflow_instance_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance identity."
            }
        },
        "required": ["workflow_instance_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Workflow-instance detail tool schema is an object")
    .clone()
}

fn list_task_instances_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Workflow-instance identity."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": 200,
                "default": 50,
                "description": "Maximum Task instances returned in canonical Task identity, Attempt, then Task-instance identity order."
            }
        },
        "required": ["workflow_instance_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Task-instance list tool schema is an object")
    .clone()
}

fn get_task_logs_input_schema() -> JsonObject {
    json!({
        "type": "object",
        "properties": {
            "workflow_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required parent Workflow identity."
            },
            "workflow_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required parent Workflow-instance identity."
            },
            "task_instance_id": {
                "type": "string",
                "format": "uuid",
                "description": "Required Task-instance identity."
            },
            "tail_batches": {
                "type": "integer",
                "minimum": 1,
                "maximum": 200,
                "default": 50,
                "description": "Maximum Log batches in the bounded tail page."
            },
            "before_seq": {
                "type": "integer",
                "minimum": 0,
                "description": "Optional existing Log sequence boundary qualifying an earlier bounded tail page."
            }
        },
        "required": ["workflow_id", "workflow_instance_id", "task_instance_id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Task-instance Log tool schema is an object")
    .clone()
}

fn optional_environment(name: &'static str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => {
            bail!("{name} must contain valid UTF-8")
        }
    }
}

fn validate_endpoint(endpoint: &Url) -> Result<()> {
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        bail!("MCP API endpoint must not contain credentials");
    }
    match endpoint.scheme() {
        "https" => Ok(()),
        "http" if is_loopback(endpoint) => Ok(()),
        "http" => bail!("plaintext MCP API endpoint must use a loopback host"),
        _ => bail!("MCP API endpoint must use HTTP or HTTPS"),
    }
}

fn is_loopback(endpoint: &Url) -> bool {
    endpoint.host_str().is_some_and(|host| {
        host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    })
}

fn parse_result_truncated(headers: &reqwest::header::HeaderMap) -> Option<bool> {
    parse_boolean_header(headers, RESULT_TRUNCATED_HEADER)
}

fn parse_live_data_available(headers: &reqwest::header::HeaderMap) -> Option<bool> {
    parse_boolean_header(headers, LIVE_DATA_AVAILABLE_HEADER)
}

fn parse_boolean_header(headers: &reqwest::header::HeaderMap, name: &'static str) -> Option<bool> {
    match headers.get(name)?.to_str().ok()? {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

fn observation_time() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn success_observation(status: StatusCode, data: Value) -> CallToolResult {
    finalize_observation(
        json!({
            "ok": true,
            "observed_at": observation_time(),
            "http_status": status.as_u16(),
            "data": data,
        }),
        false,
    )
}

fn failure_observation(
    status: Option<StatusCode>,
    code: &'static str,
    message: &str,
) -> CallToolResult {
    debug_assert!(PUBLIC_ERROR_CODES.contains(&code));
    let mut observation = json!({
        "ok": false,
        "observed_at": observation_time(),
        "error": {
            "code": code,
            "message": bounded_public_message(message),
        }
    });
    if let Some(status) = status {
        observation["http_status"] = json!(status.as_u16());
    }
    finalize_observation(observation, true)
}

fn finalize_observation(observation: Value, is_error: bool) -> CallToolResult {
    let observed_bytes = encoded_json_byte_count(&observation);
    if observed_bytes <= MAX_ENCODED_RESULT_BYTES {
        return if is_error {
            CallToolResult::structured_error(observation)
        } else {
            CallToolResult::structured(observation)
        };
    }

    let mut oversized = json!({
        "ok": false,
        "observed_at": observation["observed_at"].clone(),
        "error": {
            "code": "response_too_large",
            "message": "encoded result exceeds 512 KiB limit",
            "observed_bytes": observed_bytes,
            "limit_bytes": MAX_ENCODED_RESULT_BYTES,
        }
    });
    if let Some(status) = observation.get("http_status") {
        oversized["http_status"] = status.clone();
    }
    debug_assert!(encoded_json_byte_count(&oversized) <= MAX_ENCODED_RESULT_BYTES);
    CallToolResult::structured_error(oversized)
}

#[derive(Default)]
struct ByteCounter {
    bytes: usize,
}

impl io::Write for ByteCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes += buffer.len();
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encoded_json_byte_count(value: &Value) -> usize {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, value)
        .expect("serializing a JSON value to an infallible byte counter");
    counter.bytes
}

fn bounded_public_message(message: &str) -> &str {
    let mut end = message.len().min(MAX_PUBLIC_ERROR_MESSAGE_BYTES);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    &message[..end]
}
fn register_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    register_response_is_valid(status, data)
}

fn trigger_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    matches!(status, StatusCode::OK | StatusCode::ACCEPTED) && trigger_response_is_valid(data)
}

fn cancel_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    matches!(status, StatusCode::OK | StatusCode::ACCEPTED) && cancel_response_is_valid(data)
}

fn list_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK && data.is_array()
}

fn replay_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    let Some(response) = data.as_object() else {
        return false;
    };
    let identity_is_valid = response
        .get("replay_instance_id")
        .and_then(Value::as_str)
        .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok());
    let code_is_valid = response
        .get("replay_instance_code")
        .and_then(Value::as_str)
        .is_some_and(|code| !code.is_empty());
    if !identity_is_valid || !code_is_valid {
        return false;
    }

    match status {
        StatusCode::ACCEPTED => {
            response.get("status").and_then(Value::as_str) == Some("accepted")
                && response
                    .get("doomed")
                    .and_then(Value::as_array)
                    .is_some_and(|doomed| {
                        doomed.iter().all(|identity| {
                            identity
                                .as_str()
                                .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
                        })
                    })
        }
        StatusCode::OK => response.get("status").and_then(Value::as_str) == Some("deduplicated"),
        _ => false,
    }
}

fn replay_list_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK
        && expected_identity.is_some_and(|source_identity| {
            data.as_array().is_some_and(|rows| {
                rows.iter()
                    .all(|row| replay_row_is_valid(row, source_identity))
            })
        })
}

fn replay_row_is_valid(row: &Value, expected_source_identity: &str) -> bool {
    let Some(row) = row.as_object() else {
        return false;
    };
    let uuid_field_is_valid = |field: &str| {
        row.get(field)
            .and_then(Value::as_str)
            .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
    };
    let code_field_is_valid = |field: &str| {
        row.get(field)
            .and_then(Value::as_str)
            .is_some_and(|code| !code.is_empty())
    };
    uuid_field_is_valid("replay_instance_id")
        && code_field_is_valid("replay_instance_code")
        && row.get("source_instance_id").and_then(Value::as_str) == Some(expected_source_identity)
        && uuid_field_is_valid("source_instance_id")
        && code_field_is_valid("source_instance_code")
        && row
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|status| !status.is_empty())
        && row
            .get("name")
            .is_some_and(|name| name.is_null() || name.is_string())
        && row
            .get("resume_from")
            .and_then(Value::as_array)
            .is_some_and(|identities| identities.iter().all(replay_identity_ref_is_valid))
        && row
            .get("shadowed_keys")
            .and_then(Value::as_array)
            .is_some_and(|keys| keys.iter().all(Value::is_string))
        && row
            .get("created_at")
            .and_then(Value::as_str)
            .is_some_and(|created_at| chrono::DateTime::parse_from_rfc3339(created_at).is_ok())
}

fn replay_identity_ref_is_valid(identity: &Value) -> bool {
    let Some(identity) = identity.as_object() else {
        return false;
    };
    identity
        .get("id")
        .and_then(Value::as_str)
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
        && identity
            .get("code")
            .and_then(Value::as_str)
            .is_some_and(|code| !code.is_empty())
}
fn patch_submission_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::ACCEPTED
        && data.as_object().is_some_and(|response| {
            response
                .get("patch_id")
                .and_then(Value::as_str)
                .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
                && response
                    .get("patch_key")
                    .and_then(Value::as_str)
                    .is_some_and(|key| uuid::Uuid::parse_str(key).is_ok())
                && response.get("status").and_then(Value::as_str) == Some("accepted")
        })
}

fn patch_status_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK
        && expected_identity.is_some_and(|expected_patch_id| {
            data.as_object().is_some_and(|response| {
                response.get("patch_id").and_then(Value::as_str) == Some(expected_patch_id)
                    && uuid::Uuid::parse_str(expected_patch_id).is_ok()
                    && response
                        .get("patch_key")
                        .and_then(Value::as_str)
                        .is_some_and(|key| uuid::Uuid::parse_str(key).is_ok())
                    && response
                        .get("workflow_instance_id")
                        .and_then(Value::as_str)
                        .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
                    && response
                        .get("workflow_instance_code")
                        .and_then(Value::as_str)
                        .is_some_and(|code| !code.is_empty())
                    && response
                        .get("status")
                        .and_then(Value::as_str)
                        .is_some_and(|status| {
                            matches!(
                                status,
                                "Validating"
                                    | "Building"
                                    | "Submitted"
                                    | "Applied"
                                    | "Rejected"
                                    | "BuildFailed"
                            )
                        })
                    && response
                        .get("applied_version")
                        .is_some_and(nullable_non_negative_integer_is_valid)
                    && response
                        .get("outcome")
                        .is_some_and(nullable_string_is_valid)
                    && response.get("reason").is_some_and(nullable_string_is_valid)
                    && response
                        .get("updated_at")
                        .and_then(Value::as_str)
                        .is_some_and(|updated_at| {
                            chrono::DateTime::parse_from_rfc3339(updated_at).is_ok()
                        })
            })
        })
}

fn patch_source_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK
        && expected_identity.is_some_and(|expected_patch_key| {
            data.as_object().is_some_and(|response| {
                let source_pair_is_valid =
                    match (response.get("source"), response.get("source_format")) {
                        (Some(source), Some(source_format))
                            if source.is_null() && source_format.is_null() =>
                        {
                            true
                        }
                        (Some(source), Some(source_format)) => {
                            source.is_string()
                                && source_format
                                    .as_str()
                                    .is_some_and(|format| matches!(format, "nickel" | "json"))
                        }
                        _ => false,
                    };

                response.get("patch_key").and_then(Value::as_str) == Some(expected_patch_key)
                    && uuid::Uuid::parse_str(expected_patch_key).is_ok()
                    && response
                        .get("workflow_instance_id")
                        .and_then(Value::as_str)
                        .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
                    && response
                        .get("workflow_instance_code")
                        .and_then(Value::as_str)
                        .is_some_and(|code| !code.is_empty())
                    && response
                        .get("applied_version")
                        .is_some_and(nullable_non_negative_integer_is_valid)
                    && source_pair_is_valid
            })
        })
}

fn compaction_quarantine_page_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    if status != StatusCode::OK {
        return false;
    }
    let Some(page) = data.as_object() else {
        return false;
    };
    let cursor_is_valid = page.get("next_cursor").is_some_and(|cursor| {
        cursor.is_null() || cursor.as_str().is_some_and(|cursor| !cursor.is_empty())
    });
    page.get("items")
        .and_then(Value::as_array)
        .is_some_and(|items| items.iter().all(compaction_quarantine_row_is_valid))
        && cursor_is_valid
}

fn compaction_quarantine_row_is_valid(row: &Value) -> bool {
    let Some(row) = row.as_object() else {
        return false;
    };
    let valid_uuid = |value: &Value| {
        value
            .as_str()
            .is_some_and(|value| uuid::Uuid::parse_str(value).is_ok())
    };
    let valid_optional_uuid = |value: &Value| {
        value.is_null()
            || value
                .as_str()
                .is_some_and(|value| uuid::Uuid::parse_str(value).is_ok())
    };
    let valid_optional_non_empty_string =
        |value: &Value| value.is_null() || value.as_str().is_some_and(|value| !value.is_empty());
    let valid_time = |value: &Value| {
        value
            .as_str()
            .is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_ok())
    };
    let valid_optional_time = |value: &Value| {
        value.is_null()
            || value
                .as_str()
                .is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_ok())
    };

    row.get("id").is_some_and(valid_uuid)
        && row.get("tenant_id").is_some_and(valid_uuid)
        && row
            .get("workflow_instance_id")
            .is_some_and(valid_optional_uuid)
        && row
            .get("workflow_instance_code")
            .is_some_and(valid_optional_non_empty_string)
        && [
            "payload_digest",
            "source",
            "source_reference",
            "failure_class",
            "error_fingerprint",
            "latest_error",
        ]
        .iter()
        .all(|field| {
            row.get(*field)
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty())
        })
        && row
            .get("state")
            .and_then(Value::as_str)
            .is_some_and(|state| COMPACTION_QUARANTINE_STATES.contains(&state))
        && row.get("attempts").and_then(Value::as_u64).is_some()
        && row.get("first_seen_at").is_some_and(valid_time)
        && row.get("last_seen_at").is_some_and(valid_time)
        && row.get("redrive_id").is_some_and(valid_optional_uuid)
        && row
            .get("redrive_requested_at")
            .is_some_and(valid_optional_time)
        && row
            .get("redrive_started_at")
            .is_some_and(valid_optional_time)
        && row
            .get("redrive_completed_at")
            .is_some_and(valid_optional_time)
        && row
            .get("redrive_error")
            .is_some_and(nullable_string_is_valid)
}

fn compaction_redrive_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    matches!(status, StatusCode::OK | StatusCode::ACCEPTED)
        && expected_identity.is_some_and(|expected_identity| {
            data.as_object().is_some_and(|response| {
                response.get("id").and_then(Value::as_str) == Some(expected_identity)
                    && response
                        .get("redrive_id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
                    && response
                        .get("state")
                        .and_then(Value::as_str)
                        .is_some_and(|state| COMPACTION_QUARANTINE_STATES.contains(&state))
            })
        })
}

fn activate_workflow_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    workflow_status_response_is_valid(status, data, expected_identity, "Active")
}

fn deactivate_workflow_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    workflow_status_response_is_valid(status, data, expected_identity, "Inactive")
}

fn workflow_status_response_is_valid(
    status: StatusCode,
    data: &Value,
    expected_identity: Option<&str>,
    expected_status: &str,
) -> bool {
    status == StatusCode::OK
        && expected_identity.is_some_and(|expected_identity| {
            data.as_object().is_some_and(|response| {
                response
                    .get("application")
                    .is_some_and(workflow_status_application_is_valid)
                    && response.get("created").is_some_and(Value::is_boolean)
                    && response
                        .get("effect_id")
                        .and_then(Value::as_str)
                        .is_some_and(|identity| !identity.is_empty())
                    && response.get("status").and_then(Value::as_str) == Some(expected_status)
                    && response.get("workflow_id").and_then(Value::as_str)
                        == Some(expected_identity)
                    && response
                        .get("workflow_version")
                        .and_then(Value::as_i64)
                        .is_some_and(|version| version > 0)
            })
        })
}

fn workflow_status_application_is_valid(application: &Value) -> bool {
    application.as_object().is_some_and(|application| {
        match application.get("kind").and_then(Value::as_str) {
            Some("Applied") => !application.contains_key("current_version"),
            Some("Superseded") => application
                .get("current_version")
                .and_then(Value::as_i64)
                .is_some_and(|version| version > 0),
            _ => false,
        }
    })
}

fn nullable_non_negative_integer_is_valid(value: &Value) -> bool {
    value.is_null() || value.as_i64().is_some_and(|value| value >= 0) || value.as_u64().is_some()
}

fn nullable_string_is_valid(value: &Value) -> bool {
    value.is_null() || value.is_string()
}

fn workflow_calendar_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    if status != StatusCode::OK {
        return false;
    }
    let Some(calendar) = data.as_object() else {
        return false;
    };
    let scalar_fields_are_valid = calendar
        .get("year")
        .and_then(Value::as_i64)
        .and_then(|year| i32::try_from(year).ok())
        .is_some()
        && calendar
            .get("tz")
            .and_then(Value::as_str)
            .is_some_and(|timezone| timezone.parse::<chrono_tz::Tz>().is_ok())
        && calendar
            .get("live_data_available")
            .is_some_and(Value::is_boolean);
    let days_are_valid = calendar
        .get("days")
        .and_then(Value::as_array)
        .is_some_and(|days| days.iter().all(workflow_calendar_day_is_valid));
    scalar_fields_are_valid && days_are_valid
}

fn workflow_calendar_day_is_valid(day: &Value) -> bool {
    let Some(day) = day.as_object() else {
        return false;
    };
    let date_is_valid = day
        .get("date")
        .and_then(Value::as_str)
        .is_some_and(|date| chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok());
    let count = |name| {
        day.get(name)
            .and_then(Value::as_i64)
            .filter(|count| *count >= 0)
    };
    let (
        Some(completed),
        Some(failed),
        Some(cancelled),
        Some(in_progress),
        Some(scheduled),
        Some(total),
    ) = (
        count("completed"),
        count("failed"),
        count("cancelled"),
        count("in_progress"),
        count("scheduled"),
        count("total"),
    )
    else {
        return false;
    };
    let expected_total = completed
        .checked_add(failed)
        .and_then(|total| total.checked_add(cancelled))
        .and_then(|total| total.checked_add(in_progress))
        .and_then(|total| total.checked_add(scheduled));
    date_is_valid && expected_total == Some(total)
}

fn terminal_workflow_instances_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    if status != StatusCode::OK {
        return false;
    }
    let Some(page) = data.as_object() else {
        return false;
    };
    let cursor_is_valid = page.get("next_cursor").is_some_and(|cursor| {
        cursor.is_null() || cursor.as_str().is_some_and(|cursor| !cursor.is_empty())
    });
    page.get("items")
        .and_then(Value::as_array)
        .is_some_and(|items| items.iter().all(terminal_workflow_instance_is_valid))
        && cursor_is_valid
}

fn terminal_workflow_instance_is_valid(instance: &Value) -> bool {
    let Some(instance) = instance.as_object() else {
        return false;
    };
    let scheduled_at_is_valid = instance.get("scheduled_at").is_some_and(|scheduled_at| {
        scheduled_at.is_null()
            || scheduled_at.as_str().is_some_and(|scheduled_at| {
                chrono::DateTime::parse_from_rfc3339(scheduled_at).is_ok()
            })
    });
    instance
        .get("id")
        .and_then(Value::as_str)
        .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
        && instance
            .get("workflow_instance_code")
            .and_then(Value::as_str)
            .is_some_and(|code| !code.is_empty())
        && instance
            .get("workflow_id")
            .and_then(Value::as_str)
            .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
        && instance
            .get("workflow_version")
            .and_then(Value::as_i64)
            .is_some_and(|version| version > 0)
        && instance.get("name").is_some_and(Value::is_string)
        && instance
            .get("state")
            .and_then(Value::as_str)
            .is_some_and(|state| matches!(state, "Completed" | "Failed" | "Cancelled"))
        && scheduled_at_is_valid
        && instance
            .get("archived_at")
            .and_then(Value::as_str)
            .is_some_and(|archived_at| chrono::DateTime::parse_from_rfc3339(archived_at).is_ok())
        && instance.get("task_count").and_then(Value::as_u64).is_some()
}

fn workflow_detail_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK
        && expected_identity
            .is_some_and(|identity| workflow_detail_response_is_valid(data, identity))
}

fn signal_status_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK
        && expected_identity.is_some_and(|identity| signal_status_response_is_valid(data, identity))
}

fn signal_status_response_is_valid(data: &Value, expected_signal_id: &str) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };

    let optional_uuid_is_valid = |field: &str| {
        object.get(field).is_none_or(|value| {
            value
                .as_str()
                .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
        })
    };
    let optional_string_is_valid = |field: &str| object.get(field).is_none_or(Value::is_string);
    let optional_non_negative_i32_is_valid = |field: &str| {
        object.get(field).is_none_or(|value| {
            value
                .as_i64()
                .is_some_and(|number| (0..=i64::from(i32::MAX)).contains(&number))
        })
    };
    let captures_summary_is_valid = object.get("captures_summary").is_none_or(|value| {
        value
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string))
    });

    object
        .get("signal_id")
        .and_then(Value::as_str)
        .is_some_and(|identity| identity == expected_signal_id)
        && object
            .get("signal_code")
            .and_then(Value::as_str)
            .is_some_and(|code| !code.is_empty())
        && object
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|status| matches!(status, "pending" | "materialized" | "terminal"))
        && optional_uuid_is_valid("workflow_id")
        && optional_uuid_is_valid("workflow_instance_id")
        && optional_string_is_valid("workflow_instance_code")
        && captures_summary_is_valid
        && optional_non_negative_i32_is_valid("applied_count")
        && optional_string_is_valid("name")
        && optional_non_negative_i32_is_valid("matched_workflows")
}

fn workflow_instance_context_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK && workflow_instance_context_response_is_valid(data)
}

fn event_history_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK && event_history_page_is_valid(data)
}

fn event_history_page_is_valid(data: &Value) -> bool {
    let Some(page) = data.as_object() else {
        return false;
    };
    let Some(items) = page.get("items").and_then(Value::as_array) else {
        return false;
    };
    let matching_count = page.get("matching_count").and_then(Value::as_i64);
    let snapshot_high_water = page.get("snapshot_high_water").and_then(Value::as_i64);
    items.iter().all(event_history_item_is_valid)
        && matching_count
            .is_some_and(|count| count >= i64::try_from(items.len()).unwrap_or(i64::MAX))
        && snapshot_high_water.is_some_and(|high_water| high_water >= 0)
        && event_history_cursor_is_valid(page.get("older_cursor"))
        && event_history_cursor_is_valid(page.get("newer_cursor"))
        && page.get("at_live_head").is_some_and(Value::is_boolean)
}

fn event_history_item_is_valid(item: &Value) -> bool {
    let Some(item) = item.as_object() else {
        return false;
    };
    item.get("seq")
        .and_then(Value::as_i64)
        .is_some_and(|seq| seq > 0)
        && item
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
        && item
            .get("server_event_code")
            .and_then(Value::as_str)
            .is_some_and(|code| !code.is_empty())
        && item
            .get("ts")
            .and_then(Value::as_str)
            .is_some_and(|timestamp| chrono::DateTime::parse_from_rfc3339(timestamp).is_ok())
        && item
            .get("event_type")
            .and_then(Value::as_str)
            .is_some_and(|event_type| !event_type.is_empty())
        && item.contains_key("payload")
        && item.get("normalized").is_some_and(Value::is_object)
}

fn event_history_cursor_is_valid(cursor: Option<&Value>) -> bool {
    match cursor {
        Some(Value::Null) => true,
        Some(Value::String(cursor)) => !cursor.is_empty(),
        None | Some(_) => false,
    }
}

fn workflow_instance_context_response_is_valid(data: &Value) -> bool {
    let Some(context) = data.as_object() else {
        return false;
    };
    context
        .get("storage")
        .and_then(Value::as_str)
        .is_some_and(|storage| matches!(storage, "archived" | "live"))
        && context
            .get("run")
            .and_then(Value::as_object)
            .is_some_and(context_scope_fields_are_valid)
        && context
            .get("trigger")
            .and_then(Value::as_object)
            .is_some_and(context_scope_fields_are_valid)
        && context
            .get("gates")
            .and_then(Value::as_array)
            .is_some_and(|gates| gates.iter().all(context_gate_scope_is_valid))
}

fn context_scope_fields_are_valid(scope: &JsonObject) -> bool {
    let Some(entries) = scope.get("entries").and_then(Value::as_array) else {
        return false;
    };
    if !entries.iter().all(context_entry_is_valid) {
        return false;
    }
    match (
        scope.get("availability").and_then(Value::as_str),
        scope.get("complete").and_then(Value::as_bool),
    ) {
        (Some("available"), Some(true)) => true,
        (Some("not_retained"), Some(false)) => entries.is_empty(),
        _ => false,
    }
}

fn context_gate_scope_is_valid(scope: &Value) -> bool {
    let Some(scope) = scope.as_object() else {
        return false;
    };
    scope
        .get("signal_id")
        .and_then(Value::as_str)
        .is_some_and(|identity| uuid::Uuid::parse_str(identity).is_ok())
        && scope
            .get("signal_code")
            .and_then(Value::as_str)
            .is_some_and(|code| !code.is_empty())
        && context_scope_fields_are_valid(scope)
}

fn context_entry_is_valid(entry: &Value) -> bool {
    let Some(entry) = entry.as_object() else {
        return false;
    };
    entry.get("name").is_some_and(Value::is_string)
        && entry.get("kind").is_some_and(Value::is_string)
        && entry.contains_key("value")
        && entry.get("secret").is_some_and(Value::is_boolean)
        && entry.get("present").is_some_and(Value::is_boolean)
        && entry.get("producer").is_some_and(Value::is_string)
        && entry.get("created_at").is_some_and(Value::is_string)
}

fn instance_snapshot_success_response_is_valid(
    status: StatusCode,
    body: &[u8],
    data: &Value,
    expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK
        && expected_identity
            .is_some_and(|identity| instance_snapshot_response_is_valid(body, data, identity))
}

fn task_log_success_response_is_valid(
    status: StatusCode,
    _body: &[u8],
    data: &Value,
    _expected_identity: Option<&str>,
) -> bool {
    status == StatusCode::OK && task_log_page_is_valid(data)
}
fn register_response_is_valid(status: StatusCode, data: &Value) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };
    let common_fields_are_valid = object.get("message").is_some_and(Value::is_string)
        && object.get("workflow_id").is_some_and(Value::is_string)
        && object
            .get("workflow_version")
            .is_some_and(json_number_is_integer);
    if !common_fields_are_valid {
        return false;
    }

    match status {
        StatusCode::OK => object
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|status| matches!(status, "NoOp" | "Refreshed")),
        StatusCode::ACCEPTED => {
            object
                .get("status")
                .and_then(Value::as_str)
                .is_some_and(|status| matches!(status, "Building" | "BuildRequeued"))
                && object
                    .get("task_count")
                    .and_then(Value::as_u64)
                    .is_some_and(|count| count <= i32::MAX as u64)
        }
        _ => false,
    }
}

fn trigger_response_is_valid(data: &Value) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };
    let signal_id_is_valid = object
        .get("signal_id")
        .and_then(Value::as_str)
        .is_some_and(|signal_id| uuid::Uuid::parse_str(signal_id).is_ok());
    let scheduled_at_is_valid = match object.get("scheduled_at") {
        None | Some(Value::Null) => true,
        Some(Value::String(scheduled_at)) => {
            chrono::DateTime::parse_from_rfc3339(scheduled_at).is_ok()
        }
        Some(_) => false,
    };

    signal_id_is_valid
        && object.get("deduplicated").is_some_and(Value::is_boolean)
        && scheduled_at_is_valid
}

fn cancel_response_is_valid(data: &Value) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };
    let signal_id_is_valid = object
        .get("signal_id")
        .and_then(Value::as_str)
        .is_some_and(|signal_id| uuid::Uuid::parse_str(signal_id).is_ok());
    let applied_is_valid = object
        .get("applied")
        .is_none_or(|value| value.is_null() || value.is_boolean());
    let instances_matched_is_valid = object.get("instances_matched").is_none_or(|value| {
        value.is_null()
            || value
                .as_u64()
                .is_some_and(|instances_matched| instances_matched <= u32::MAX.into())
    });
    let deduplicated_is_valid = object
        .get("deduplicated")
        .is_none_or(|value| value.is_null() || value.is_boolean());

    signal_id_is_valid && applied_is_valid && instances_matched_is_valid && deduplicated_is_valid
}

fn workflow_detail_response_is_valid(data: &Value, expected_workflow_id: &str) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };
    let versions_are_valid = object
        .get("available_versions")
        .and_then(Value::as_array)
        .is_some_and(|versions| {
            versions.iter().all(|version| {
                version.as_object().is_some_and(|version| {
                    version
                        .get("version")
                        .and_then(Value::as_i64)
                        .is_some_and(|version| version > 0)
                        && version.get("status").is_some_and(Value::is_string)
                        && version
                            .get("inserted_at")
                            .and_then(Value::as_str)
                            .is_some_and(|inserted_at| {
                                chrono::DateTime::parse_from_rfc3339(inserted_at).is_ok()
                            })
                })
            })
        });
    let latest_run_state_is_valid = object
        .get("latest_run_state")
        .is_some_and(|value| value.is_null() || value.is_string());
    let latest_run_at_is_valid = object.get("latest_run_at").is_some_and(|value| {
        value.is_null()
            || value.as_str().is_some_and(|latest_run_at| {
                chrono::DateTime::parse_from_rfc3339(latest_run_at).is_ok()
            })
    });

    object
        .get("workflow_id")
        .and_then(Value::as_str)
        .is_some_and(|workflow_id| workflow_id == expected_workflow_id)
        && object.get("namespace").is_some_and(Value::is_string)
        && object.get("slug").is_some_and(Value::is_string)
        && object
            .get("version")
            .and_then(Value::as_i64)
            .is_some_and(|version| version > 0)
        && object.get("nickel_source").is_some_and(Value::is_string)
        && object.contains_key("workflow_definition")
        && versions_are_valid
        && latest_run_state_is_valid
        && latest_run_at_is_valid
        && object
            .get("completed_runs")
            .and_then(Value::as_i64)
            .is_some_and(|completed_runs| completed_runs >= 0)
}

fn instance_snapshot_response_is_valid(
    body: &[u8],
    data: &Value,
    expected_instance_id: &str,
) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };
    let identities_are_valid = object
        .get("id")
        .and_then(Value::as_str)
        .is_some_and(|id| id == expected_instance_id)
        && object
            .get("workflow_id")
            .and_then(Value::as_str)
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
    let scalar_fields_are_valid = object.get("name").is_some_and(Value::is_string)
        && object.get("workflow_name").is_some_and(Value::is_string)
        && object
            .get("workflow_version")
            .is_some_and(json_number_is_integer)
        && object.get("state").is_some_and(Value::is_string)
        && object
            .get("storage")
            .and_then(Value::as_str)
            .is_some_and(|storage| matches!(storage, "live" | "archived"))
        && object.get("task_count").and_then(Value::as_u64).is_some()
        && object
            .get("completed_tasks")
            .and_then(Value::as_u64)
            .is_some();
    let collection_fields_are_valid = object.get("transitions").is_some_and(Value::is_array)
        && object.get("tags").is_some_and(Value::is_object)
        && object.get("tasks").is_some_and(Value::is_array)
        && object.get("task_instances").is_some_and(Value::is_array)
        && object.get("graph").is_some_and(Value::is_object)
        && object
            .get("routing_variables")
            .is_some_and(Value::is_object);

    identities_are_valid
        && scalar_fields_are_valid
        && collection_fields_are_valid
        && serde_json::from_slice::<tickr_proto::instance::InstanceSnapshot>(body).is_ok()
}

fn json_number_is_integer(value: &Value) -> bool {
    value.as_i64().is_some() || value.as_u64().is_some()
}

fn task_log_page_is_valid(data: &Value) -> bool {
    let Some(object) = data.as_object() else {
        return false;
    };
    let Some(batches) = object.get("batches").and_then(Value::as_array) else {
        return false;
    };
    let batches_are_valid = batches.iter().all(|batch| {
        batch.as_object().is_some_and(|batch| {
            batch.get("seq").and_then(Value::as_u64).is_some()
                && batch.get("text").is_some_and(Value::is_string)
        })
    });
    let optional_last_seq_is_valid = object
        .get("last_seq")
        .is_none_or(|value| value.is_null() || value.as_u64().is_some());
    let optional_exit_status_is_valid = object
        .get("exit_status")
        .is_none_or(|value| value.is_null() || value.as_i64().is_some());
    let optional_exit_reason_is_valid = object
        .get("exit_reason")
        .is_none_or(|value| value.is_null() || value.is_string());

    batches_are_valid
        && object.get("has_earlier").is_some_and(Value::is_boolean)
        && object.get("marker_present").is_some_and(Value::is_boolean)
        && optional_last_seq_is_valid
        && optional_exit_status_is_valid
        && optional_exit_reason_is_valid
}

fn safe_api_error_message(body: &[u8], sensitive_values: &[&str]) -> Option<String> {
    let response: Value = serde_json::from_slice(body).ok()?;
    let message = response.get("error")?.as_str()?;
    if message.is_empty()
        || contains_ascii_case_insensitive(message, "bearer ")
        || contains_ascii_case_insensitive(message, "authorization")
        || contains_ascii_case_insensitive(message, "http://")
        || contains_ascii_case_insensitive(message, "https://")
    {
        return None;
    }

    if sensitive_values
        .iter()
        .any(|value| !value.is_empty() && message.contains(value))
    {
        return None;
    }

    Some(bounded_public_message(message).to_owned())
}

fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}
fn classify_list_workflows_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Workflow list request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Workflow list",
        )
    }
}

fn classify_list_workflows_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow list request",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Workflow list request"),
        StatusCode::NOT_FOUND => ("not_found", "Workflow list was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow list request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported Workflow list conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Workflow list",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => {
            ("internal", "API component failed while listing Workflows")
        }
        _ => (
            "invalid_api_response",
            "API component returned unexpected Workflow list status",
        ),
    }
}

fn classify_list_workflow_instances_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Workflow-instance list request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Workflow-instance list",
        )
    }
}

fn classify_list_workflow_instances_http_failure(
    status: StatusCode,
) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow-instance list request",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Workflow-instance list request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Workflow was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow-instance list request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Workflow-instance list conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Workflow-instance list",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while listing Workflow instances",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Workflow-instance list status",
        ),
    }
}

fn classify_list_task_instances_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Task-instance list request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Task-instance list",
        )
    }
}

fn classify_list_task_instances_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Task-instance list request",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Task-instance list request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Workflow instance was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Task-instance list request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Task-instance list conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Task-instance list",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while listing Task instances",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Task-instance list status",
        ),
    }
}

fn classify_task_logs_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Task-instance Log request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Task-instance Logs",
        )
    }
}

fn classify_task_logs_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Task-instance Log request",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Task-instance Log request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Task-instance Logs were not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Task-instance Log request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Task-instance Log conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Task-instance Logs",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading Task-instance Logs",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Task-instance Log status",
        ),
    }
}

fn classify_get_workflow_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Workflow detail request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Workflow detail",
        )
    }
}

fn classify_get_workflow_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow detail selector",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Workflow detail request"),
        StatusCode::NOT_FOUND => ("not_found", "Workflow was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow detail request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Workflow detail conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Workflow detail",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading Workflow detail",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Workflow detail status",
        ),
    }
}

fn classify_get_signal_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Signal status request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Signal status",
        )
    }
}

fn classify_get_signal_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Signal identity"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Signal status request"),
        StatusCode::NOT_FOUND => ("not_found", "Signal was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Signal status request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported Signal status conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Signal status",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading Signal status",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Signal status",
        ),
    }
}

fn classify_get_workflow_instance_context_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Workflow-instance context request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Workflow-instance context",
        )
    }
}

fn classify_event_history_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Scoped Server event request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for scoped Server event history",
        )
    }
}

fn classify_event_history_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected scoped Server event request",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied scoped Server event request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Scoped Server event parent was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Scoped Server event request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported scoped Server event conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "Scoped Server event projection is unavailable",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading scoped Server event history",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected scoped Server event status",
        ),
    }
}

fn classify_get_workflow_instance_context_http_failure(
    status: StatusCode,
) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow-instance identity",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Workflow-instance context request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Workflow instance was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow-instance context request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Workflow-instance context conflict",
        ),
        StatusCode::BAD_GATEWAY => (
            "api_unavailable",
            "API component unavailable for Workflow-instance context",
        ),
        StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component required live scope unavailable for Workflow-instance context",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading Workflow-instance context",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Workflow-instance context response",
        ),
    }
}
fn classify_workflow_calendar_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Workflow calendar request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Workflow calendar",
        )
    }
}

fn classify_workflow_calendar_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow calendar input",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Workflow calendar request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Workflow was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow calendar request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Workflow calendar conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Workflow calendar",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading Workflow calendar",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Workflow calendar status",
        ),
    }
}

fn classify_terminal_workflow_instances_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Terminal Workflow-instance request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for terminal Workflow instances",
        )
    }
}

fn classify_terminal_workflow_instances_http_failure(
    status: StatusCode,
) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected terminal Workflow-instance input",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied terminal Workflow-instance request",
        ),
        StatusCode::NOT_FOUND => (
            "not_found",
            "Terminal Workflow-instance collection was not found",
        ),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Terminal Workflow-instance request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported terminal Workflow-instance conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for terminal Workflow instances",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading terminal Workflow instances",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected terminal Workflow-instance status",
        ),
    }
}

fn classify_get_workflow_instance_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Workflow-instance detail request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Workflow-instance detail",
        )
    }
}

fn classify_get_workflow_instance_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow-instance identity",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component requires authentication"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Workflow-instance detail request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Workflow instance was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow-instance detail request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Workflow-instance detail conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component live store unavailable for Workflow-instance detail",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed while reading Workflow-instance detail",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Workflow-instance detail status",
        ),
    }
}

fn classify_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Register request timed out")
    } else {
        ("api_unavailable", "API component unavailable")
    }
}

fn classify_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Register input"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Register request"),
        StatusCode::NOT_FOUND => ("not_found", "Register route was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Register request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported a Register conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
            ("api_unavailable", "API component is unavailable")
        }
        StatusCode::INTERNAL_SERVER_ERROR => {
            ("internal", "API component failed the Register request")
        }
        _ => (
            "invalid_api_response",
            "API component returned an unexpected Register status",
        ),
    }
}

fn classify_trigger_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Trigger request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Trigger request",
        )
    }
}

fn classify_trigger_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Trigger input"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Trigger request"),
        StatusCode::NOT_FOUND => ("not_found", "Workflow was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Trigger request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported a Trigger conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
            ("api_unavailable", "API component is unavailable")
        }
        StatusCode::INTERNAL_SERVER_ERROR => {
            ("internal", "API component failed the Trigger request")
        }
        _ => (
            "invalid_api_response",
            "API component returned an unexpected Trigger status",
        ),
    }
}

fn classify_replay_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Replay request timed out")
    } else {
        ("api_unavailable", "API component unavailable for replay")
    }
}

fn classify_replay_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected replay input"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied replay request"),
        StatusCode::NOT_FOUND => ("not_found", "Replay source was not found or unavailable"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Replay request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported replay conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
            ("api_unavailable", "API component unavailable for replay")
        }
        StatusCode::INTERNAL_SERVER_ERROR => ("internal", "API component failed replay request"),
        _ => (
            "invalid_api_response",
            "API component returned unexpected replay status",
        ),
    }
}

fn classify_replay_list_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Replay reverse-link request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for replay reverse-link read",
        )
    }
}

fn classify_replay_list_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected replay reverse-link input",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied replay reverse-link request",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Replay source was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Replay reverse-link request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported replay reverse-link conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for replay reverse-link read",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed replay reverse-link request",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected replay reverse-link status",
        ),
    }
}
fn classify_patch_submission_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        (
            "timeout",
            "Patch submission timed out with ambiguous outcome",
        )
    } else {
        (
            "api_unavailable",
            "API component unavailable; Patch submission outcome is ambiguous",
        )
    }
}

fn classify_patch_submission_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Patch input"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Patch submission"),
        StatusCode::NOT_FOUND => ("not_found", "Patch submission target was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => (
            "timeout",
            "Patch submission timed out with ambiguous outcome",
        ),
        StatusCode::CONFLICT => ("conflict", "API component reported Patch conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Patch submission",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => ("internal", "API component failed Patch submission"),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Patch submission status",
        ),
    }
}

fn classify_patch_status_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Patch status request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Patch status",
        )
    }
}

fn classify_patch_status_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Patch identity"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Patch status request"),
        StatusCode::NOT_FOUND => ("not_found", "Patch was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Patch status request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported Patch status conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Patch status",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => {
            ("internal", "API component failed Patch status request")
        }
        _ => (
            "invalid_api_response",
            "API component returned unexpected Patch status",
        ),
    }
}

fn classify_patch_source_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Patch source request timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Patch source",
        )
    }
}

fn classify_patch_source_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Patch key"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Patch source request"),
        StatusCode::NOT_FOUND => ("not_found", "Patch source was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Patch source request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported Patch source conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Patch source",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => {
            ("internal", "API component failed Patch source request")
        }
        _ => (
            "invalid_api_response",
            "API component returned unexpected Patch source status",
        ),
    }
}

fn classify_compaction_quarantine_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Compaction-quarantine read timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Compaction-quarantine read",
        )
    }
}

fn classify_compaction_quarantine_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Compaction-quarantine filters",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Compaction-quarantine read",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Compaction-quarantine route was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Compaction-quarantine read timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Compaction-quarantine read conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Compaction-quarantine read",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed Compaction-quarantine read",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Compaction-quarantine read status",
        ),
    }
}

fn classify_compaction_redrive_transport_failure(
    error: &reqwest::Error,
) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Compaction-quarantine redrive timed out")
    } else {
        (
            "api_unavailable",
            "API component unavailable for Compaction-quarantine redrive",
        )
    }
}

fn classify_compaction_redrive_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Compaction-quarantine redrive",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => (
            "forbidden",
            "API component denied Compaction-quarantine redrive",
        ),
        StatusCode::NOT_FOUND => ("not_found", "Compaction quarantine record was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Compaction-quarantine redrive timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported competing Compaction-quarantine redrive",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Compaction-quarantine redrive",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => (
            "internal",
            "API component failed Compaction-quarantine redrive",
        ),
        _ => (
            "invalid_api_response",
            "API component returned unexpected Compaction-quarantine redrive status",
        ),
    }
}

fn classify_workflow_status_transport_failure(
    error: &reqwest::Error,
    operation_label: &str,
) -> (&'static str, String) {
    if error.is_timeout() {
        (
            "timeout",
            format!("Workflow {operation_label} request timed out"),
        )
    } else {
        (
            "api_unavailable",
            format!("API component unavailable during Workflow {operation_label}"),
        )
    }
}

fn classify_workflow_status_http_failure(
    status: StatusCode,
    operation_label: &str,
) -> (&'static str, String) {
    let (code, message) = match status {
        StatusCode::BAD_REQUEST => (
            "invalid_input",
            "API component rejected Workflow status input",
        ),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Workflow status request"),
        StatusCode::NOT_FOUND => ("not_found", "Workflow was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Workflow status request timed out")
        }
        StatusCode::CONFLICT => (
            "conflict",
            "API component reported Workflow status conflict",
        ),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => (
            "api_unavailable",
            "API component unavailable for Workflow status change",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => {
            ("internal", "API component failed Workflow status request")
        }
        _ => (
            "invalid_api_response",
            "API component returned an unexpected Workflow status",
        ),
    };
    (code, format!("{message} during {operation_label}"))
}

fn classify_cancel_transport_failure(error: &reqwest::Error) -> (&'static str, &'static str) {
    if error.is_timeout() {
        ("timeout", "Cancel request timed out")
    } else {
        ("api_unavailable", "API component unavailable during Cancel")
    }
}

fn classify_cancel_http_failure(status: StatusCode) -> (&'static str, &'static str) {
    match status {
        StatusCode::BAD_REQUEST => ("invalid_input", "API component rejected Cancel input"),
        StatusCode::UNAUTHORIZED => ("unauthenticated", "API component authentication required"),
        StatusCode::FORBIDDEN => ("forbidden", "API component denied Cancel request"),
        StatusCode::NOT_FOUND => ("not_found", "Workflow instance was not found"),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            ("timeout", "Cancel request timed out")
        }
        StatusCode::CONFLICT => ("conflict", "API component reported Cancel conflict"),
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
            ("api_unavailable", "API component is unavailable")
        }
        StatusCode::INTERNAL_SERVER_ERROR => ("internal", "API component failed Cancel request"),
        _ => (
            "invalid_api_response",
            "API component returned an unexpected Cancel status",
        ),
    }
}

fn init_diagnostics() {
    // Stdout belongs exclusively to MCP framing; diagnostics always use stderr.
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_target(false)
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn transport_timeout_has_public_timeout_classification() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind timeout fixture");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("timeout fixture address")
        );
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.expect("accept timeout request");
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let client = Client::builder()
            .timeout(Duration::from_millis(10))
            .build()
            .expect("build timeout client");
        let error = client
            .get(endpoint)
            .send()
            .await
            .expect_err("fixture request must time out");

        assert!(error.is_timeout());
        assert_eq!(
            classify_transport_failure(&error),
            ("timeout", "Register request timed out")
        );
        server.abort();
    }
}

#[cfg(test)]
mod catalog_tests {
    use super::*;

    #[test]
    fn shipped_catalog_is_complete() {
        validate_operation_catalog(OPERATION_CATALOG).expect("shipped catalog is valid");
        assert_eq!(OPERATION_CATALOG.len(), 25);
    }

    #[test]
    fn catalog_rejects_duplicate_tool_names() {
        let mut catalog = OPERATION_CATALOG.to_vec();
        catalog[1].name = catalog[0].name;

        assert!(validate_operation_catalog(&catalog).is_err());
    }

    #[test]
    fn catalog_rejects_duplicate_canonical_operations() {
        let mut catalog = OPERATION_CATALOG.to_vec();
        catalog[1].compatibility = catalog[0].compatibility;

        assert!(validate_operation_catalog(&catalog).is_err());
    }

    #[test]
    fn catalog_rejects_missing_dispatch() {
        let mut catalog = OPERATION_CATALOG.to_vec();
        catalog[0].dispatch = None;

        assert!(validate_operation_catalog(&catalog).is_err());
    }

    #[test]
    fn catalog_rejects_missing_compatibility_requirement() {
        let mut catalog = OPERATION_CATALOG.to_vec();
        catalog[0].compatibility = None;

        assert!(validate_operation_catalog(&catalog).is_err());
    }
    fn dispatch_name(dispatch: OperationDispatch) -> &'static str {
        match dispatch {
            OperationDispatch::RegisterWorkflow => "register_workflow",
            OperationDispatch::ListWorkflows => "list_workflows",
            OperationDispatch::TriggerWorkflow => "trigger_workflow",
            OperationDispatch::ListWorkflowInstances => "list_workflow_instances",
            OperationDispatch::GetWorkflowInstance => "get_workflow_instance",
            OperationDispatch::ListTaskInstances => "list_task_instances",
            OperationDispatch::GetTaskLogs => "get_task_logs",
            OperationDispatch::CancelWorkflowInstance => "cancel_workflow_instance",
            OperationDispatch::GetWorkflow => "get_workflow",
            OperationDispatch::GetWorkflowCalendar => "get_workflow_calendar",
            OperationDispatch::ListTerminalWorkflowInstances => "list_terminal_workflow_instances",
            OperationDispatch::GetSignal => "get_signal",
            OperationDispatch::GetWorkflowInstanceContext => "get_workflow_instance_context",
            OperationDispatch::ListWorkflowInstanceEvents => "list_workflow_instance_events",
            OperationDispatch::ListTaskInstanceEvents => "list_task_instance_events",
            OperationDispatch::CancelTask => "cancel_task",
            OperationDispatch::ReplayWorkflowInstance => "replay_workflow_instance",
            OperationDispatch::ListWorkflowInstanceReplays => "list_workflow_instance_replays",
            OperationDispatch::PatchWorkflowInstance => "patch_workflow_instance",
            OperationDispatch::GetPatchStatus => "get_patch_status",
            OperationDispatch::GetPatchSource => "get_patch_source",
            OperationDispatch::ListCompactionQuarantine => "list_compaction_quarantine",
            OperationDispatch::RedriveCompactionQuarantine => "redrive_compaction_quarantine",
            OperationDispatch::ActivateWorkflow => "activate_workflow",
            OperationDispatch::DeactivateWorkflow => "deactivate_workflow",
        }
    }

    #[test]
    fn operational_tool_inventory_matches_approved_golden() {
        let golden: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/mcp_operational_tool_inventory_v1.json"
        ))
        .expect("approved operational tool inventory parses");
        assert_eq!(golden["schema_version"], json!(1));
        let approved_tools = golden["tools"]
            .as_array()
            .expect("approved operational tool entries");
        assert_eq!(approved_tools.len(), OPERATION_CATALOG.len());

        for (operation, approved) in OPERATION_CATALOG.iter().zip(approved_tools) {
            let listed = serde_json::to_value(build_tool(operation))
                .expect("tools/list catalog projection serializes");
            assert_eq!(approved["name"], listed["name"], "tool name projection");
            assert_eq!(
                approved["classification"],
                json!(if operation.annotations.read_only {
                    "read-only"
                } else {
                    "state-changing"
                }),
                "{} classification",
                operation.name
            );
            assert_eq!(
                approved["annotations"], listed["annotations"],
                "{} annotations",
                operation.name
            );
            assert_eq!(
                approved["input_schema"], listed["inputSchema"],
                "{} input schema",
                operation.name
            );

            let dispatch = operation
                .dispatch
                .expect("approved operation has catalog dispatch");
            assert_eq!(
                approved["dispatch"],
                json!(dispatch_name(dispatch)),
                "{} dispatch",
                operation.name
            );

            let compatibility = operation
                .compatibility
                .expect("approved operation has compatibility requirement");
            assert_eq!(
                approved["compatibility"]["method"],
                json!(compatibility.method),
                "{} compatibility method",
                operation.name
            );
            assert_eq!(
                approved["compatibility"]["path"],
                json!(compatibility.path),
                "{} compatibility path",
                operation.name
            );
            let parameters = compatibility
                .required_parameters
                .iter()
                .map(|parameter| {
                    json!({
                        "name": parameter.name,
                        "in": parameter.location,
                        "required": parameter.required,
                        "schema_type": parameter.schema_type,
                        "min_length": parameter.min_length,
                        "max_length": parameter.max_length,
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                approved["compatibility"]["parameters"],
                json!(parameters),
                "{} compatibility parameters",
                operation.name
            );

            let schema_properties = approved["input_schema"]["properties"]
                .as_object()
                .expect("approved input schema properties")
                .keys()
                .collect::<std::collections::BTreeSet<_>>();
            let arguments = approved["arguments"]
                .as_object()
                .expect("approved HTTP argument locations");
            let located_arguments = arguments.keys().collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                schema_properties, located_arguments,
                "{} must locate every MCP argument exactly once",
                operation.name
            );
            for mapping in arguments.values() {
                let location = mapping["in"].as_str().expect("argument location");
                assert!(
                    matches!(location, "path" | "query" | "header" | "body"),
                    "{} has unsupported argument location {location}",
                    operation.name
                );
                let name = mapping["name"].as_str().expect("canonical argument name");
                if location == "path" {
                    assert!(
                        compatibility.path.contains(&format!("{{{name}}}")),
                        "{} path argument {name} is absent from {}",
                        operation.name,
                        compatibility.path
                    );
                }
            }
            for parameter in &parameters {
                assert!(
                    arguments.values().any(|mapping| {
                        mapping["in"] == parameter["in"] && mapping["name"] == parameter["name"]
                    }),
                    "{} compatibility parameter {} lacks an approved argument mapping",
                    operation.name,
                    parameter["name"]
                );
            }
        }
    }
}
