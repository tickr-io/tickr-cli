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
const REGISTER_TOOL_NAME: &str = "register_workflow";
const LIST_WORKFLOWS_TOOL_NAME: &str = "list_workflows";
const TRIGGER_WORKFLOW_TOOL_NAME: &str = "trigger_workflow";
const LIST_WORKFLOW_INSTANCES_TOOL_NAME: &str = "list_workflow_instances";
const GET_WORKFLOW_INSTANCE_TOOL_NAME: &str = "get_workflow_instance";
const LIST_TASK_INSTANCES_TOOL_NAME: &str = "list_task_instances";
const GET_TASK_LOGS_TOOL_NAME: &str = "get_task_logs";
const CANCEL_WORKFLOW_INSTANCE_TOOL_NAME: &str = "cancel_workflow_instance";
const OPENAPI_ROUTE: &str = "/api-docs/openapi.json";
const REGISTER_ROUTE: &str = "/api/workflows/register";
const LIST_WORKFLOWS_ROUTE: &str = "/api/workflows";
const TRIGGER_ROUTE_SUFFIX: &str = "trigger";
const WORKFLOW_INSTANCES_ROUTE_SUFFIX: &str = "instances";
const CANCEL_ROUTE_SUFFIX: &str = "cancel";
const RESULT_TRUNCATED_HEADER: &str = "x-tickr-result-truncated";
const LIVE_DATA_AVAILABLE_HEADER: &str = "x-live-data-available";
const EXPECTED_API_MAJOR: u64 = 0;
const EXPECTED_API_MINOR: u64 = 2;
const REQUIRED_OPERATIONS: &[(&str, &str)] = &[
    ("/api/workflows", "get"),
    (REGISTER_ROUTE, "post"),
    ("/api/workflows/{workflow_id}/trigger", "post"),
    ("/api/workflows/{id}/instances", "get"),
    ("/api/workflows/instances/{id}", "get"),
    ("/api/workflows/instances/{id}/tasks", "get"),
    (
        "/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs",
        "get",
    ),
    ("/api/workflows/instances/{id}/cancel", "post"),
];
const LIMITED_LIST_OPERATIONS: &[(&str, &str)] = &[
    ("/api/workflows", "get"),
    ("/api/workflows/{id}/instances", "get"),
    ("/api/workflows/instances/{id}/tasks", "get"),
];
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
    register_tool: Tool,
    list_workflows_tool: Tool,
    trigger_workflow_tool: Tool,
    list_workflow_instances_tool: Tool,
    get_workflow_instance_tool: Tool,
    list_task_instances_tool: Tool,
    cancel_workflow_instance_tool: Tool,
    get_task_logs_tool: Tool,
    compatibility: Arc<OnceCell<ApiCompatibility>>,
}

#[derive(Clone, Copy)]
enum ApiCompatibility {
    Compatible,
    Incompatible,
}

impl McpFacade {
    fn from_process(args: McpArgs) -> Result<Self> {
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
            register_tool: register_tool(),
            list_workflows_tool: list_workflows_tool(),
            trigger_workflow_tool: trigger_workflow_tool(),
            list_workflow_instances_tool: list_workflow_instances_tool(),
            get_workflow_instance_tool: get_workflow_instance_tool(),
            list_task_instances_tool: list_task_instances_tool(),
            get_task_logs_tool: get_task_logs_tool(),
            cancel_workflow_instance_tool: cancel_workflow_instance_tool(),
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
        Ok(if openapi_is_compatible(&document) {
            ApiCompatibility::Compatible
        } else {
            ApiCompatibility::Incompatible
        })
    }

    async fn register_workflow(&self, arguments: RegisterWorkflowArguments) -> CallToolResult {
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
        if !register_response_is_valid(status, &data) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Register response",
            );
        }
        success_observation(status, data)
    }

    async fn trigger_workflow(&self, arguments: TriggerWorkflowArguments) -> CallToolResult {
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
        if !trigger_response_is_valid(&data) {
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
    ) -> CallToolResult {
        let route = format!(
            "/api/workflows/{WORKFLOW_INSTANCES_ROUTE_SUFFIX}/{}/{CANCEL_ROUTE_SUFFIX}",
            arguments.workflow_instance_id
        );
        let cancel_url = match self.api_endpoint.join(&route) {
            Ok(url) => url,
            Err(_) => {
                return failure_observation(
                    None,
                    "internal",
                    "MCP facade could not form Cancel route",
                );
            }
        };
        let body = CancelWorkflowInstanceBody {
            note: arguments.note.as_deref(),
        };
        let mut request = self
            .client
            .post(cancel_url.clone())
            .header("Idempotency-Key", arguments.idempotency_key.as_str())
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
                arguments.workflow_instance_id.as_str(),
                arguments.idempotency_key.as_str(),
                arguments.note.as_deref().unwrap_or_default(),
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
        if !cancel_response_is_valid(&data) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Cancel response",
            );
        }
        success_observation(status, data)
    }

    async fn list_workflows(&self, arguments: ListWorkflowsArguments) -> CallToolResult {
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

    async fn list_workflow_instances(
        &self,
        arguments: ListWorkflowInstancesArguments,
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

    async fn list_task_instances(&self, arguments: ListTaskInstancesArguments) -> CallToolResult {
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

    async fn get_task_logs(&self, arguments: GetTaskLogsArguments) -> CallToolResult {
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
            Ok(data) if task_log_page_is_valid(&data) => data,
            _ => {
                return failure_observation(
                    Some(status),
                    "invalid_api_response",
                    "API component returned an invalid Task-instance Log page",
                );
            }
        };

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
        if !instance_snapshot_response_is_valid(&body, &data, &arguments.workflow_instance_id) {
            return failure_observation(
                Some(status),
                "invalid_api_response",
                "API component returned an invalid Instance snapshot",
            );
        }

        success_observation(status, data)
    }
}

fn openapi_is_compatible(document: &Value) -> bool {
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
    let operations_present = REQUIRED_OPERATIONS.iter().all(|(path, method)| {
        paths
            .get(*path)
            .and_then(|path_item| path_item.get(*method))
            .is_some_and(Value::is_object)
    });
    operations_present
        && LIMITED_LIST_OPERATIONS.iter().all(|(path, method)| {
            paths
                .get(*path)
                .and_then(|path_item| path_item.get(*method))
                .and_then(|operation| operation.get("parameters"))
                .and_then(Value::as_array)
                .is_some_and(|parameters| {
                    parameters.iter().any(|parameter| {
                        parameter.get("name").and_then(Value::as_str) == Some("limit")
                            && parameter.get("in").and_then(Value::as_str) == Some("query")
                    })
                })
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
    if uuid::Uuid::parse_str(&arguments.workflow_instance_id).is_err() {
        return Err(failure_observation(
            None,
            "invalid_input",
            "workflow_instance_id must be a UUID",
        ));
    }
    if arguments.idempotency_key.is_empty()
        || reqwest::header::HeaderValue::from_str(&arguments.idempotency_key).is_err()
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "idempotency_key must be a non-empty valid HTTP header value",
        ));
    }
    if arguments
        .note
        .as_deref()
        .is_some_and(|note| note.len() > 4 * 1024)
    {
        return Err(failure_observation(
            None,
            "invalid_input",
            "note exceeds 4 KiB UTF-8 byte limit",
        ));
    }
    Ok(arguments)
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
        std::future::ready(Ok(ListToolsResult::with_all_items(vec![
            self.register_tool.clone(),
            self.list_workflows_tool.clone(),
            self.trigger_workflow_tool.clone(),
            self.list_workflow_instances_tool.clone(),
            self.get_workflow_instance_tool.clone(),
            self.list_task_instances_tool.clone(),
            self.get_task_logs_tool.clone(),
            self.cancel_workflow_instance_tool.clone(),
        ])))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        match name {
            REGISTER_TOOL_NAME => Some(self.register_tool.clone()),
            LIST_WORKFLOWS_TOOL_NAME => Some(self.list_workflows_tool.clone()),
            TRIGGER_WORKFLOW_TOOL_NAME => Some(self.trigger_workflow_tool.clone()),
            LIST_WORKFLOW_INSTANCES_TOOL_NAME => Some(self.list_workflow_instances_tool.clone()),
            GET_WORKFLOW_INSTANCE_TOOL_NAME => Some(self.get_workflow_instance_tool.clone()),
            LIST_TASK_INSTANCES_TOOL_NAME => Some(self.list_task_instances_tool.clone()),
            GET_TASK_LOGS_TOOL_NAME => Some(self.get_task_logs_tool.clone()),
            CANCEL_WORKFLOW_INSTANCE_TOOL_NAME => Some(self.cancel_workflow_instance_tool.clone()),
            _ => None,
        }
    }

    fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_ {
        async move {
            match request.name.as_ref() {
                REGISTER_TOOL_NAME => {
                    let arguments = match validate_register_workflow_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.register_workflow(arguments).await.into())
                }
                TRIGGER_WORKFLOW_TOOL_NAME => {
                    let arguments = match validate_trigger_workflow_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.trigger_workflow(arguments).await.into())
                }
                LIST_WORKFLOWS_TOOL_NAME => {
                    let arguments = match validate_list_workflows_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.list_workflows(arguments).await.into())
                }
                LIST_WORKFLOW_INSTANCES_TOOL_NAME => {
                    let arguments = match validate_list_workflow_instances_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.list_workflow_instances(arguments).await.into())
                }
                GET_WORKFLOW_INSTANCE_TOOL_NAME => {
                    let arguments = match validate_get_workflow_instance_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.get_workflow_instance(arguments).await.into())
                }
                LIST_TASK_INSTANCES_TOOL_NAME => {
                    let arguments = match validate_list_task_instances_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.list_task_instances(arguments).await.into())
                }
                GET_TASK_LOGS_TOOL_NAME => {
                    let arguments = match validate_get_task_logs_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.get_task_logs(arguments).await.into())
                }
                CANCEL_WORKFLOW_INSTANCE_TOOL_NAME => {
                    let arguments = match validate_cancel_workflow_instance_arguments(request) {
                        Ok(arguments) => arguments,
                        Err(failure) => return Ok(failure.into()),
                    };
                    if let Some(failure) = self.compatibility_failure().await {
                        return Ok(failure.into());
                    }
                    Ok(self.cancel_workflow_instance(arguments).await.into())
                }
                _ => Err(ErrorData::new(
                    ErrorCode::METHOD_NOT_FOUND,
                    "unknown MCP tool",
                    None,
                )),
            }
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

#[derive(Serialize)]
struct CancelWorkflowInstanceBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListWorkflowsArguments {
    #[serde(default = "default_workflow_list_limit")]
    limit: u16,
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

fn register_tool() -> Tool {
    let input_schema = json!({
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
    .clone();

    Tool::new(
        REGISTER_TOOL_NAME,
        "Registers a Workflow through the API component and mutates Data-plane state by potentially queuing a build. Registration has no Idempotency-Key semantics. The facade sends the mutation once and never retries automatically.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(true)
            .idempotent(false)
            .open_world(true),
    )
}

fn trigger_workflow_tool() -> Tool {
    let input_schema = json!({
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
    .clone();

    Tool::new(
        TRIGGER_WORKFLOW_TOOL_NAME,
        "Triggers a Workflow through the API component and mutates Data-plane state. A caller-supplied Idempotency-Key is required; reuse the same key for explicit retries. The facade sends the mutation once and never retries automatically.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(true)
            .idempotent(true)
            .open_world(true),
    )
}

fn cancel_workflow_instance_tool() -> Tool {
    let input_schema = json!({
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
                "description": "Optional cancellation note; maximum 4 KiB measured as UTF-8 bytes."
            }
        },
        "required": ["workflow_instance_id", "idempotency_key"],
        "additionalProperties": false
    })
    .as_object()
    .expect("Cancel Workflow instance tool schema object")
    .clone();

    Tool::new(
        CANCEL_WORKFLOW_INSTANCE_TOOL_NAME,
        "Cancels one Workflow instance through the API component and mutates Data-plane state. A caller-supplied Idempotency-Key is required; reuse the same key for explicit retries. The facade sends the mutation once and never retries automatically.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(true)
            .idempotent(true)
            .open_world(true),
    )
}

fn list_workflows_tool() -> Tool {
    let input_schema = json!({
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
    .clone();

    Tool::new(
        LIST_WORKFLOWS_TOOL_NAME,
        "Lists one fresh bounded canonical Workflow projection through the API component. This is read-only, performs no polling, and reports known truncation in result metadata.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .idempotent(true)
            .open_world(true),
    )
}

fn list_workflow_instances_tool() -> Tool {
    let input_schema = json!({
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
    .expect("Workflow-instance list tool schema is object")
    .clone();

    Tool::new(
        LIST_WORKFLOW_INSTANCES_TOOL_NAME,
        "Lists one fresh bounded canonical newest-first Workflow-instance projection through API component. This read-only tool performs no polling and independently reports known truncation and live-data availability.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .idempotent(true)
            .open_world(true),
    )
}

fn get_workflow_instance_tool() -> Tool {
    let input_schema = json!({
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
    .clone();

    Tool::new(
        GET_WORKFLOW_INSTANCE_TOOL_NAME,
        "Gets one fresh complete canonical Instance snapshot through the API component. This read-only tool performs one detail read without polling, caching, or graph clipping; oversized snapshots fail explicitly.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .idempotent(true)
            .open_world(true),
    )
}

fn list_task_instances_tool() -> Tool {
    let input_schema = json!({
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
    .clone();

    Tool::new(
        LIST_TASK_INSTANCES_TOOL_NAME,
        "Lists one fresh bounded canonical Task-instance projection through the API component. This read-only tool preserves every Task-instance field and API ordering without adapter sorting or polling, and reports truncation independently from live-data availability.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .idempotent(true)
            .open_world(true),
    )
}

fn get_task_logs_tool() -> Tool {
    let input_schema = json!({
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
    .clone();

    Tool::new(
        GET_TASK_LOGS_TOOL_NAME,
        "Reads one fresh bounded tail page of one Task instance's Logs through the API component. This read-only tool preserves Log batches and terminal metadata without full-content download, cursor polling, hidden polling, or clipping.",
        Arc::<JsonObject>::new(input_schema),
    )
    .with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .idempotent(true)
            .open_world(true),
    )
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
