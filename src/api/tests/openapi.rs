use std::collections::BTreeSet;

const EXPECTED_OPERATIONS: &[(&str, &str)] = &[
    ("/", "get"),
    ("/health", "get"),
    ("/api/health", "get"),
    ("/api/activity/events", "get"),
    ("/api/activity/events/{event_id}", "get"),
    ("/api/activity/signals", "get"),
    ("/api/activity/signals/{signal_id}", "get"),
    ("/api/compaction/quarantine", "get"),
    ("/api/compaction/quarantine/{id}/redrive", "post"),
    ("/api/runs", "get"),
    ("/api/workflows", "get"),
    ("/api/workflows/register", "post"),
    ("/api/workflows/{workflow_id}", "get"),
    ("/api/workflows/{workflow_id}/activate", "post"),
    ("/api/workflows/{workflow_id}/deactivate", "post"),
    ("/api/workflows/{workflow_id}/trigger", "post"),
    ("/api/workflows/instances/{id}/patch", "post"),
    ("/api/workflows/instances/{id}/replay", "post"),
    ("/api/workflows/instances/{id}/replays", "get"),
    ("/api/workflows/instances/{id}/loops/history", "get"),
    (
        "/api/workflows/instances/{instance}/loops/{name}/control",
        "post",
    ),
    ("/api/patches/{patch_id}", "get"),
    ("/api/patches/{patch_key}/source", "get"),
    ("/api/signals/cancel", "post"),
    ("/api/workflows/instances/{id}/cancel", "post"),
    ("/api/workflows/instances/{id}/tasks/{task_id}/cancel", "post"),
    ("/api/signals/wakeup", "post"),
    ("/api/signals/{signal_id}", "get"),
    ("/api/workflows/{id}/instances", "get"),
    ("/api/workflows/{id}/calendar", "get"),
    ("/api/workflows/instances/{id}", "get"),
    ("/api/workflows/instances/{id}/tasks", "get"),
    ("/api/workflows/instances/{id}/context", "get"),
    ("/api/workflows/instances/{id}/events", "get"),
    (
        "/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events",
        "get",
    ),
    ("/api/tenant", "get"),
    ("/api/dashboard/clock", "get"),
    ("/api/dashboard/upcoming", "get"),
    ("/api/events", "get"),
    ("/api/events/{server_event_id}", "get"),
    ("/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs", "get"),
];

#[test]
fn generated_openapi_is_deterministic_and_committed() {
    let first = tickr_api::http::routes::openapi_yaml().expect("generate OpenAPI");
    let second = tickr_api::http::routes::openapi_yaml().expect("regenerate OpenAPI");
    assert_eq!(first, second, "generation must be byte deterministic");

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../console/openapi.yaml");
    let committed = std::fs::read_to_string(path).expect("read committed OpenAPI");
    assert_eq!(committed, first, "run `just generate-openapi`");
}

#[test]
fn generated_openapi_covers_every_runtime_operation() {
    let document = tickr_api::http::routes::openapi_document();
    let actual: BTreeSet<_> = document
        .paths
        .paths
        .iter()
        .flat_map(|(path, item)| {
            let mut methods = Vec::new();
            if item.get.is_some() {
                methods.push((path.as_str(), "get"));
            }
            if item.post.is_some() {
                methods.push((path.as_str(), "post"));
            }
            methods
        })
        .collect();
    let expected: BTreeSet<_> = EXPECTED_OPERATIONS.iter().copied().collect();
    assert_eq!(actual, expected);
}

#[test]
fn task_event_history_documents_authoritative_parent_scope() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let parameters = document
        .pointer(
            "/paths/~1api~1workflows~1instances~1{workflow_instance_id}~1tasks~1{task_instance_id}~1events/get/parameters",
        )
        .and_then(serde_json::Value::as_array)
        .expect("Task-instance Event-history parameters");

    for (name, description) in [
        ("workflow_instance_id", "Workflow instance UUID"),
        ("task_instance_id", "Task instance UUID"),
    ] {
        let parameter = parameters
            .iter()
            .find(|parameter| parameter["in"] == "path" && parameter["name"] == name)
            .unwrap_or_else(|| panic!("missing authoritative {name} path parameter"));
        assert_eq!(parameter["required"], true);
        assert_eq!(parameter["description"], description);
        assert_eq!(parameter["schema"]["type"], "string");
        assert_eq!(parameter["schema"]["format"], "uuid");
    }
}

#[test]
fn task_cancel_documents_optional_idempotency_header() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let parameter = document
        .pointer(
            "/paths/~1api~1workflows~1instances~1{id}~1tasks~1{task_id}~1cancel/post/parameters",
        )
        .and_then(serde_json::Value::as_array)
        .and_then(|parameters| {
            parameters
                .iter()
                .find(|parameter| parameter["name"] == "Idempotency-Key")
        })
        .expect("Task Cancel Idempotency-Key parameter");

    assert_eq!(parameter["in"], "header");
    assert_eq!(parameter["required"], false);
    assert_eq!(parameter["schema"]["type"], "string");
}

#[test]
fn compaction_redrive_documents_required_bounded_idempotency_header() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let parameter = document
        .pointer("/paths/~1api~1compaction~1quarantine~1{id}~1redrive/post/parameters")
        .and_then(serde_json::Value::as_array)
        .and_then(|parameters| {
            parameters
                .iter()
                .find(|parameter| parameter["name"] == "Idempotency-Key")
        })
        .expect("Compaction redrive Idempotency-Key parameter");

    assert_eq!(parameter["in"], "header");
    assert_eq!(parameter["required"], true);
    assert_eq!(parameter["schema"]["type"], "string");
    assert_eq!(parameter["schema"]["minLength"], 1);
    assert_eq!(parameter["schema"]["maxLength"], 200);
}

#[test]
fn workflow_collection_documents_limit_and_truncation() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let operation = document
        .pointer("/paths/~1api~1workflows/get")
        .expect("Workflow collection operation");
    let limit = operation["parameters"]
        .as_array()
        .expect("Workflow collection parameters")
        .iter()
        .find(|parameter| parameter["name"] == "limit")
        .expect("optional limit parameter");

    assert_eq!(limit["in"], "query");
    assert_eq!(limit["required"], false);
    assert_eq!(limit["schema"]["minimum"], 1);
    assert_eq!(limit["schema"]["maximum"], 200);
    assert_eq!(
        operation["responses"]["200"]["headers"]["X-Tickr-Result-Truncated"]["schema"]["type"],
        "boolean"
    );
}

#[test]
fn workflow_instance_collection_documents_limit_and_independent_headers() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let operation = document
        .pointer("/paths/~1api~1workflows~1{id}~1instances/get")
        .expect("Workflow-instance collection operation");
    let limit = operation["parameters"]
        .as_array()
        .expect("Workflow-instance collection parameters")
        .iter()
        .find(|parameter| parameter["name"] == "limit")
        .expect("optional limit parameter");

    assert_eq!(limit["in"], "query");
    assert_eq!(limit["required"], false);
    assert_eq!(limit["schema"]["minimum"], 1);
    assert_eq!(limit["schema"]["maximum"], 200);
    for header in ["X-Live-Data-Available", "X-Tickr-Result-Truncated"] {
        assert_eq!(
            operation["responses"]["200"]["headers"][header]["schema"]["type"], "boolean",
            "{header} remains an independent boolean"
        );
    }
}

#[test]
fn task_instance_collection_documents_limit_and_independent_headers() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let operation = document
        .pointer("/paths/~1api~1workflows~1instances~1{id}~1tasks/get")
        .expect("Task-instance collection operation");
    let limit = operation["parameters"]
        .as_array()
        .expect("Task-instance collection parameters")
        .iter()
        .find(|parameter| parameter["name"] == "limit")
        .expect("optional limit parameter");

    assert_eq!(limit["in"], "query");
    assert_eq!(limit["required"], false);
    assert_eq!(limit["schema"]["minimum"], 1);
    assert_eq!(limit["schema"]["maximum"], 200);
    for header in ["X-Live-Data-Available", "X-Tickr-Result-Truncated"] {
        assert_eq!(
            operation["responses"]["200"]["headers"][header]["schema"]["type"], "boolean",
            "{header} remains an independent boolean"
        );
    }
}

#[test]
fn register_and_patch_success_schemas_are_closed_and_status_specific() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");

    let response_ref = |path: &str, method: &str, status: &str| {
        document
            .pointer(&format!(
                "/paths/{}/{method}/responses/{status}/content/application~1json/schema/$ref",
                path.replace('~', "~0").replace('/', "~1")
            ))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    };

    assert_eq!(
        response_ref("/api/workflows/register", "post", "200").as_deref(),
        Some("#/components/schemas/RegisterSettledResponse")
    );
    assert_eq!(
        response_ref("/api/workflows/register", "post", "202").as_deref(),
        Some("#/components/schemas/RegisterQueuedResponse")
    );
    assert_eq!(
        response_ref("/api/workflows/instances/{id}/patch", "post", "202").as_deref(),
        Some("#/components/schemas/PatchAcceptedResponse")
    );
    assert_eq!(
        response_ref("/api/workflows/instances/{id}/patch", "post", "409").as_deref(),
        Some("#/components/schemas/PatchRejectedResponse")
    );
    assert_eq!(
        response_ref("/api/patches/{patch_id}", "get", "200").as_deref(),
        Some("#/components/schemas/PatchStatusResponse")
    );

    let schema = |name: &str| {
        document
            .pointer(&format!("/components/schemas/{name}"))
            .unwrap_or_else(|| panic!("missing schema {name}"))
    };
    assert_eq!(
        schema("RegisterSettledStatus")["enum"],
        serde_json::json!(["NoOp", "Refreshed"])
    );
    assert_eq!(
        schema("RegisterQueuedStatus")["enum"],
        serde_json::json!(["Building", "BuildRequeued"])
    );
    assert_eq!(
        schema("PatchAcceptedStatus")["enum"],
        serde_json::json!(["accepted"])
    );
    assert_eq!(
        schema("PatchRejectedStatus")["enum"],
        serde_json::json!(["rejected"])
    );
    assert_eq!(
        schema("PatchLifecycleStatus")["enum"],
        serde_json::json!([
            "Validating",
            "Building",
            "Submitted",
            "Applied",
            "Rejected",
            "BuildFailed"
        ])
    );

    let accepted_required: BTreeSet<_> = schema("PatchAcceptedResponse")["required"]
        .as_array()
        .expect("PatchAcceptedResponse.required")
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    assert_eq!(
        accepted_required,
        BTreeSet::from(["patch_id", "patch_key", "status"])
    );

    let required: BTreeSet<_> = schema("PatchStatusResponse")["required"]
        .as_array()
        .expect("PatchStatusResponse.required")
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    assert_eq!(
        required,
        BTreeSet::from([
            "applied_version",
            "outcome",
            "patch_id",
            "patch_key",
            "reason",
            "status",
            "updated_at",
            "workflow_instance_id",
            "workflow_instance_code",
        ]),
        "nullable Patch status fields are present, not optional"
    );
}

#[test]
fn replay_responses_are_status_specific_and_reverse_links_remain_typed() {
    let document = serde_json::to_value(tickr_api::http::routes::openapi_document())
        .expect("OpenAPI serializes");
    let response_ref = |path: &str, method: &str, status: &str| {
        document
            .pointer(&format!(
                "/paths/{}/{method}/responses/{status}/content/application~1json/schema/$ref",
                path.replace('~', "~0").replace('/', "~1")
            ))
            .and_then(serde_json::Value::as_str)
    };
    assert_eq!(
        response_ref("/api/workflows/instances/{id}/replay", "post", "200"),
        Some("#/components/schemas/ReplayDeduplicatedResponse")
    );
    assert_eq!(
        response_ref("/api/workflows/instances/{id}/replay", "post", "202"),
        Some("#/components/schemas/ReplayAcceptedResponse")
    );
    assert_eq!(
        response_ref("/api/workflows/instances/{id}/replay", "post", "404"),
        Some("#/components/schemas/ReplayVersionUnresolvableResponse")
    );
    assert_eq!(
        document
            .pointer(
                "/paths/~1api~1workflows~1instances~1{id}~1replays/get/responses/200/content/application~1json/schema/items/$ref"
            )
            .and_then(serde_json::Value::as_str),
        Some("#/components/schemas/ReplayRow")
    );

    let schema = |name: &str| {
        document
            .pointer(&format!("/components/schemas/{name}"))
            .unwrap_or_else(|| panic!("{name} schema"))
    };
    assert_eq!(
        schema("ReplayAcceptedStatus")["enum"],
        serde_json::json!(["accepted"])
    );
    assert_eq!(
        schema("ReplayDeduplicatedStatus")["enum"],
        serde_json::json!(["deduplicated"])
    );
    assert_eq!(
        schema("ReplayVersionUnresolvableStatus")["enum"],
        serde_json::json!(["version_unresolvable"])
    );

    let required = |name: &str| {
        schema(name)["required"]
            .as_array()
            .unwrap_or_else(|| panic!("{name}.required"))
            .iter()
            .filter_map(serde_json::Value::as_str)
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        required("ReplayAcceptedResponse"),
        BTreeSet::from([
            "doomed",
            "replay_instance_code",
            "replay_instance_id",
            "status",
        ])
    );
    assert_eq!(
        required("ReplayDeduplicatedResponse"),
        BTreeSet::from(["replay_instance_code", "replay_instance_id", "status"])
    );
    assert_eq!(
        required("ReplayVersionUnresolvableResponse"),
        BTreeSet::from([
            "error",
            "replay_instance_code",
            "replay_instance_id",
            "status",
        ])
    );
}
