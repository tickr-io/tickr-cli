use serde_json::json;
use tickr_conductor::parser::Parser;

fn workflow(task: serde_json::Value) -> String {
    json!({
        "slug": "legacy-loops",
        "name": "legacy-loops",
        "args": [],
        "outputs": [],
        "tasks": [{
            "name": "group",
            "args": [],
            "outputs": [],
            "tasks": [task],
            "edges": []
        }]
    })
    .to_string()
}

fn ordinary_task() -> serde_json::Value {
    json!({
        "name": "poll",
        "args": [],
        "nix_expression_path": "x",
        "outputs": []
    })
}

#[tokio::test]
async fn legacy_loop_edge_kind_is_rejected() {
    let source = json!({
        "slug": "legacy-loop-edge",
        "name": "legacy-loop-edge",
        "args": [],
        "outputs": [],
        "tasks": [{
            "name": "group",
            "args": [],
            "outputs": [],
            "tasks": [{
                "name": "poll",
                "args": [],
                "nix_expression_path": "x",
                "outputs": []
            }],
            "edges": [{
                "sources": ["poll"],
                "targets": ["poll"],
                "kind": "loop"
            }]
        }]
    })
    .to_string();

    let error = Parser::parse_workflow_from_json(&source, "default")
        .await
        .expect_err("kind = loop must not retain scheduler authority");
    assert!(error.to_string().contains("kind = loop"), "{error}");
}

#[tokio::test]
async fn legacy_loop_control_declaration_is_rejected() {
    let source = workflow(json!({
        "name": "poll",
        "args": [],
        "nix_expression_path": "x",
        "outputs": [],
        "routing_vars": [{
            "name": "loop_control",
            "kind": "routing-var",
            "type": "string"
        }]
    }));

    let error = Parser::parse_workflow_from_json(&source, "default")
        .await
        .expect_err("loop_control must not retain scheduler authority");
    assert!(error.to_string().contains("loop_control"));
}

#[tokio::test]
async fn retired_loop_fields_are_rejected_by_rust_validation() {
    for field in ["task", "entryFrom", "producer", "exitFrom"] {
        let mut source: serde_json::Value =
            serde_json::from_str(&workflow(ordinary_task())).expect("fixture JSON");
        source["tasks"][0]
            .as_object_mut()
            .expect("task group")
            .insert(field.to_owned(), json!("poll"));
        let error = Parser::parse_workflow_from_json(&source.to_string(), "default")
            .await
            .expect_err("retired Loop field must reject");
        assert!(
            error.to_string().contains(field),
            "`{field}` diagnostic: {error}"
        );
    }

    let mut task = ordinary_task();
    task.as_object_mut()
        .expect("Task")
        .insert("loop_participant".to_owned(), json!(true));
    let error = Parser::parse_workflow_from_json(&workflow(task), "default")
        .await
        .expect_err("loop_participant must reject");
    assert!(error.to_string().contains("loop_participant"), "{error}");
}
