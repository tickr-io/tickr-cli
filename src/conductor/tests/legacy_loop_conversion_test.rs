use serde_json::{json, Value};
use tickr_conductor::parser::Parser;
use tickr_proto::workflow as wf;

fn task(name: &str, declares_loop_control: bool) -> Value {
    let mut task = json!({
        "name": name,
        "args": [],
        "nix_expression_path": "x",
        "outputs": []
    });
    if declares_loop_control {
        task.as_object_mut().expect("task object").insert(
            "routing_vars".to_owned(),
            json!([{ "name": "loop_control", "kind": "routing-var", "type": "string" }]),
        );
    }
    task
}

fn ordinary_group(name: &str, tasks: &[&str]) -> Value {
    json!({
        "name": name,
        "args": [],
        "outputs": [],
        "tasks": tasks.iter().map(|name| task(name, false)).collect::<Vec<_>>(),
        "edges": []
    })
}

fn workflow(groups: Vec<Value>) -> String {
    json!({
        "slug": "legacy-loops",
        "name": "legacy-loops",
        "args": [],
        "outputs": [],
        "tasks": groups
    })
    .to_string()
}

fn task_id(definition: &wf::WorkflowDefinition, name: &str) -> String {
    definition
        .tasks
        .iter()
        .find(|task| task.name == name)
        .expect("Task exists")
        .id
        .clone()
}

fn member_name(definition: &wf::WorkflowDefinition, member: &wf::LoopMember) -> String {
    match member.member.as_ref().expect("member discriminant") {
        wf::loop_member::Member::TaskId(id) => definition
            .tasks
            .iter()
            .find(|task| task.id == *id)
            .expect("member Task exists")
            .name
            .clone(),
        wf::loop_member::Member::ChildLoopId(_) => panic!("legacy simple ring cannot nest"),
    }
}

fn assert_no_legacy_runtime_authority(definition: &wf::WorkflowDefinition) {
    assert!(definition.tasks.iter().all(|task| {
        !task.loop_participant
            && task
                .routing_vars
                .iter()
                .all(|variable| variable.name != "loop_control")
    }));
    let graph = definition.task_graph.as_ref().expect("task graph");
    assert!(graph
        .edges
        .iter()
        .all(|edge| edge.kind != wf::EdgeKind::Loop as i32));
    assert!(graph.edges.iter().flat_map(|edge| &edge.gates).all(|gate| {
        !matches!(
            gate.kind.as_ref(),
            Some(wf::gate::Kind::PredicateHolds(predicate))
                if predicate.routing_var == "loop_control"
        )
    }));
}

#[tokio::test]
async fn legacy_loop_conversion_single_task_normalizes_limit_and_preserves_entry() {
    let legacy = json!({
        "name": "review-loop",
        "args": [],
        "outputs": [],
        "tasks": [task("review", true)],
        "edges": [
            { "sources": ["source"], "targets": ["review"], "kind": "data" },
            {
                "sources": ["review"], "targets": ["review"], "kind": "loop",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "continue" }
            },
            {
                "sources": ["review"], "targets": ["publish"], "kind": "data",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "done" }
            }
        ]
    });
    let source = workflow(vec![
        ordinary_group("outside", &["source", "publish"]),
        legacy,
    ]);

    let definition = Parser::parse_workflow_from_json(&source, "default")
        .await
        .expect("valid legacy self-ring converts");
    assert_eq!(definition.loop_regions.len(), 1);
    let region = &definition.loop_regions[0];
    assert_eq!(region.name, "review-loop");
    assert_eq!(region.max_iterations, 10);
    assert_eq!(region.members.len(), 1);
    assert_eq!(member_name(&definition, &region.members[0]), "review");
    assert_eq!(region.entries.len(), 1);
    assert_eq!(region.entries[0].ordinal, 0);
    assert_eq!(
        region.entries[0].from_task_id,
        task_id(&definition, "source")
    );
    assert_eq!(
        member_name(
            &definition,
            region.entries[0].to.as_ref().expect("entry target")
        ),
        "review"
    );
    assert_eq!(
        member_name(
            &definition,
            region.exit_to.as_ref().expect("success target")
        ),
        "publish"
    );
    assert_eq!(
        region.legacy_control_task_id.as_deref(),
        Some(task_id(&definition, "review").as_str())
    );
    assert_no_legacy_runtime_authority(&definition);
}

#[tokio::test]
async fn legacy_loop_conversion_two_task_preserves_ring_order_and_non_head_entry() {
    let legacy = json!({
        "name": "issues-loop",
        "args": [],
        "outputs": [],
        "max_iterations": 6,
        "tasks": [task("inspect", false), task("decide", true)],
        "edges": [
            { "sources": ["source"], "targets": ["decide"], "kind": "data" },
            {
                "sources": ["inspect"], "targets": ["decide"], "kind": "loop",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "continue" }
            },
            {
                "sources": ["decide"], "targets": ["inspect"], "kind": "loop",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "continue" }
            },
            {
                "sources": ["inspect", "decide"], "targets": ["publish"], "kind": "data",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "done" }
            }
        ]
    });
    let source = workflow(vec![
        ordinary_group("outside", &["source", "publish"]),
        legacy,
    ]);

    let definition = Parser::parse_workflow_from_json(&source, "default")
        .await
        .expect("valid two-Task legacy ring converts");
    let region = definition.loop_regions.first().expect("converted region");
    assert_eq!(region.max_iterations, 6);
    assert_eq!(
        region
            .members
            .iter()
            .map(|member| member_name(&definition, member))
            .collect::<Vec<_>>(),
        ["inspect", "decide"]
    );
    assert_eq!(
        member_name(
            &definition,
            region.entries[0].to.as_ref().expect("entry target")
        ),
        "decide"
    );
    assert_eq!(
        region.legacy_control_task_id.as_deref(),
        Some(task_id(&definition, "decide").as_str())
    );
    assert_no_legacy_runtime_authority(&definition);
}

#[tokio::test]
async fn legacy_loop_conversion_rejects_unconvertible_branching_ring_clearly() {
    let legacy = json!({
        "name": "branching-loop",
        "args": [],
        "outputs": [],
        "tasks": [task("a", true), task("b", false)],
        "edges": [
            {
                "sources": ["a"], "targets": ["a"], "kind": "loop",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "continue" }
            },
            {
                "sources": ["a"], "targets": ["b"], "kind": "loop",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "continue" }
            },
            {
                "sources": ["b"], "targets": ["a"], "kind": "loop",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "continue" }
            },
            {
                "sources": ["a", "b"], "targets": ["End"], "kind": "data",
                "gate": { "kind": "predicate-gate", "routing_var": "loop_control", "op": "Eq", "value": "done" }
            }
        ]
    });
    let source = workflow(vec![legacy]);

    let error = Parser::parse_workflow_from_json(&source, "default")
        .await
        .expect_err("branching ring is not convertible");
    let message = error.to_string();
    assert!(message.contains("legacy Loop `branching-loop` cannot convert"));
    assert!(message.contains("more than one Loop successor"));
}
