//! Parity corpus for the published archived-detail conversion.
//!
//! Two serialized union projections exercise different valid archive shapes.
//! Both must produce the same complete snapshot the API returns for detail reads.

use tickr_proto::codec::archive::{
    archive_projection_from_json, archived_instance_from_json, archived_instance_from_projection,
    snapshot_from_archived,
};

const TERMINAL_UNION: &str =
    include_str!("../../conductor/tests/fixtures/terminal_union_instance.json");
const SECONDARY_UNION: &str =
    include_str!("../../conductor/tests/fixtures/secondary_union_instance.json");

#[test]
fn terminal_archive_projection_preserves_authored_task_json_sequence() {
    let stored: serde_json::Value =
        serde_json::from_str(TERMINAL_UNION).expect("union fixture parses");
    let mut union = archive_projection_from_json(stored).expect("union fixture decodes");
    let runnable = union
        .runnable
        .as_mut()
        .expect("archive union carries runnable data");
    let task_template = runnable
        .tasks
        .first()
        .cloned()
        .expect("fixture carries a task");
    let node_template = runnable
        .graph
        .as_ref()
        .expect("fixture carries a graph")
        .nodes
        .iter()
        .find(|node| node.id == task_template.id)
        .cloned()
        .expect("fixture graph carries its task");
    let authored = [
        ("ffffffff-ffff-4fff-8fff-ffffffffffff", "zeta"),
        ("00000000-0000-4000-8000-000000000000", "alpha"),
        ("88888888-8888-4888-8888-888888888888", "middle"),
    ];

    runnable.tasks = authored
        .iter()
        .map(|(id, name)| {
            let mut task = task_template.clone();
            task.id = (*id).to_string();
            task.name = (*name).to_string();
            task
        })
        .collect();
    let graph = runnable.graph.as_mut().expect("fixture carries a graph");
    graph.nodes.retain(|node| node.id != task_template.id);
    graph.nodes.extend(authored.iter().map(|(id, _)| {
        let mut node = node_template.clone();
        node.id = (*id).to_string();
        node
    }));

    let archived = archived_instance_from_projection(&union).expect("archive projection renders");
    let snapshot = snapshot_from_archived(archived, "archived");
    let json = serde_json::to_value(snapshot).expect("snapshot serializes");
    let tasks = json["tasks"].as_array().expect("tasks remain a JSON array");

    assert_eq!(
        tasks
            .iter()
            .map(|task| task["name"].as_str().expect("task name"))
            .collect::<Vec<_>>(),
        ["zeta", "alpha", "middle"],
    );
    assert_eq!(
        tasks
            .iter()
            .map(|task| task["id"].as_str().expect("task id"))
            .collect::<Vec<_>>(),
        authored.map(|(id, _)| id),
    );
}
fn assert_detail_corpus(blob: &str) {
    let stored: serde_json::Value = serde_json::from_str(blob).expect("union fixture parses");
    let union = archive_projection_from_json(stored.clone()).expect("union fixture decodes");
    let archived = archived_instance_from_json(stored).expect("archived detail renders");
    let snapshot = snapshot_from_archived(archived, "archived");
    let json = serde_json::to_value(&snapshot).expect("snapshot serializes");

    // The complete response contract stays present: identity/lifecycle,
    // task definitions and attempts, graph/gates, routing, and patch history.
    for field in [
        "id",
        "workflow_instance_code",
        "workflow_id",
        "name",
        "workflow_name",
        "workflow_version",
        "state",
        "scheduled_at",
        "triggered_at",
        "started_at",
        "completed_at",
        "transitions",
        "triggered_by",
        "tags",
        "storage",
        "task_count",
        "completed_tasks",
        "tasks",
        "task_instances",
        "graph",
        "routing_variables",
        "version",
        "applied_patches",
        "version_snapshots",
        "version_closures",
        "lifetime_evidence_availability",
    ] {
        assert!(
            json.get(field).is_some(),
            "detail response retains `{field}`"
        );
    }
    assert_eq!(json["storage"], "archived");
    assert_eq!(json["id"], union.id);
    assert_eq!(
        json["workflow_instance_code"],
        format!(
            "WI-{}",
            tickr_proto::operator_code(&uuid::Uuid::parse_str(&union.id).unwrap())
        )
    );
    assert_eq!(json["workflow_id"], union.workflow_id);
    assert_eq!(json["workflow_name"], union.workflow_name);
    assert_eq!(json["workflow_version"], union.workflow_version);
    assert_eq!(json["state"], union.state);
    assert_eq!(
        json["transitions"],
        serde_json::to_value(&union.transitions).unwrap()
    );
    assert_eq!(json["tags"], serde_json::to_value(&union.tags).unwrap());
    assert_eq!(
        json["routing_variables"],
        serde_json::to_value(&union.routing_variables).unwrap()
    );
    assert_eq!(
        json["applied_patches"],
        serde_json::to_value(&union.applied_patches).unwrap()
    );
    let mut task_instances_without_codes = json["task_instances"].clone();
    for task in task_instances_without_codes
        .as_array_mut()
        .expect("task instances array")
    {
        let task = task.as_object_mut().expect("task instance object");
        let id = uuid::Uuid::parse_str(task["id"].as_str().expect("task instance id")).unwrap();
        assert_eq!(
            task.remove("task_instance_code"),
            Some(serde_json::json!(format!(
                "TI-{}",
                tickr_proto::operator_code(&id)
            )))
        );
    }
    assert_eq!(
        task_instances_without_codes,
        serde_json::to_value(&union.task_instances).unwrap()
    );
    assert_eq!(
        json["version_snapshots"].as_object().unwrap().len(),
        union.graph_snapshots.len()
    );
    assert!(json["version_closures"].as_object().unwrap().is_empty());
    assert_eq!(
        json["lifetime_evidence_availability"], "not_retained",
        "legacy archive fixtures never substitute latest state"
    );

    // The embedded runnable section remains available for replay while also
    // furnishing the graph and task definitions consumed by detail rendering.
    let runnable = union.runnable.expect("archive union carries runnable data");
    assert_eq!(
        json["tasks"].as_array().unwrap().len(),
        runnable.tasks.len()
    );
    let graph = json["graph"].as_object().expect("detail graph is present");
    let runnable_graph = runnable.graph.expect("runnable graph is present");
    assert_eq!(graph["start"], runnable_graph.start);
    assert_eq!(graph["end"], runnable_graph.end);
    assert_eq!(
        graph["nodes"].as_array().unwrap().len(),
        runnable_graph.nodes.len()
    );
    assert_eq!(
        graph["edges"].as_array().unwrap().len(),
        runnable_graph.edges.len()
    );
}

#[test]
fn terminal_union_preserves_the_archived_detail_response_corpus() {
    assert_detail_corpus(TERMINAL_UNION);
}

#[test]
fn secondary_union_uses_the_same_archived_detail_conversion() {
    assert_detail_corpus(SECONDARY_UNION);
}
