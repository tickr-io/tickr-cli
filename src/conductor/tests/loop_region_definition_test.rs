use std::collections::HashMap;

use serde_json::{json, Value};
use tickr_conductor::parser::Parser;
use tickr_proto::workflow as wf;

fn task(name: &str) -> Value {
    json!({
        "name": name,
        "args": [],
        "nix_expression_path": "x",
        "outputs": []
    })
}

fn ordinary_group(name: &str, tasks: &[&str]) -> Value {
    json!({
        "name": name,
        "args": [],
        "outputs": [],
        "tasks": tasks.iter().map(|name| task(name)).collect::<Vec<_>>(),
        "edges": []
    })
}

fn task_member(name: &str) -> Value {
    json!({ "kind": "task", "task": name })
}

fn loop_member(region: Value) -> Value {
    json!({ "kind": "loop", "region": region })
}

fn region(
    name: &str,
    leaf_tasks: &[&str],
    members: Vec<Value>,
    entries: &[(&str, &str)],
    max_iterations: Option<i64>,
    exit_to: Option<&str>,
    exhausted_to: Option<&str>,
) -> Value {
    let entry_values = if entries.is_empty() {
        members
            .first()
            .and_then(|member| {
                member
                    .get("task")
                    .or_else(|| member.get("region").and_then(|region| region.get("name")))
            })
            .map(|target| {
                vec![json!({
                    "source": { "kind": "workflow-start" },
                    "to": target,
                    "ordinal": 0,
                })]
            })
            .unwrap_or_default()
    } else {
        entries
            .iter()
            .enumerate()
            .map(|(ordinal, (from, to))| {
                let source = match *from {
                    "$start" => json!({ "kind": "workflow-start" }),
                    "$parent" => json!({ "kind": "parent-selection" }),
                    task => json!({ "kind": "task", "task": task }),
                };
                json!({ "source": source, "to": to, "ordinal": ordinal })
            })
            .collect::<Vec<_>>()
    };
    let mut value = json!({
        "kind": "loop-region",
        "name": name,
        "args": [],
        "outputs": [],
        "tasks": leaf_tasks.iter().map(|name| task(name)).collect::<Vec<_>>(),
        "edges": [],
        "loop_members": members,
        "entries": entry_values,
    });
    let object = value.as_object_mut().expect("region object");
    if let Some(max_iterations) = max_iterations {
        object.insert("max_iterations".to_string(), json!(max_iterations));
    }
    if let Some(exit_to) = exit_to {
        object.insert("exit_to".to_string(), json!(exit_to));
    }
    if let Some(exhausted_to) = exhausted_to {
        object.insert("exhausted_to".to_string(), json!(exhausted_to));
    }
    value
}

fn workflow(groups: Vec<Value>, external_tasks: &[&str]) -> String {
    let mut tasks = Vec::with_capacity(groups.len() + usize::from(!external_tasks.is_empty()));
    if !external_tasks.is_empty() {
        tasks.push(ordinary_group("external", external_tasks));
    }
    tasks.extend(groups);
    json!({
        "slug": "loop-regions",
        "name": "loop-regions",
        "args": [],
        "outputs": [],
        "tasks": tasks,
    })
    .to_string()
}

fn canonical_workflow() -> String {
    let depth4 = region(
        "depth-4",
        &["depth_4_task"],
        vec![task_member("depth_4_task")],
        &[("depth_3_task", "depth_4_task")],
        Some(4),
        None,
        None,
    );
    let depth3 = region(
        "depth-3",
        &["depth_3_task", "depth_4_task"],
        vec![task_member("depth_3_task"), loop_member(depth4)],
        &[("inner_task", "depth_3_task")],
        Some(3),
        None,
        None,
    );
    let inner = region(
        "inner",
        &["inner_task", "depth_3_task", "depth_4_task"],
        vec![task_member("inner_task"), loop_member(depth3)],
        &[("outer_head", "inner_task")],
        Some(2),
        Some("outer_after"),
        Some("outer_after"),
    );
    let outer = region(
        "outer",
        &[
            "outer_head",
            "inner_task",
            "depth_3_task",
            "depth_4_task",
            "outer_after",
        ],
        vec![
            task_member("outer_head"),
            loop_member(inner),
            task_member("outer_after"),
        ],
        &[("source_a", "outer_head")],
        Some(8),
        Some("publish_a"),
        None,
    );
    let other = region(
        "other",
        &["other_first", "other_second"],
        vec![task_member("other_first"), task_member("other_second")],
        &[("source_b", "other_first")],
        Some(6),
        Some("publish_b"),
        None,
    );
    workflow(
        vec![outer, other],
        &["source_a", "source_b", "publish_a", "publish_b"],
    )
}

fn task_by_id<'a>(definition: &'a wf::WorkflowDefinition, id: &str) -> &'a wf::TaskDefinition {
    definition
        .tasks
        .iter()
        .find(|task| task.id == id)
        .expect("Task id resolves")
}

fn region_by_id<'a>(
    definition: &'a wf::WorkflowDefinition,
    id: &str,
) -> &'a wf::LoopRegionDefinition {
    definition
        .loop_regions
        .iter()
        .find(|region| region.loop_id == id)
        .expect("Loop id resolves")
}

fn member_name(definition: &wf::WorkflowDefinition, member: &wf::LoopMember) -> String {
    match member.member.as_ref().expect("member discriminant") {
        wf::loop_member::Member::TaskId(id) => task_by_id(definition, id).name.clone(),
        wf::loop_member::Member::ChildLoopId(id) => region_by_id(definition, id).name.clone(),
    }
}

#[tokio::test]
async fn disjoint_depth_four_regions_lower_deterministically() {
    let json = canonical_workflow();
    let first = Parser::parse_workflow_from_json(&json, "default")
        .await
        .expect("canonical regions parse");
    let second = Parser::parse_workflow_from_json(&json, "default")
        .await
        .expect("same source reparses");

    let identities: Vec<_> = first
        .loop_regions
        .iter()
        .map(|region| (region.name.clone(), region.loop_id.clone()))
        .collect();
    let reparsed_identities: Vec<_> = second
        .loop_regions
        .iter()
        .map(|region| (region.name.clone(), region.loop_id.clone()))
        .collect();
    assert_eq!(identities, reparsed_identities);
    assert_eq!(
        first
            .loop_regions
            .iter()
            .map(|region| region.name.as_str())
            .collect::<Vec<_>>(),
        vec!["outer", "inner", "depth-3", "depth-4", "other"]
    );

    let by_name: HashMap<_, _> = first
        .loop_regions
        .iter()
        .map(|region| (region.name.as_str(), region))
        .collect();
    let outer = by_name["outer"];
    let inner = by_name["inner"];
    let depth3 = by_name["depth-3"];
    let depth4 = by_name["depth-4"];
    let other = by_name["other"];
    assert!(outer.parent_loop_id.is_none());
    assert_eq!(
        inner.parent_loop_id.as_deref(),
        Some(outer.loop_id.as_str())
    );
    assert_eq!(
        depth3.parent_loop_id.as_deref(),
        Some(inner.loop_id.as_str())
    );
    assert_eq!(
        depth4.parent_loop_id.as_deref(),
        Some(depth3.loop_id.as_str())
    );
    assert!(other.parent_loop_id.is_none());
    assert_eq!(other.max_iterations, 6);
    assert_eq!(
        outer
            .members
            .iter()
            .map(|member| member_name(&first, member))
            .collect::<Vec<_>>(),
        vec!["outer_head", "inner", "outer_after"]
    );
    assert_eq!(outer.entries.len(), 1);
    assert_eq!(outer.entries[0].ordinal, 0);
    assert!(matches!(
        outer.entries[0]
            .source
            .as_ref()
            .and_then(|source| source.source.as_ref()),
        Some(wf::loop_entry_source::Source::TaskId(id))
            if task_by_id(&first, id).name == "source_a"
    ));
    assert_eq!(
        member_name(&first, outer.entries[0].to.as_ref().expect("entry target")),
        "outer_head"
    );

    for (task_name, owner_name) in [
        ("outer_head", "outer"),
        ("inner_task", "inner"),
        ("depth_3_task", "depth-3"),
        ("depth_4_task", "depth-4"),
        ("other_first", "other"),
    ] {
        let task = first
            .tasks
            .iter()
            .find(|task| task.name == task_name)
            .expect("Task present");
        assert_eq!(
            task.direct_loop_id.as_deref(),
            Some(by_name[owner_name].loop_id.as_str())
        );
    }

    let graph = first.task_graph.as_ref().expect("definition graph");
    assert!(graph
        .edges
        .iter()
        .all(|edge| edge.kind != wf::EdgeKind::Loop as i32));
    assert!(graph.edges.iter().flat_map(|edge| &edge.gates).all(|gate| {
        !matches!(
            &gate.kind,
            Some(wf::gate::Kind::PredicateHolds(predicate))
                if predicate.routing_var == "loop_control"
        )
    }));
    assert!(first.tasks.iter().all(|task| {
        task.routing_vars
            .iter()
            .all(|variable| variable.name != "loop_control")
    }));
}

#[tokio::test]
async fn two_disjoint_loop_definition_registers_through_internal_seam() {
    let review = region(
        "review-loop",
        &["review", "repair"],
        vec![task_member("review"), task_member("repair")],
        &[("draft", "review")],
        Some(4),
        Some("publish_review"),
        None,
    );
    let issues = region(
        "issues-loop",
        &["inspect_issues", "repair_issues"],
        vec![task_member("inspect_issues"), task_member("repair_issues")],
        &[("plan", "inspect_issues")],
        Some(3),
        Some("publish_issues"),
        None,
    );
    let definition = Parser::parse_workflow_from_json(
        &workflow(
            vec![review, issues],
            &["draft", "plan", "publish_review", "publish_issues"],
        ),
        "default",
    )
    .await
    .expect("two canonical Loop regions parse through the admitted definition seam");

    assert_eq!(definition.loop_regions.len(), 2);
    let review = definition
        .loop_regions
        .iter()
        .find(|region| region.name == "review-loop")
        .expect("review Loop region");
    let issues = definition
        .loop_regions
        .iter()
        .find(|region| region.name == "issues-loop")
        .expect("issues Loop region");
    assert_ne!(review.loop_id, issues.loop_id);
    assert!(review.parent_loop_id.is_none());
    assert!(issues.parent_loop_id.is_none());
    assert_eq!(
        review
            .members
            .iter()
            .map(|member| member_name(&definition, member))
            .collect::<Vec<_>>(),
        ["review", "repair"]
    );
    assert_eq!(
        issues
            .members
            .iter()
            .map(|member| member_name(&definition, member))
            .collect::<Vec<_>>(),
        ["inspect_issues", "repair_issues"]
    );

    for (task_name, owner) in [
        ("review", review),
        ("repair", review),
        ("inspect_issues", issues),
        ("repair_issues", issues),
    ] {
        let task = definition
            .tasks
            .iter()
            .find(|task| task.name == task_name)
            .expect("direct Loop Task");
        assert_eq!(task.direct_loop_id.as_deref(), Some(owner.loop_id.as_str()));
        assert!(task
            .routing_vars
            .iter()
            .all(|variable| variable.name != "loop_control"));
    }
    let graph = definition.task_graph.as_ref().expect("definition graph");
    assert!(graph
        .edges
        .iter()
        .all(|edge| edge.kind != wf::EdgeKind::Loop as i32));
    let boundaries = graph
        .edges
        .iter()
        .filter(|edge| edge.kind == wf::EdgeKind::LoopBoundary as i32)
        .collect::<Vec<_>>();
    assert_eq!(boundaries.len(), 4);
    assert!(boundaries.iter().all(|edge| {
        edge.gates.is_empty()
            && edge.loop_boundary.as_ref().is_some_and(|boundary| {
                matches!(
                    wf::LoopBoundaryKind::try_from(boundary.kind),
                    Ok(wf::LoopBoundaryKind::Entry | wf::LoopBoundaryKind::Succeeded)
                )
            })
    }));
    tickr_conductor::definition_graph::validate_loop_boundary_authority(&definition)
        .expect("every authored boundary has exact HyperEdge authority");
    assert!(tickr_conductor::definition_graph::structural_reachability_gap(&definition).is_empty());
    assert!(graph.edges.iter().flat_map(|edge| &edge.gates).all(|gate| {
        !matches!(
            &gate.kind,
            Some(wf::gate::Kind::PredicateHolds(predicate))
                if predicate.routing_var == "loop_control"
        )
    }));
}

fn nested_chain(depth: usize, max_depth: usize) -> (Value, Vec<String>) {
    let name = format!("level-{depth}");
    let source = if depth == 1 { "$start" } else { "$parent" };
    if depth == max_depth {
        let task_name = format!("task_{depth}");
        return (
            region(
                &name,
                &[&task_name],
                vec![task_member(&task_name)],
                &[(source, task_name.as_str())],
                Some(1),
                None,
                None,
            ),
            vec![task_name],
        );
    }
    let (child, tasks) = nested_chain(depth + 1, max_depth);
    let child_name = child["name"]
        .as_str()
        .expect("child region name")
        .to_owned();
    let refs: Vec<_> = tasks.iter().map(String::as_str).collect();
    (
        region(
            &name,
            &refs,
            vec![loop_member(child)],
            &[(source, child_name.as_str())],
            Some(1),
            None,
            None,
        ),
        tasks,
    )
}

async fn rejection(json: String, expected: &str) {
    let error = Parser::parse_workflow_from_json(&json, "default")
        .await
        .expect_err("invalid Loop-region definition must reject");
    assert!(
        error.to_string().contains(expected),
        "expected `{expected}` in diagnostic: {error}"
    );
}

#[tokio::test]
async fn invalid_region_structures_report_targeted_diagnostics() {
    let (depth_five, _) = nested_chain(1, 5);
    rejection(
        workflow(vec![depth_five], &[]),
        "nesting depth exceeds 4: level-1 > level-2 > level-3 > level-4 > level-5",
    )
    .await;

    let duplicate_name_a = region(
        "duplicate",
        &["a"],
        vec![task_member("a")],
        &[],
        Some(1),
        None,
        None,
    );
    let duplicate_name_b = region(
        "duplicate",
        &["b"],
        vec![task_member("b")],
        &[],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![duplicate_name_a, duplicate_name_b], &[]),
        "duplicate Loop region name",
    )
    .await;

    let duplicate_owner = region(
        "duplicate-owner",
        &["owned"],
        vec![task_member("owned"), task_member("owned")],
        &[],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![duplicate_owner], &[]),
        "duplicate direct ownership",
    )
    .await;

    let overlap_a = region(
        "overlap-a",
        &["shared"],
        vec![task_member("shared")],
        &[],
        Some(1),
        None,
        None,
    );
    let overlap_b = region(
        "overlap-b",
        &["shared"],
        vec![task_member("shared")],
        &[],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![overlap_a, overlap_b], &[]),
        "partially overlapping Loop regions",
    )
    .await;

    let shared_child = region(
        "shared-child",
        &["child_task"],
        vec![task_member("child_task")],
        &[("$parent", "child_task")],
        Some(1),
        None,
        None,
    );
    let parent_a = region(
        "parent-a",
        &["child_task"],
        vec![loop_member(shared_child.clone())],
        &[],
        Some(1),
        None,
        None,
    );
    let parent_b = region(
        "parent-b",
        &["child_task"],
        vec![loop_member(shared_child)],
        &[],
        Some(1),
        None,
        None,
    );
    rejection(workflow(vec![parent_a, parent_b], &[]), "multiple parents").await;

    let empty = region("empty", &[], vec![], &[], Some(1), None, None);
    rejection(workflow(vec![empty], &[]), "at least one direct member").await;

    for limit in [0, -1] {
        let invalid_limit = region(
            "invalid-limit",
            &["limited"],
            vec![task_member("limited")],
            &[],
            Some(limit),
            None,
            None,
        );
        rejection(workflow(vec![invalid_limit], &[]), "must be positive").await;
    }

    let mut missing_entries = region(
        "missing-entries",
        &["member"],
        vec![task_member("member")],
        &[],
        Some(1),
        None,
        None,
    );
    missing_entries
        .as_object_mut()
        .expect("region")
        .remove("entries");
    rejection(
        workflow(vec![missing_entries], &[]),
        "requires at least one typed entry",
    )
    .await;

    let mut missing_limit = region(
        "missing-limit",
        &["member"],
        vec![task_member("member")],
        &[],
        Some(1),
        None,
        None,
    );
    missing_limit
        .as_object_mut()
        .expect("region")
        .remove("max_iterations");
    rejection(
        workflow(vec![missing_limit], &[]),
        "requires explicit maxIterations",
    )
    .await;

    let invalid_entry_target = region(
        "invalid-entry-target",
        &["inside"],
        vec![task_member("inside")],
        &[("source", "outside")],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![invalid_entry_target], &["source"]),
        "entry target `outside` is not a direct member",
    )
    .await;

    let invalid_entry_source = region(
        "invalid-entry-source",
        &["inside"],
        vec![task_member("inside")],
        &[("inside", "inside")],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![invalid_entry_source], &[]),
        "entry source `inside` must be outside",
    )
    .await;

    let self_child = region(
        "self-child",
        &["child_task"],
        vec![task_member("child_task")],
        &[("$parent", "child_task")],
        Some(1),
        Some("self-child"),
        None,
    );
    let self_parent = region(
        "self-parent",
        &["child_task", "parent_task"],
        vec![loop_member(self_child), task_member("parent_task")],
        &[],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![self_parent], &[]),
        "explicit exitTo destination cannot target itself",
    )
    .await;

    let scoped_child = region(
        "scoped-child",
        &["scoped_task"],
        vec![task_member("scoped_task")],
        &[("$parent", "scoped_task")],
        Some(1),
        Some("external_destination"),
        None,
    );
    let scoped_parent = region(
        "scoped-parent",
        &["scoped_task", "parent_task"],
        vec![loop_member(scoped_child), task_member("parent_task")],
        &[],
        Some(1),
        None,
        None,
    );
    rejection(
        workflow(vec![scoped_parent], &["external_destination"]),
        "must be a different direct member of its immediate parent",
    )
    .await;
}

#[tokio::test]
async fn ordinary_routing_variable_single_producer_validation_is_unchanged() {
    let routing_task = |name: &str| {
        json!({
            "name": name,
            "args": [],
            "nix_expression_path": "x",
            "outputs": [],
            "routing_vars": [{
                "name": "shared",
                "kind": "routing-var",
                "type": "string"
            }]
        })
    };
    let json = json!({
        "slug": "ordinary-routing",
        "name": "ordinary-routing",
        "args": [],
        "outputs": [],
        "tasks": [{
            "name": "ordinary",
            "args": [],
            "outputs": [],
            "tasks": [routing_task("one"), routing_task("two")],
            "edges": []
        }]
    })
    .to_string();
    rejection(json, "single-producer").await;
}
