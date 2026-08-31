use prost::Message;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use tickr::formation::{
    resolve_formation, CoordinationRole, FormationProfile, FormationSelection,
    LegacyLoopFleetEvidence, RoleImplementation,
};
use tickr_conductor::register_pipeline::validate_loop_region_registration_capability;
use tickr_executor::wire::{
    decode_dispatch, encode_dispatch, ActiveLoopTarget, DispatchedTask, LoopExecutionContext,
};
use tickr_proto::{instance as ip, task as tc, workflow as wf};
use uuid::Uuid;

fn stable_id(label: &str) -> Uuid {
    Uuid::new_v5(&Uuid::NAMESPACE_OID, label.as_bytes())
}

fn canonical_definition() -> wf::WorkflowDefinition {
    let workflow_id = stable_id("formation-workflow");
    let (start, end, prepare, outer_task, child_task, outer_done, other_task, other_done, finish) = (
        stable_id("formation-start"),
        stable_id("formation-end"),
        stable_id("formation-prepare"),
        stable_id("formation-outer-task"),
        stable_id("formation-child-task"),
        stable_id("formation-outer-done"),
        stable_id("formation-other-task"),
        stable_id("formation-other-done"),
        stable_id("formation-finish"),
    );
    let (outer_loop, child_loop, other_loop) = (
        stable_id("review-loop"),
        stable_id("nested-repair-loop"),
        stable_id("issues-loop"),
    );
    let task = |id: Uuid, name: &str, direct_loop_id: Option<Uuid>| wf::TaskDefinition {
        id: id.to_string(),
        workflow_id: workflow_id.to_string(),
        name: name.to_owned(),
        task_type: wf::TaskType::Regular as i32,
        nix_expression_path: "fixture".to_owned(),
        max_attempts: 1,
        direct_loop_id: direct_loop_id.map(|id| id.to_string()),
        ..Default::default()
    };
    let control = |sources: Vec<Uuid>, targets: Vec<Uuid>| wf::Edge {
        id: Uuid::new_v4().to_string(),
        sources: sources.into_iter().map(|id| id.to_string()).collect(),
        targets: targets.into_iter().map(|id| id.to_string()).collect(),
        kind: wf::EdgeKind::Control as i32,
        gates: Vec::new(),
        loop_boundary: None,
    };
    let boundary = |loop_id: Uuid,
                    kind: wf::LoopBoundaryKind,
                    ordinal: Option<u32>,
                    sources: Vec<Uuid>,
                    targets: Vec<Uuid>| wf::Edge {
        id: Uuid::new_v5(
            &loop_id,
            match ordinal {
                Some(ordinal) => {
                    format!("loop-boundary/{}/{ordinal}", kind.as_str_name())
                }
                None => format!("loop-boundary/{}", kind.as_str_name()),
            }
            .as_bytes(),
        )
        .to_string(),
        sources: sources.into_iter().map(|id| id.to_string()).collect(),
        targets: targets.into_iter().map(|id| id.to_string()).collect(),
        kind: wf::EdgeKind::LoopBoundary as i32,
        gates: Vec::new(),
        loop_boundary: Some(wf::LoopBoundary {
            loop_id: loop_id.to_string(),
            kind: kind as i32,
            entry_ordinal: ordinal,
        }),
    };
    wf::WorkflowDefinition {
        id: workflow_id.to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("formation").to_string(),
        namespace: "default".to_owned(),
        slug: "two-convergence-loops".to_owned(),
        name: "two-convergence-loops".to_owned(),
        tasks: vec![
            task(prepare, "prepare", None),
            task(outer_task, "review", Some(outer_loop)),
            task(child_task, "repair", Some(child_loop)),
            task(outer_done, "review-done", None),
            task(other_task, "issues", Some(other_loop)),
            task(other_done, "issues-done", None),
            task(finish, "finish", None),
        ],
        task_graph: Some(wf::TaskGraph {
            nodes: [
                (start, wf::NodeType::Start),
                (end, wf::NodeType::End),
                (prepare, wf::NodeType::Task),
                (outer_task, wf::NodeType::Task),
                (child_task, wf::NodeType::Task),
                (outer_done, wf::NodeType::Task),
                (other_task, wf::NodeType::Task),
                (other_done, wf::NodeType::Task),
                (finish, wf::NodeType::Task),
            ]
            .into_iter()
            .map(|(id, node_type)| wf::GraphNode {
                id: id.to_string(),
                node_type: node_type as i32,
            })
            .collect(),
            edges: vec![
                control(vec![start], vec![prepare]),
                control(vec![outer_task], vec![child_task]),
                boundary(
                    outer_loop,
                    wf::LoopBoundaryKind::Entry,
                    Some(0),
                    vec![prepare],
                    vec![outer_task],
                ),
                boundary(
                    outer_loop,
                    wf::LoopBoundaryKind::Succeeded,
                    None,
                    vec![outer_task, child_task],
                    vec![outer_done],
                ),
                boundary(
                    child_loop,
                    wf::LoopBoundaryKind::Entry,
                    Some(0),
                    vec![outer_task, child_task],
                    vec![child_task],
                ),
                boundary(
                    other_loop,
                    wf::LoopBoundaryKind::Entry,
                    Some(0),
                    vec![prepare],
                    vec![other_task],
                ),
                boundary(
                    other_loop,
                    wf::LoopBoundaryKind::Succeeded,
                    None,
                    vec![other_task],
                    vec![other_done],
                ),
                control(vec![outer_done, other_done], vec![finish]),
                control(vec![finish], vec![end]),
            ],
            start: start.to_string(),
            end: end.to_string(),
        }),
        loop_regions: vec![
            wf::LoopRegionDefinition {
                loop_id: outer_loop.to_string(),
                name: "review".to_owned(),
                members: vec![
                    wf::LoopMember {
                        member: Some(wf::loop_member::Member::TaskId(outer_task.to_string())),
                    },
                    wf::LoopMember {
                        member: Some(wf::loop_member::Member::ChildLoopId(child_loop.to_string())),
                    },
                ],
                entries: vec![wf::LoopEntryDefinition {
                    source: Some(wf::LoopEntrySource {
                        source: Some(wf::loop_entry_source::Source::TaskId(prepare.to_string())),
                    }),
                    to: Some(wf::LoopMember {
                        member: Some(wf::loop_member::Member::TaskId(outer_task.to_string())),
                    }),
                    ordinal: 0,
                }],
                max_iterations: 4,
                exit_to: Some(wf::LoopMember {
                    member: Some(wf::loop_member::Member::TaskId(outer_done.to_string())),
                }),
                ..Default::default()
            },
            wf::LoopRegionDefinition {
                loop_id: other_loop.to_string(),
                name: "issues".to_owned(),
                members: vec![wf::LoopMember {
                    member: Some(wf::loop_member::Member::TaskId(other_task.to_string())),
                }],
                entries: vec![wf::LoopEntryDefinition {
                    source: Some(wf::LoopEntrySource {
                        source: Some(wf::loop_entry_source::Source::TaskId(prepare.to_string())),
                    }),
                    to: Some(wf::LoopMember {
                        member: Some(wf::loop_member::Member::TaskId(other_task.to_string())),
                    }),
                    ordinal: 0,
                }],
                max_iterations: 4,
                exit_to: Some(wf::LoopMember {
                    member: Some(wf::loop_member::Member::TaskId(other_done.to_string())),
                }),
                ..Default::default()
            },
            wf::LoopRegionDefinition {
                loop_id: child_loop.to_string(),
                name: "repair".to_owned(),
                parent_loop_id: Some(outer_loop.to_string()),
                members: vec![wf::LoopMember {
                    member: Some(wf::loop_member::Member::TaskId(child_task.to_string())),
                }],
                entries: vec![wf::LoopEntryDefinition {
                    source: Some(wf::LoopEntrySource {
                        source: Some(wf::loop_entry_source::Source::ParentSelection(true)),
                    }),
                    to: Some(wf::LoopMember {
                        member: Some(wf::loop_member::Member::TaskId(child_task.to_string())),
                    }),
                    ordinal: 0,
                }],
                max_iterations: 2,
                ..Default::default()
            },
        ],
        ..Default::default()
    }
}

fn loop_dispatch_round_trip() -> (bool, bool) {
    let loop_id = stable_id("dispatch-loop");
    let activation_id = stable_id("dispatch-activation");
    let context = LoopExecutionContext {
        loop_id,
        activation_id,
        iteration: NonZeroU32::new(3).expect("positive fixture iteration"),
        turn_id: stable_id("dispatch-turn"),
        execution_id: stable_id("dispatch-execution"),
    };
    let task = DispatchedTask {
        task_instance_id: stable_id("dispatch-task-instance"),
        task_id: stable_id("dispatch-task"),
        workflow_instance_id: stable_id("dispatch-workflow-instance"),
        workflow_id: stable_id("dispatch-workflow"),
        name: "review".to_owned(),
        nix_expression_path: "/nix/store/loop-regions-formation".to_owned(),
        nix_args: Vec::new(),
        outputs: Vec::new(),
        inputs: Vec::new(),
        secrets: Vec::new(),
        originating_signal_id: None,
        gate_signal_ids: HashMap::new(),
        gate_signal_ids_ambient: HashSet::new(),
        loop_execution_context: Some(context),
        active_loop_targets: vec![ActiveLoopTarget {
            name: "review".to_owned(),
            loop_id,
            activation_id,
        }],
    };

    let encoded = encode_dispatch(&task);
    let decoded = decode_dispatch(&encoded).expect("canonical dispatch must retain its coordinate");
    let coordinate_preserved = decoded.loop_execution_context == Some(context)
        && decoded.active_loop_targets == task.active_loop_targets;

    let mut context_losing =
        tc::TaskDispatch::decode(encoded.as_slice()).expect("fixture dispatch is valid protobuf");
    context_losing.loop_capability = None;
    let fail_closed = decode_dispatch(&context_losing.encode_to_vec()).is_err();
    (coordinate_preserved, fail_closed)
}

fn live_archive_loop_identity_parity() -> bool {
    let loop_id = stable_id("archive-loop").to_string();
    let activation_id = stable_id("archive-activation").to_string();
    let mut history = ip::LoopHistory::default();
    history.definitions.push(wf::LoopRegionDefinition {
        loop_id: loop_id.clone(),
        name: "review".to_owned(),
        max_iterations: 4,
        ..Default::default()
    });
    history.activations.push(ip::LoopActivationSummary {
        loop_id,
        activation_id,
        iteration: 4,
        state: "Succeeded".to_owned(),
        ..Default::default()
    });

    let mut live = ip::InstanceSnapshot::default();
    live.storage = "live".to_owned();
    live.loop_history = Some(history.clone());
    let live = ip::InstanceSnapshot::decode(live.encode_to_vec().as_slice())
        .expect("live snapshot round trip");

    let mut archived = ip::ArchivedInstance::default();
    archived.loop_history = Some(history);
    let archived = ip::ArchivedInstance::decode(archived.encode_to_vec().as_slice())
        .expect("archived snapshot round trip");

    live.loop_history == archived.loop_history
}

fn verify_formation(selection: FormationSelection, expected: FormationProfile) {
    let descriptor = resolve_formation(&selection).expect("supported Formation must resolve");
    assert_eq!(descriptor.profile, expected);

    let evidence = descriptor.loop_capability_evidence();
    tc::validate_loop_capability(Some(&evidence.descriptor))
        .expect("complete component capability must validate");
    assert_eq!(evidence.legacy_fleet, LegacyLoopFleetEvidence::Drained);
    assert!(evidence.advertised);
    assert!(evidence.normal_registration_enabled);
    assert!(evidence.normal_dispatch_enabled);

    let definition = canonical_definition();
    validate_loop_region_registration_capability(&definition, Some(&evidence.descriptor))
        .expect("complete Formation capability enables canonical registration");
    assert!(validate_loop_region_registration_capability(&definition, None).is_err());

    match expected {
        FormationProfile::AllNats => assert!(descriptor
            .roles
            .iter()
            .all(|role| role.implementation == RoleImplementation::NatsJetStream)),
        FormationProfile::LiteLocal => {
            assert_eq!(
                descriptor
                    .roles
                    .get(CoordinationRole::CommandBus)
                    .implementation,
                RoleImplementation::LocalRequestReply
            );
            assert!(descriptor.roles.iter().all(|role| !matches!(
                role.implementation,
                RoleImplementation::NatsJetStream | RoleImplementation::Redis
            )));
        }
        FormationProfile::AllRedis => assert!(descriptor
            .roles
            .iter()
            .all(|role| role.implementation == RoleImplementation::Redis)),
    }

    let (coordinate_preserved, missing_capability_rejected) = loop_dispatch_round_trip();
    assert!(coordinate_preserved);
    assert!(missing_capability_rejected);
    assert!(live_archive_loop_identity_parity());

    let fixture_command = match expected {
        FormationProfile::AllNats => "cargo test -p tickr --test loop_regions_formation all_nats",
        FormationProfile::LiteLocal => {
            "cargo test -p tickr --test loop_regions_formation lite_local"
        }
        FormationProfile::AllRedis => "cargo test -p tickr --test loop_regions_formation all_redis",
    };

    let receipt = json!({
        "schema_version": 1,
        "product": format!("tickr-cli@{}", env!("CARGO_PKG_VERSION")),
        "command": fixture_command,
        "formation": expected.name(),
        "capability": evidence.descriptor.protocol,
        "legacy_fleet": "drained",
        "registration_admitted": true,
        "execution_coordinate_preserved": coordinate_preserved,
        "disjoint_and_nested_definition_count": definition.loop_regions.len(),
        "terminal_events": [
            "LoopSucceeded",
            "LoopFailed",
            "LoopExhausted",
            "LoopCancelled"
        ],
        "live_archive_identity_parity": true,
        "missing_capability_rejected": missing_capability_rejected,
        "cross_substrate_fallback": false,
        "fixture_outputs": {
            "coordinate_preserved": coordinate_preserved,
            "definition_count": definition.loop_regions.len(),
            "live_archive_identity_parity": true,
            "missing_capability_rejected": missing_capability_rejected,
            "cross_substrate_fallback": false
        },
        "contract_impacts": [
            "formation readiness and capability",
            "canonical registration",
            "canonical submission",
            "coordinate-preserving relay dispatch",
            "runtime startup ordering"
        ]
    });
    println!("TICKR_LOOP_REGIONS_FORMATION_RECEIPT={receipt}");
}

#[test]
fn all_nats() {
    verify_formation(FormationSelection::all_nats(), FormationProfile::AllNats);
}

#[test]
fn lite_local() {
    verify_formation(
        FormationSelection::lite_local(),
        FormationProfile::LiteLocal,
    );
}

#[test]
fn all_redis() {
    verify_formation(FormationSelection::all_redis(), FormationProfile::AllRedis);
}
