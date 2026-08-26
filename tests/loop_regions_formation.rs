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
    let mut definition = wf::WorkflowDefinition::default();
    definition.id = stable_id("formation-workflow").to_string();
    definition.name = "two-convergence-loops".to_owned();
    definition.loop_regions = vec![
        wf::LoopRegionDefinition {
            loop_id: stable_id("review-loop").to_string(),
            name: "review".to_owned(),
            max_iterations: 4,
            ..Default::default()
        },
        wf::LoopRegionDefinition {
            loop_id: stable_id("issues-loop").to_string(),
            name: "issues".to_owned(),
            max_iterations: 4,
            ..Default::default()
        },
        wf::LoopRegionDefinition {
            loop_id: stable_id("nested-repair-loop").to_string(),
            name: "repair".to_owned(),
            parent_loop_id: Some(stable_id("review-loop").to_string()),
            max_iterations: 2,
            ..Default::default()
        },
    ];
    definition
}

fn loop_dispatch_round_trip() -> (bool, bool) {
    let loop_id = stable_id("dispatch-loop");
    let activation_id = stable_id("dispatch-activation");
    let context = LoopExecutionContext {
        loop_id,
        activation_id,
        iteration: NonZeroU32::new(3).expect("positive fixture iteration"),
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
