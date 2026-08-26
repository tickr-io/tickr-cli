use prost::Message;
use tickr_proto::task as tc;
use uuid::Uuid;

#[test]
fn loop_capability_generated_model_round_trips_complete_component_evidence() {
    let capability = tc::canonical_loop_capability();
    let encoded = capability.encode_to_vec();
    let decoded = tc::LoopCapabilityDescriptor::decode(encoded.as_slice())
        .expect("generated capability model decodes");

    assert_eq!(decoded, capability);
    tc::validate_loop_capability(Some(&decoded)).expect("canonical evidence is complete");
    assert_eq!(decoded.protocol, tc::LOOP_REGIONS_V1);
    assert_eq!(decoded.server_protocol, tc::LOOP_REGIONS_V1);
    assert_eq!(decoded.conductor_protocol, tc::LOOP_REGIONS_V1);
    assert_eq!(decoded.executor_protocol, tc::LOOP_REGIONS_V1);
    assert_eq!(decoded.api_protocol, tc::LOOP_REGIONS_V1);
    assert_eq!(decoded.generated_models_protocol, tc::LOOP_REGIONS_V1);
    assert!(decoded.relay_preserves_execution_context);
    assert!(decoded.coordination_preserves_execution_context);

    let json = serde_json::to_value(&decoded).expect("generated capability model serializes");
    assert_eq!(json["api_protocol"], tc::LOOP_REGIONS_V1);
    assert_eq!(json["generated_models_protocol"], tc::LOOP_REGIONS_V1);
}

#[test]
fn loop_capability_validation_rejects_absent_mixed_and_context_losing_evidence() {
    assert_eq!(
        tc::validate_loop_capability(None),
        Err(tc::LoopCapabilityError::Absent)
    );

    let mut mixed = tc::canonical_loop_capability();
    mixed.executor_protocol = "loop-regions-v2".to_owned();
    assert!(matches!(
        tc::validate_loop_capability(Some(&mixed)),
        Err(tc::LoopCapabilityError::MixedVersion {
            component: "Executor",
            ..
        })
    ));

    let mut context_losing = tc::canonical_loop_capability();
    context_losing.coordination_preserves_execution_context = false;
    assert_eq!(
        tc::validate_loop_capability(Some(&context_losing)),
        Err(tc::LoopCapabilityError::ContextLoss("coordination"))
    );
}

#[test]
fn loop_capability_dispatch_field_is_optional_but_preserved_when_present() {
    let dispatch = tc::TaskDispatch {
        task_instance_id: Uuid::new_v4().to_string(),
        task_id: Uuid::new_v4().to_string(),
        workflow_instance_id: Uuid::new_v4().to_string(),
        workflow_id: Uuid::new_v4().to_string(),
        loop_capability: Some(tc::canonical_loop_capability()),
        ..Default::default()
    };
    let decoded = tc::TaskDispatch::decode(dispatch.encode_to_vec().as_slice())
        .expect("TaskDispatch capability field decodes");
    assert_eq!(decoded.loop_capability, dispatch.loop_capability);

    let ordinary = tc::TaskDispatch::default();
    let ordinary = tc::TaskDispatch::decode(ordinary.encode_to_vec().as_slice())
        .expect("pre-capability dispatch still decodes");
    assert!(ordinary.loop_capability.is_none());
}
