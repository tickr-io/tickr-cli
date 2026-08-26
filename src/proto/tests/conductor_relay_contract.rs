use prost::Message;
use tickr_proto::{
    relay_domain_result, ConductorRelayMessage, EntityType, GuestAdmission, RelayAccepted,
    RelayDomainResult, RelayHandshake, RelaySettlement, RelaySettlementState, WorkflowSuperseded,
};

#[test]
fn relay_envelope_has_golden_wire_tags() {
    let message = ConductorRelayMessage {
        entity_type: EntityType::CancelTaskAck as i32,
        payload: vec![0xaa, 0xbb],
        tenant_id: Some("4d6d3d1f-7596-548c-a49c-aed687d5fe0b".to_owned()),
        tenant_slug: Some("steady-orbit".to_owned()),
    };

    assert_eq!(
        message.encode_to_vec(),
        vec![
            0x08, 0x11, 0x12, 0x02, 0xaa, 0xbb, 0x1a, 0x24, b'4', b'd', b'6', b'd', b'3', b'd',
            b'1', b'f', b'-', b'7', b'5', b'9', b'6', b'-', b'5', b'4', b'8', b'c', b'-', b'a',
            b'4', b'9', b'c', b'-', b'a', b'e', b'd', b'6', b'8', b'7', b'd', b'5', b'f', b'e',
            b'0', b'b', 0x22, 0x0c, b's', b't', b'e', b'a', b'd', b'y', b'-', b'o', b'r', b'b',
            b'i', b't',
        ]
    );

    let mut future_wire = message.encode_to_vec();
    future_wire.extend_from_slice(&[0xa2, 0x06, 0x03, b'n', b'e', b'w']);
    assert_eq!(
        ConductorRelayMessage::decode(future_wire.as_slice()).unwrap(),
        message
    );

    let decoded = ConductorRelayMessage::decode(&[0x08, 0x07, 0x12, 0x01, 0xff][..]).unwrap();
    assert_eq!(decoded.entity_type, EntityType::Compaction as i32);
    assert_eq!(decoded.payload, vec![0xff]);
    assert_eq!(decoded.tenant_id, None);
    assert_eq!(decoded.tenant_slug, None);
}

#[test]
fn entity_type_numbers_are_stable() {
    let expected = [
        (EntityType::TaskQueueItem, 0),
        (EntityType::TaskEvent, 1),
        (EntityType::TaskLog, 2),
        (EntityType::SubmitWorkflow, 3),
        (EntityType::Compaction, 7),
        (EntityType::CompactionAck, 8),
        (EntityType::Signal, 9),
        (EntityType::SignalApplied, 10),
        (EntityType::DispatchPrecondition, 11),
        (EntityType::GateOutcome, 12),
        (EntityType::CancelPrecondition, 13),
        (EntityType::PatchWorkflowInstance, 14),
        (EntityType::PatchOutcome, 15),
        (EntityType::CancelTask, 16),
        (EntityType::CancelTaskAck, 17),
        (EntityType::LoopControlRequest, 18),
        (EntityType::LoopControlResponse, 19),
        (EntityType::RelayDelivery, 20),
        (EntityType::RelaySettlement, 21),
        (EntityType::RelayAccepted, 22),
        (EntityType::RelayHandshake, 23),
    ];
    for (value, number) in expected {
        assert_eq!(value as i32, number);
    }
    for reserved in [4, 5, 6] {
        assert!(EntityType::try_from(reserved).is_err());
    }
}

#[test]
fn terminal_settlement_and_accepted_receipt_round_trip_typed_outcomes() {
    let settlement = RelaySettlement {
        effect_id: "workflow-definition:4d6d3d1f-7596-548c-a49c-aed687d5fe0b:2".to_owned(),
        source_adapter: "workflow-definition".to_owned(),
        effect_kind: EntityType::SubmitWorkflow as i32,
        state: RelaySettlementState::Applied as i32,
        domain_result: Some(RelayDomainResult {
            result: Some(relay_domain_result::Result::WorkflowSuperseded(
                WorkflowSuperseded { current_version: 3 },
            )),
        }),
    };
    assert_eq!(
        RelaySettlement::decode(settlement.encode_to_vec().as_slice()).unwrap(),
        settlement
    );

    let accepted = RelayAccepted {
        effect_id: settlement.effect_id,
        source_adapter: settlement.source_adapter,
        effect_kind: settlement.effect_kind,
        tenant_slug: Some("steady-orbit".to_owned()),
        tenant_id: Some("4d6d3d1f-7596-548c-a49c-aed687d5fe0b".to_owned()),
        formation_profile: Some("lite-local".to_owned()),
        expiry_operation_id: Some("1e76ee95-fd22-4a2a-b1a6-c87fc93848db".to_owned()),
        drain_deadline: Some("2030-01-01T00:05:00Z".to_owned()),
        fence_generation: Some(4),
    };
    assert_eq!(
        RelayAccepted::decode(accepted.encode_to_vec().as_slice()).unwrap(),
        accepted
    );

    let handshake = RelayHandshake {
        guest_admission: Some(GuestAdmission {
            expiry_operation_id: "1e76ee95-fd22-4a2a-b1a6-c87fc93848db".to_owned(),
            lease_deadline: "2030-01-01T00:00:00Z".to_owned(),
            drain_deadline: "2030-01-01T00:05:00Z".to_owned(),
            active_definition_limit: 10,
            concurrent_workflow_instance_limit: 10,
            concurrent_tenant_instance_limit: 20,
        }),
    };
    assert_eq!(
        RelayHandshake::decode(handshake.encode_to_vec().as_slice()).unwrap(),
        handshake
    );
}

#[test]
fn proto_source_pins_reservations_and_streaming_service_fqn() {
    let source = include_str!("../../../proto/conductor-relay.proto");
    assert!(source.contains("package tickr;"));
    assert!(source.contains("optional string tenant_slug = 4;"));
    assert!(source.contains("reserved 4;"));
    assert!(source.contains("reserved 5, 6;"));
    assert!(source.contains("reserved \"WORKFLOW_BUILD_UPDATE\";"));
    assert!(source.contains("reserved \"QUERY_REQUEST\", \"QUERY_RESPONSE\";"));
    assert!(source.contains("service ConductorRelayService"));
    assert!(source.contains(
        "rpc StreamConductorRelay(stream ConductorRelayMessage) returns (stream ConductorRelayMessage);"
    ));
    // `package tickr` plus these exact declarations pins the route to
    // /tickr.ConductorRelayService/StreamConductorRelay.
}
