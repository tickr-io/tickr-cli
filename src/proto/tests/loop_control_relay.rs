use prost::Message;
use tickr_proto::{tickr_api as api, EntityType};
use uuid::Uuid;

#[test]
fn loop_control_relay_request_and_response_round_trip_with_correlation() {
    let correlation_id = Uuid::new_v4().to_string();
    let request = api::LoopControlRelayRequest {
        correlation_id: correlation_id.clone(),
        request: Some(api::LoopControlRequest {
            tenant_id: tickr_proto::TenantId::from_slug("acme").to_string(),
            workflow_instance_id: Uuid::new_v4().to_string(),
            loop_name: "review".to_owned(),
            expected_activation_id: Uuid::new_v4().to_string(),
            command: api::LoopControlCommand::Done as i32,
            idempotency_key: Uuid::new_v4().to_string(),
        }),
    };
    let decoded_request = api::LoopControlRelayRequest::decode(request.encode_to_vec().as_slice())
        .expect("Loop-control relay request decodes");
    assert_eq!(decoded_request, request);

    let response = api::LoopControlRelayResponse {
        correlation_id,
        response: Some(api::ApiCommandResponse {
            status_code: 404,
            payload: Some(api::api_command_response::Payload::LoopControl(
                api::LoopControlPayload {
                    outcome: Some(api::loop_control_payload::Outcome::Unknown(
                        api::loop_control_payload::Unknown {
                            message: "Loop not found".to_owned(),
                        },
                    )),
                },
            )),
        }),
    };
    let decoded_response =
        api::LoopControlRelayResponse::decode(response.encode_to_vec().as_slice())
            .expect("Loop-control relay response decodes");
    assert_eq!(decoded_response, response);
    assert_eq!(EntityType::LoopControlRequest as i32, 18);
    assert_eq!(EntityType::LoopControlResponse as i32, 19);
}
