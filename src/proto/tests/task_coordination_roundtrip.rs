use prost::Message;
use tickr_proto::task as tc;
use uuid::Uuid;

fn execution_context() -> tc::LoopExecutionContext {
    tc::LoopExecutionContext {
        loop_id: Uuid::new_v4().to_string(),
        activation_id: Uuid::new_v4().to_string(),
        iteration: 7,
        turn_id: Uuid::new_v4().to_string(),
        execution_id: Uuid::new_v4().to_string(),
    }
}

#[test]
fn loop_execution_context_round_trips_dispatch_event_control_and_cancellation() {
    let context = execution_context();
    let target = tc::ActiveLoopTarget {
        name: "review".to_owned(),
        loop_id: context.loop_id.clone(),
        activation_id: context.activation_id.clone(),
    };
    let control = tc::LoopControlCommand {
        command_id: Uuid::new_v4().to_string(),
        outcome: tc::LoopControlOutcome::Done as i32,
        loop_id: context.loop_id.clone(),
        expected_activation_id: context.activation_id.clone(),
    };

    let dispatch = tc::TaskDispatch {
        task_instance_id: Uuid::new_v4().to_string(),
        task_id: Uuid::new_v4().to_string(),
        workflow_instance_id: Uuid::new_v4().to_string(),
        workflow_id: Uuid::new_v4().to_string(),
        name: "judge".to_owned(),
        active_loop_targets: vec![target],
        loop_execution_context: Some(context.clone()),
        loop_capability: Some(tc::canonical_loop_capability()),
        ..Default::default()
    };
    let decoded_dispatch =
        tc::TaskDispatch::decode(dispatch.encode_to_vec().as_slice()).expect("decode dispatch");
    assert_eq!(decoded_dispatch, dispatch);

    let event = tc::TaskEvent {
        task_instance_id: dispatch.task_instance_id.clone(),
        task_id: dispatch.task_id.clone(),
        workflow_instance_id: dispatch.workflow_instance_id.clone(),
        workflow_id: dispatch.workflow_id.clone(),
        executor_id: Some(Uuid::new_v4().to_string()),
        loop_execution_context: Some(context.clone()),
        kind: Some(tc::task_event::Kind::Completed(tc::task_event::Completed {
            routing_variables: Default::default(),
            self_patch: None,
            self_patch_stall_ttl: None,
            loop_control: Some(control),
        })),
    };
    let decoded_event =
        tc::TaskEvent::decode(event.encode_to_vec().as_slice()).expect("decode event");
    assert_eq!(decoded_event, event);

    let request = tc::CancelTaskRequest {
        task_instance_id: dispatch.task_instance_id.clone(),
        task_id: dispatch.task_id,
        workflow_instance_id: dispatch.workflow_instance_id.clone(),
        workflow_id: dispatch.workflow_id,
        loop_execution_context: Some(context.clone()),
    };
    let decoded_request = tc::CancelTaskRequest::decode(request.encode_to_vec().as_slice())
        .expect("decode cancellation request");
    assert_eq!(decoded_request, request);

    let acknowledgement = tc::CancelTaskAck {
        task_instance_id: request.task_instance_id,
        workflow_instance_id: request.workflow_instance_id,
        outcome: tc::KillOutcome::Killed as i32,
        loop_execution_context: Some(context),
    };
    let decoded_ack = tc::CancelTaskAck::decode(acknowledgement.encode_to_vec().as_slice())
        .expect("decode cancellation acknowledgement");
    assert_eq!(decoded_ack, acknowledgement);
}

#[test]
fn loop_execution_context_omission_remains_compatible_for_non_loop_transport() {
    let dispatch = tc::TaskDispatch {
        task_instance_id: Uuid::new_v4().to_string(),
        task_id: Uuid::new_v4().to_string(),
        workflow_instance_id: Uuid::new_v4().to_string(),
        workflow_id: Uuid::new_v4().to_string(),
        name: "ordinary".to_owned(),
        ..Default::default()
    };

    let decoded =
        tc::TaskDispatch::decode(dispatch.encode_to_vec().as_slice()).expect("decode dispatch");
    assert!(decoded.loop_execution_context.is_none());
    assert!(decoded.active_loop_targets.is_empty());
}
