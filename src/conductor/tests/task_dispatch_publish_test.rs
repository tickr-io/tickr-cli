//! Real-NATS integration test for the conductor's dispatch-side publish
//! (`relay::publish_dispatch_and_deliver`).
//!
//! Asserts the dispatch durability contract: the conductor publishes the
//! dispatch into the durable work queue and stages the `Delivered` TaskEvent in
//! the selected durable TaskEvents role **only after the publish acknowledgement**.
//! Relay application settlement is then owned by the ordinary TaskEvent drain.
//!
//! Requires Docker (testcontainers). Skipped automatically when the NATS
//! container is unavailable — the startup failure is the skip marker.

#![cfg(not(madsim))]

use async_nats::jetstream;
use prost::Message;
use std::time::Duration;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_conductor::relay::{
    ensure_task_dispatch_stream, publish_dispatch_and_deliver, task_event_consumer,
    NatsTaskDispatchPublisher, NatsTaskEventConsumer, NatsTaskEventWriter,
};
use tickr_proto::coord::{TaskEventConsumer, TaskEventWriter, TASK_DISPATCH_STREAM};
use tickr_proto::task as tc;
use tickr_proto::workflow as wf;
use uuid::Uuid;

async fn start_nats() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    async_nats::Client,
)> {
    let cmd = NatsServerCmd::default().with_jetstream();
    let container = match Nats::default().with_cmd(&cmd).start().await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("skipping: NATS testcontainer unavailable: {}", e);
            return None;
        }
    };
    let port = container.get_host_port_ipv4(4222).await.ok()?;
    let url = format!("nats://127.0.0.1:{}", port);
    let mut client = None;
    for _ in 0..50 {
        if let Ok(c) = async_nats::connect(&url).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Some((container, client.expect("nats connect")))
}

/// The correlation ids the dispatch hand-off carries: `(task_instance_id,
/// task_id, workflow_instance_id, workflow_id)`.
fn fresh_dispatch_ids() -> (Uuid, Uuid, Uuid, Uuid) {
    (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    )
}

/// Encode a minimal dispatch aggregate onto the task-coordination wire — the
/// opaque payload the conductor republishes verbatim into the work queue.
fn encode_dispatch(
    task_instance_id: Uuid,
    task_id: Uuid,
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
    loop_execution_context: Option<tc::LoopExecutionContext>,
) -> Vec<u8> {
    let active_loop_targets = loop_execution_context
        .iter()
        .map(|context| tc::ActiveLoopTarget {
            name: "review".to_owned(),
            loop_id: context.loop_id.clone(),
            activation_id: context.activation_id.clone(),
        })
        .collect();
    let dispatch = tc::TaskDispatch {
        task_instance_id: task_instance_id.to_string(),
        task_id: task_id.to_string(),
        workflow_instance_id: workflow_instance_id.to_string(),
        workflow_id: workflow_id.to_string(),
        name: "dispatch-task".to_string(),
        task_type: wf::TaskType::Regular as i32,
        nix_expression_path: "/p".to_string(),
        nix_args: vec![],
        outputs: vec![],
        inputs: vec![],
        secrets: vec![],
        tenant_id: "test".to_string(),
        originating_signal_id: None,
        gate_signal_ids: std::collections::HashMap::new(),
        gate_signal_ids_ambient: vec![],
        active_loop_targets,
        loop_execution_context,
        loop_capability: Some(tc::canonical_loop_capability()),
    };
    dispatch.encode_to_vec()
}

async fn queue_depth(nats: &async_nats::Client) -> u64 {
    let js = jetstream::new(nats.clone());
    let mut stream = js
        .get_stream(TASK_DISPATCH_STREAM)
        .await
        .expect("get dispatch stream");
    stream.info().await.expect("stream info").state.messages
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivered_is_staged_only_after_the_dispatch_publish_acknowledgement() {
    let Some((_nats_c, nats)) = start_nats().await else {
        return;
    };

    ensure_task_dispatch_stream(&nats)
        .await
        .expect("ensure dispatch stream");
    let task_dispatch = NatsTaskDispatchPublisher::new(&nats);
    let task_events = NatsTaskEventWriter::new(&nats);
    task_events
        .prepare()
        .await
        .expect("prepare TaskEvents role");

    let (task_instance_id, task_id, workflow_instance_id, workflow_id) = fresh_dispatch_ids();
    let loop_execution_context = tc::LoopExecutionContext {
        loop_id: Uuid::new_v4().to_string(),
        activation_id: Uuid::new_v4().to_string(),
        iteration: 2,
        turn_id: Uuid::new_v4().to_string(),
        execution_id: Uuid::new_v4().to_string(),
    };
    let payload = encode_dispatch(
        task_instance_id,
        task_id,
        workflow_instance_id,
        workflow_id,
        Some(loop_execution_context.clone()),
    );

    publish_dispatch_and_deliver(
        &task_dispatch,
        &task_events,
        payload,
        task_instance_id,
        task_id,
        workflow_instance_id,
        workflow_id,
        Some(loop_execution_context.clone()),
        Some(tc::canonical_loop_capability()),
    )
    .await
    .expect("publish dispatch and stage Delivered");

    let consumer = NatsTaskEventConsumer::new(
        task_event_consumer(&nats)
            .await
            .expect("open TaskEvents consumer"),
    );
    let delivery = consumer
        .next()
        .await
        .expect("pull Delivered")
        .expect("Delivered is staged");
    let delivered = tc::TaskEvent::decode(delivery.payload()).expect("decode TaskEvent");
    assert!(
        matches!(delivered.kind, Some(tc::task_event::Kind::Delivered(_))),
        "the conductor's dispatch hand-off must be a Delivered task event"
    );
    assert_eq!(delivered.task_instance_id, task_instance_id.to_string());
    assert_eq!(
        delivered.loop_execution_context,
        Some(loop_execution_context)
    );
    assert!(
        delivered.executor_id.is_none(),
        "Delivered carries no executor_id because no executor has picked it up"
    );
    assert_eq!(
        queue_depth(&nats).await,
        1,
        "the dispatch must be durably staged before Delivered exists"
    );
}
