//! Real-NATS coverage for durable all-NATS attempt-outcome reconciliation.

#![cfg(not(madsim))]

use async_nats::jetstream;
use futures::StreamExt;
use prost::Message;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_conductor::relay::{
    drain_attempt_outcomes, drain_attempt_outcomes_with_writer, task_event_consumer,
};
use tickr_executor::nats_pickup::NatsTaskEventWriter;
use tickr_proto::coord::all_nats::{
    AttemptOutcome, ElectionDecision, LivenessArmState, SourceAckState, TaskPickupRecord,
    LIVENESS_BUCKET, LIVENESS_MARKER_CONSUMER, TASK_EVENT_STREAM, TASK_PICKUP_ACTIVE_BUCKET,
    TASK_PICKUP_BUCKET,
};
use tickr_proto::coord::TaskEventWriter;
use tickr_proto::task as tc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

async fn start_nats() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    async_nats::Client,
)> {
    let cmd = NatsServerCmd::default().with_jetstream();
    let container = match Nats::default()
        .with_cmd(&cmd)
        .with_tag("2.14.2")
        .start()
        .await
    {
        Ok(container) => container,
        Err(error) => {
            eprintln!("skipping: NATS testcontainer unavailable: {error}");
            return None;
        }
    };
    let port = container.get_host_port_ipv4(4222).await.ok()?;
    let url = format!("nats://127.0.0.1:{port}");
    let mut client = None;
    for _ in 0..50 {
        if let Ok(connected) = async_nats::connect(&url).await {
            client = Some(connected);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Some((container, client.expect("nats connect")))
}

fn dispatch() -> tc::TaskDispatch {
    tc::TaskDispatch {
        task_instance_id: Uuid::new_v4().to_string(),
        task_id: Uuid::new_v4().to_string(),
        workflow_instance_id: Uuid::new_v4().to_string(),
        workflow_id: Uuid::new_v4().to_string(),
        name: "outcome-test".to_owned(),
        task_type: 0,
        nix_expression_path: "/p".to_owned(),
        nix_args: vec![],
        outputs: vec![],
        inputs: vec![],
        secrets: vec![],
        tenant_id: "test".to_owned(),
        originating_signal_id: None,
        gate_signal_ids: Default::default(),
        gate_signal_ids_ambient: vec![],
        active_loop_targets: Vec::new(),
        loop_execution_context: None,
        loop_capability: None,
    }
}

fn completed_event(task: &tc::TaskDispatch) -> Vec<u8> {
    tc::TaskEvent {
        task_instance_id: task.task_instance_id.clone(),
        task_id: task.task_id.clone(),
        workflow_instance_id: task.workflow_instance_id.clone(),
        workflow_id: task.workflow_id.clone(),
        executor_id: Some(Uuid::new_v4().to_string()),
        loop_execution_context: task.loop_execution_context.clone(),
        kind: Some(tc::task_event::Kind::Completed(tc::task_event::Completed {
            routing_variables: Default::default(),
            self_patch: None,
            self_patch_stall_ttl: None,
            loop_control: None,
        })),
    }
    .encode_to_vec()
}

async fn pull_one(consumer: &jetstream::consumer::PullConsumer) -> jetstream::Message {
    let mut messages = consumer
        .batch()
        .max_messages(1)
        .expires(Duration::from_secs(5))
        .messages()
        .await
        .expect("open TaskEvent pull");
    messages
        .next()
        .await
        .expect("TaskEvent delivery")
        .expect("valid TaskEvent delivery")
}

struct FailBeforeStage {
    failed: AtomicBool,
}

impl TaskEventWriter for FailBeforeStage {
    fn prepare(&self) -> tickr_proto::coord::TaskEventFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn stage<'a>(
        &'a self,
        _identity: &'a str,
        _encoded_task_event: &'a [u8],
    ) -> tickr_proto::coord::TaskEventFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if !self.failed.swap(true, Ordering::SeqCst) {
                Err("simulated crash before TaskEvent publication".to_owned())
            } else {
                unreachable!("the failed Conductor cycle stages only once")
            }
        })
    }
}

struct ConflictAfterPublish {
    inner: NatsTaskEventWriter,
    pickup: jetstream::kv::Store,
    key: String,
    conflicted: AtomicBool,
    calls: AtomicUsize,
}

impl TaskEventWriter for ConflictAfterPublish {
    fn prepare(&self) -> tickr_proto::coord::TaskEventFuture<'_, Result<(), String>> {
        self.inner.prepare()
    }

    fn stage<'a>(
        &'a self,
        identity: &'a str,
        encoded_task_event: &'a [u8],
    ) -> tickr_proto::coord::TaskEventFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.stage(identity, encoded_task_event).await?;
            if !self.conflicted.swap(true, Ordering::SeqCst) {
                let entry = self
                    .pickup
                    .entry(&self.key)
                    .await
                    .map_err(|error| format!("read conflict pickup: {error}"))?
                    .ok_or_else(|| "conflict pickup disappeared".to_owned())?;
                let mut record: TaskPickupRecord = serde_json::from_slice(&entry.value)
                    .map_err(|error| format!("decode conflict pickup: {error}"))?;
                let terminal = record
                    .terminal
                    .as_ref()
                    .ok_or_else(|| "terminal election was not durable before staging".to_owned())?;
                if terminal.event_enqueued {
                    return Err("terminal staging obligation closed before publish CAS".to_owned());
                }
                record.source_completed = SourceAckState::Prepared;
                self.pickup
                    .update(
                        &self.key,
                        serde_json::to_vec(&record)
                            .map_err(|error| format!("encode conflict pickup: {error}"))?
                            .into(),
                        entry.revision,
                    )
                    .await
                    .map_err(|error| format!("inject post-publication CAS conflict: {error}"))?;
            }
            Ok(())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn due_deadline_elects_once_and_redelivers_until_forward_ack() {
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    tickr_conductor::all_nats_formation::admit_and_provision(&nats)
        .await
        .expect("all-NATS formation");
    let consumer = task_event_consumer(&nats)
        .await
        .expect("TaskEvent consumer");
    let js = jetstream::new(nats.clone());
    let pickup = js
        .get_key_value(TASK_PICKUP_BUCKET)
        .await
        .expect("pickup outcome bucket");

    let task = dispatch();
    let key = "dispatch.1";
    let mut record = TaskPickupRecord {
        dispatch_key: key.to_owned(),
        payload: task.encode_to_vec(),
        pickup_generation: 1,
        owner: "executor-one".to_owned(),
        liveness_deadline_ms: 0,
        assigned_event: vec![1],
        assigned_staged: true,
        liveness_armed: LivenessArmState::Armed,
        source_completed: SourceAckState::Completed,
        started_event: Some(vec![2]),
        terminal: None,
        rejected_reason: None,
    };
    pickup
        .create(
            key,
            serde_json::to_vec(&record).expect("encode record").into(),
        )
        .await
        .expect("stage due pickup while Conductor is down");

    let first_cycle = CancellationToken::new();
    let first_handle = tokio::spawn(drain_attempt_outcomes(
        nats.clone(),
        None,
        first_cycle.clone(),
    ));
    let first = pull_one(&consumer).await;
    let first_payload = first.payload.to_vec();
    let event = tc::TaskEvent::decode(&first_payload[..]).expect("decode elected TaskEvent");
    assert!(matches!(
        event.kind,
        Some(tc::task_event::Kind::Unhealthy(_))
    ));

    first_cycle.cancel();
    first_handle.await.expect("first Conductor cycle stops");
    first
        .ack_with(jetstream::AckKind::Nak(None))
        .await
        .expect("simulate restart before relay-forward acknowledgement");

    let stored = pickup
        .get(key)
        .await
        .expect("read elected record")
        .expect("elected record remains durable");
    record = serde_json::from_slice(&stored).expect("decode elected record");
    let terminal = record
        .terminal
        .as_ref()
        .expect("terminal election committed");
    assert_eq!(terminal.outcome, AttemptOutcome::LivenessExpired);
    assert!(terminal.event_enqueued);
    assert_eq!(terminal.event, first_payload);

    let duplicate = record.elect(
        key,
        1,
        "executor-one",
        AttemptOutcome::ProcessExitedFailure,
        &[9],
    );
    assert_eq!(
        duplicate,
        ElectionDecision::Settled(AttemptOutcome::LivenessExpired),
        "late process evidence observes the durable winner"
    );

    let second_cycle = CancellationToken::new();
    let second_handle = tokio::spawn(drain_attempt_outcomes(
        nats.clone(),
        None,
        second_cycle.clone(),
    ));
    let redelivery = pull_one(&consumer).await;
    assert_eq!(redelivery.payload.as_ref(), first_payload.as_slice());
    redelivery
        .ack()
        .await
        .expect("relay-forward boundary completes TaskEvent");
    second_cycle.cancel();
    second_handle.await.expect("second Conductor cycle stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_staging_faults_retry_stable_message_and_cleanup() {
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    tickr_conductor::all_nats_formation::admit_and_provision(&nats)
        .await
        .expect("all-NATS formation");
    let consumer = task_event_consumer(&nats)
        .await
        .expect("TaskEvent consumer");
    let js = jetstream::new(nats.clone());
    let pickup = js
        .get_key_value(TASK_PICKUP_BUCKET)
        .await
        .expect("pickup outcome bucket");
    let active = js
        .get_key_value(TASK_PICKUP_ACTIVE_BUCKET)
        .await
        .expect("active pickup bucket");
    let task = dispatch();
    let key = "dispatch.faults";
    let record = TaskPickupRecord {
        dispatch_key: key.to_owned(),
        payload: task.encode_to_vec(),
        pickup_generation: 9,
        owner: "executor-one".to_owned(),
        liveness_deadline_ms: 0,
        assigned_event: vec![1],
        assigned_staged: true,
        liveness_armed: LivenessArmState::Armed,
        source_completed: SourceAckState::Completed,
        started_event: Some(vec![2]),
        terminal: None,
        rejected_reason: None,
    };
    pickup
        .create(
            key,
            serde_json::to_vec(&record)
                .expect("encode due pickup")
                .into(),
        )
        .await
        .expect("stage due pickup");

    let failed_writer = Arc::new(FailBeforeStage {
        failed: AtomicBool::new(false),
    });
    let failed_cycle = CancellationToken::new();
    let failed_handle = tokio::spawn(drain_attempt_outcomes_with_writer(
        nats.clone(),
        None,
        failed_writer,
        failed_cycle,
    ));
    failed_handle.await.expect("failed Conductor cycle returns");
    let elected: TaskPickupRecord = serde_json::from_slice(
        &pickup
            .get(key)
            .await
            .expect("read elected pickup")
            .expect("elected pickup remains"),
    )
    .expect("decode elected pickup");
    let elected_terminal = elected
        .terminal
        .as_ref()
        .expect("terminal election persists");
    assert_eq!(elected_terminal.outcome, AttemptOutcome::LivenessExpired);
    assert!(!elected_terminal.event_enqueued);
    assert_eq!(
        active
            .get(key)
            .await
            .expect("read retained active generation")
            .as_deref(),
        Some(b"9".as_slice())
    );
    assert_eq!(
        js.get_stream(TASK_EVENT_STREAM)
            .await
            .expect("TaskEvent stream")
            .cached_info()
            .state
            .messages,
        0
    );

    let inner = NatsTaskEventWriter::new(&nats);
    inner.prepare().await.expect("prepare retry writer");
    let retry_writer = Arc::new(ConflictAfterPublish {
        inner,
        pickup: pickup.clone(),
        key: key.to_owned(),
        conflicted: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    });
    let retry_cycle = CancellationToken::new();
    let retry_handle = tokio::spawn(drain_attempt_outcomes_with_writer(
        nats.clone(),
        None,
        retry_writer.clone(),
        retry_cycle.clone(),
    ));
    let event = pull_one(&consumer).await;
    let elected_payload = elected_terminal.event.clone();
    assert_eq!(event.payload.as_ref(), elected_payload.as_slice());
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let record: TaskPickupRecord = serde_json::from_slice(
                &pickup
                    .get(key)
                    .await
                    .expect("read staged pickup")
                    .expect("staged pickup remains"),
            )
            .expect("decode staged pickup");
            if record
                .terminal
                .as_ref()
                .is_some_and(|terminal| terminal.event_enqueued)
                && active
                    .get(key)
                    .await
                    .expect("read active cleanup")
                    .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("post-publication retry closes staging obligation");
    assert_eq!(retry_writer.calls.load(Ordering::SeqCst), 2);
    let mut task_event_stream = js
        .get_stream(TASK_EVENT_STREAM)
        .await
        .expect("TaskEvent stream");
    assert_eq!(
        task_event_stream
            .info()
            .await
            .expect("TaskEvent dedup state")
            .state
            .messages,
        1,
        "the two-minute duplicate window retains one physical terminal TaskEvent"
    );
    let settled: TaskPickupRecord = serde_json::from_slice(
        &pickup
            .get(key)
            .await
            .expect("read settled pickup")
            .expect("settled pickup evidence remains"),
    )
    .expect("decode settled pickup");
    let settled_terminal = settled.terminal.expect("settled terminal evidence");
    assert!(settled_terminal.event_enqueued);
    assert_eq!(settled_terminal.event, elected_payload);
    assert_eq!(settled.source_completed, SourceAckState::Prepared);
    event.ack().await.expect("complete relay-forward boundary");
    retry_cycle.cancel();
    retry_handle.await.expect("retry Conductor cycle stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preparing_index_entry_is_retained_until_redelivery_arms_it() {
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    tickr_conductor::all_nats_formation::admit_and_provision(&nats)
        .await
        .expect("all-NATS formation");
    let consumer = task_event_consumer(&nats)
        .await
        .expect("TaskEvent consumer");
    let js = jetstream::new(nats.clone());
    let pickup = js
        .get_key_value(TASK_PICKUP_BUCKET)
        .await
        .expect("pickup outcome bucket");
    let active = js
        .get_key_value(TASK_PICKUP_ACTIVE_BUCKET)
        .await
        .expect("active pickup bucket");
    let task = dispatch();
    let key = "dispatch.1";
    let record = TaskPickupRecord {
        dispatch_key: key.to_owned(),
        payload: task.encode_to_vec(),
        pickup_generation: 7,
        owner: "executor-one".to_owned(),
        liveness_deadline_ms: 0,
        assigned_event: vec![1],
        assigned_staged: true,
        liveness_armed: LivenessArmState::Preparing,
        source_completed: SourceAckState::Pending,
        started_event: Some(vec![2]),
        terminal: None,
        rejected_reason: None,
    };
    pickup
        .create(
            key,
            serde_json::to_vec(&record).expect("encode record").into(),
        )
        .await
        .expect("stage preparing pickup");
    active
        .put(key, record.pickup_generation.to_string().into())
        .await
        .expect("stage active generation");

    let cancellation = CancellationToken::new();
    let handle = tokio::spawn(drain_attempt_outcomes(
        nats.clone(),
        None,
        cancellation.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(250)).await;
    let retained: TaskPickupRecord = serde_json::from_slice(
        &pickup
            .get(key)
            .await
            .expect("read preparing pickup")
            .expect("preparing pickup remains"),
    )
    .expect("decode preparing pickup");
    assert_eq!(retained.liveness_armed, LivenessArmState::Preparing);
    assert!(retained.terminal.is_none());
    assert_eq!(
        active
            .get(key)
            .await
            .expect("read retained index")
            .as_deref(),
        Some(b"7".as_slice())
    );

    let entry = pickup
        .entry(key)
        .await
        .expect("read preparing revision")
        .expect("preparing revision");
    let mut armed: TaskPickupRecord =
        serde_json::from_slice(&entry.value).expect("decode preparing revision");
    armed.liveness_armed = LivenessArmState::Armed;
    pickup
        .update(
            key,
            serde_json::to_vec(&armed)
                .expect("encode armed record")
                .into(),
            entry.revision,
        )
        .await
        .expect("redelivery completes first arm");

    let event = pull_one(&consumer).await;
    assert!(matches!(
        tc::TaskEvent::decode(event.payload.as_ref())
            .expect("decode liveness verdict")
            .kind,
        Some(tc::task_event::Kind::Unhealthy(_))
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if active
                .get(key)
                .await
                .expect("read active cleanup")
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("settled active generation is deleted");
    cancellation.cancel();
    handle.await.expect("Conductor liveness drain stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_thousand_markers_coalesce_without_pickup_or_index_growth() {
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    tickr_conductor::all_nats_formation::admit_and_provision(&nats)
        .await
        .expect("all-NATS formation");
    let js = jetstream::new(nats.clone());
    let mut pickup_stream = js
        .get_stream(format!("KV_{TASK_PICKUP_BUCKET}"))
        .await
        .expect("pickup stream");
    let mut active_stream = js
        .get_stream(format!("KV_{TASK_PICKUP_ACTIVE_BUCKET}"))
        .await
        .expect("active-index stream");
    let cancellation = CancellationToken::new();
    let handle = tokio::spawn(drain_attempt_outcomes(
        nats.clone(),
        None,
        cancellation.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if active_stream
                .info()
                .await
                .expect("watcher stream state")
                .state
                .consumer_count
                == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("active watcher starts");
    let pickup_before = pickup_stream
        .info()
        .await
        .expect("pickup baseline")
        .state
        .clone();
    let active_before = active_stream
        .info()
        .await
        .expect("active baseline")
        .state
        .clone();

    futures::stream::iter(0..10_000_u32)
        .for_each_concurrent(Some(256), |_| {
            let js = js.clone();
            async move {
                js.publish(
                    format!("$KV.{LIVENESS_BUCKET}.marker-burst"),
                    Vec::new().into(),
                )
                .await
                .expect("publish advisory marker")
                .await
                .expect("store advisory marker");
            }
        })
        .await;
    let liveness_stream = js
        .get_stream(format!("KV_{LIVENESS_BUCKET}"))
        .await
        .expect("liveness marker stream");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let info = liveness_stream
                .consumer_info(LIVENESS_MARKER_CONSUMER)
                .await
                .expect("marker consumer state");
            if info.num_pending == 0 && info.num_ack_pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all advisory markers settle");
    assert_eq!(
        pickup_stream
            .info()
            .await
            .expect("pickup after marker burst")
            .state,
        pickup_before
    );
    assert_eq!(
        active_stream
            .info()
            .await
            .expect("active index after marker burst")
            .state,
        active_before
    );

    cancellation.cancel();
    handle.await.expect("Conductor liveness drain stops");
    assert_eq!(
        active_stream
            .info()
            .await
            .expect("active watcher cleanup")
            .state
            .consumer_count,
        0
    );
    assert_eq!(
        pickup_stream
            .info()
            .await
            .expect("pickup consumer cleanup")
            .state
            .consumer_count,
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outcome_sweep_advances_beyond_each_bounded_batch() {
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    tickr_conductor::all_nats_formation::admit_and_provision(&nats)
        .await
        .expect("all-NATS formation");
    let consumer = task_event_consumer(&nats)
        .await
        .expect("TaskEvent consumer");
    let js = jetstream::new(nats.clone());
    let pickup = js
        .get_key_value(TASK_PICKUP_BUCKET)
        .await
        .expect("pickup outcome bucket");

    let mut expected = Vec::new();
    for sequence in 1..=65 {
        let task = dispatch();
        let key = format!("dispatch.{sequence}");
        let event = completed_event(&task);
        let mut record = TaskPickupRecord {
            dispatch_key: key.clone(),
            payload: task.encode_to_vec(),
            pickup_generation: 1,
            owner: "executor-one".to_owned(),
            liveness_deadline_ms: i64::MAX,
            assigned_event: vec![1],
            assigned_staged: true,
            liveness_armed: LivenessArmState::Armed,
            source_completed: SourceAckState::Completed,
            started_event: Some(vec![2]),
            terminal: None,
            rejected_reason: None,
        };
        assert_eq!(
            record.elect(
                &key,
                1,
                "executor-one",
                AttemptOutcome::ProcessExitedSuccess,
                &event,
            ),
            ElectionDecision::Won
        );
        if sequence <= 64 {
            record
                .terminal
                .as_mut()
                .expect("terminal election")
                .event_enqueued = true;
        } else {
            expected = event;
        }
        pickup
            .create(
                &key,
                serde_json::to_vec(&record).expect("encode record").into(),
            )
            .await
            .expect("stage terminal pickup");
    }

    let cycle = CancellationToken::new();
    let handle = tokio::spawn(drain_attempt_outcomes(nats.clone(), None, cycle.clone()));
    let staged = pull_one(&consumer).await;
    assert_eq!(staged.payload.as_ref(), expected.as_slice());
    staged.ack().await.expect("ack staged terminal TaskEvent");

    let recovered = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let value = pickup
                .get("dispatch.65")
                .await
                .expect("read pending terminal")
                .expect("pending terminal remains durable");
            let record: TaskPickupRecord =
                serde_json::from_slice(&value).expect("decode pending terminal");
            if record
                .terminal
                .as_ref()
                .is_some_and(|terminal| terminal.event_enqueued)
            {
                break record;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("bounded sweep reaches the next batch");
    assert_eq!(
        recovered
            .terminal
            .expect("terminal remains durable")
            .outcome,
        AttemptOutcome::ProcessExitedSuccess
    );

    cycle.cancel();
    handle.await.expect("Conductor outcome drain stops");
}
