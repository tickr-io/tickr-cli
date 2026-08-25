//! Real-NATS integration test for `nats_ingress`.
//!
//! Spins up an ephemeral Postgres (for the conductor's `workflows` table)
//! and an ephemeral NATS-with-JetStream (for the ingress subject + the
//! idempotency cache + the ctx-scope captures bucket). Publishes a v=1
//! Trigger envelope onto `tickr.external.signals`, runs the translator,
//! and asserts the wire `Signal::Trigger` arrives on a test relay channel.
//!
//! Requires Docker running (testcontainers). Skipped automatically when
//! Docker isn't available — the connection failure is the skip marker.

#![cfg(not(madsim))]

mod common;

use async_nats::jetstream;
use async_trait::async_trait;
use prost::Message;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_conductor::nats_ingress::{self, RelaySendOutcome, RelaySender};
use tickr_conductor::relay::record_relay_settlement;
use tickr_migrations::backend::{ReadOnlyRepositoryBundle, WriterRepositoryBundle};
use tickr_proto::codec::definition::definition_proto_to_json;
use tickr_proto::signal as sp;
use tickr_proto::workflow as wf;
use tickr_proto::{EntityType, RelayDelivery, RelaySettlement, RelaySettlementState};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

async fn start_nats_with_url() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    async_nats::Client,
    String,
)> {
    let cmd = NatsServerCmd::default().with_jetstream();
    let container = match Nats::default().with_cmd(&cmd).start().await {
        Ok(container) => container,
        Err(error) => {
            eprintln!("skipping: NATS testcontainer unavailable: {error}");
            return None;
        }
    };
    let port = container.get_host_port_ipv4(4222).await.ok()?;
    let url = format!("nats://127.0.0.1:{port}");
    for _ in 0..20 {
        if let Ok(client) = async_nats::connect(&url).await {
            return Some((container, client, url));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("nats connect");
}

async fn start_nats() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    async_nats::Client,
)> {
    start_nats_with_url()
        .await
        .map(|(container, client, _)| (container, client))
}

async fn start_postgres_with_migrations() -> Option<(common::DbGuard, sqlx::PgPool)> {
    common::test_db().await
}

async fn insert_workflow(pool: &sqlx::PgPool, workflow: &wf::WorkflowDefinition) {
    let definition = definition_proto_to_json(workflow).expect("encode proto definition");
    sqlx::query(
        "INSERT INTO workflows (id, version, namespace, slug, name, status, content_hash, cosmetic_hash, definition, nickel_source)
         VALUES ($1, $2, 'default', 'wf', $3, 'Ready', 'testhash', 'testcos', $4, '')",
    )
    .bind(Uuid::parse_str(&workflow.id).expect("workflow id"))
    .bind(workflow.version)
    .bind(&workflow.name)
    .bind(definition)
    .execute(pool)
    .await
    .expect("insert workflow row");
}

fn empty_workflow(name: &str) -> wf::WorkflowDefinition {
    wf::WorkflowDefinition {
        id: Uuid::new_v4().to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("test").to_string(),
        namespace: "default".to_string(),
        slug: name.to_string(),
        name: name.to_string(),
        ..Default::default()
    }
}

/// Capturing relay sender for tests. Each test instantiates its own and
/// passes it into `run_translator_with_sender`, so parallel tests don't
/// race on a shared global.
struct CapturingRelaySender {
    tx: mpsc::Sender<sp::Signal>,
}

#[async_trait]
impl RelaySender for CapturingRelaySender {
    async fn try_send(&self, signal: &sp::Signal) -> RelaySendOutcome {
        match self.tx.try_send(signal.clone()) {
            Ok(()) => RelaySendOutcome::Sent,
            Err(mpsc::error::TrySendError::Full(_)) => RelaySendOutcome::Saturated,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                RelaySendOutcome::Error(anyhow::anyhow!("test channel closed"))
            }
        }
    }
}

/// Captures both root Signals and Wakeup-synthesized Signals without using the
/// process-global relay sender. The direct `run_event_consumer` coverage below
/// therefore remains isolated when this integration-test binary runs in
/// parallel.
struct CapturingActivityRelaySender {
    tx: mpsc::Sender<sp::Signal>,
}

impl CapturingActivityRelaySender {
    fn capture(&self, signal: &sp::Signal) -> RelaySendOutcome {
        match self.tx.try_send(signal.clone()) {
            Ok(()) => RelaySendOutcome::Sent,
            Err(mpsc::error::TrySendError::Full(_)) => RelaySendOutcome::Saturated,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                RelaySendOutcome::Error(anyhow::anyhow!("test channel closed"))
            }
        }
    }
}

#[async_trait]
impl RelaySender for CapturingActivityRelaySender {
    async fn try_send(&self, signal: &sp::Signal) -> RelaySendOutcome {
        self.capture(signal)
    }

    async fn try_send_wakeup_signal(&self, signal: &sp::Signal) -> RelaySendOutcome {
        self.capture(signal)
    }
}

async fn spawn_real_nats_event_consumer(
    nats: &async_nats::Client,
    repositories: Arc<WriterRepositoryBundle>,
    relay_sender: Arc<dyn RelaySender>,
) -> (
    CancellationToken,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let event_ingress = Arc::new(
        nats_ingress::NatsEventIngress::connect(nats)
            .await
            .expect("connect real NATS Event ingress"),
    );
    let ingress_coordinator = event_ingress.ingress_coordinator();
    let working_set = Arc::new(nats_ingress::NatsIngressWorkingSet::new(nats.clone()));
    let shutdown = CancellationToken::new();
    let consumer = tokio::spawn(nats_ingress::run_event_consumer(
        event_ingress,
        ingress_coordinator,
        repositories,
        working_set,
        relay_sender,
        shutdown.clone(),
    ));
    (shutdown, consumer)
}

async fn wait_for_settled_activity_event(
    reader: &ReadOnlyRepositoryBundle,
    idempotency_key: &str,
) -> Uuid {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let events = reader
                .activity_events_page(None, None, 100)
                .await
                .expect("read Activity Events");
            if let Some(event) = events.items.iter().find(|event| {
                event.idempotency_key.as_deref() == Some(idempotency_key)
                    && event.state == "Settled"
            }) {
                return event.event_id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Activity Event did not settle")
}

/// Always-saturated relay sender for the buffer-saturation NAK test. Returns
/// `Saturated` every time so the translator must NAK rather than ack.
struct AlwaysSaturatedSender;

#[async_trait]
impl RelaySender for AlwaysSaturatedSender {
    async fn try_send(&self, _signal: &sp::Signal) -> RelaySendOutcome {
        RelaySendOutcome::Saturated
    }
}

/// Slice 01 acceptance: a v=1 Trigger envelope published to the subject
/// flows through the translator into a forwarded `Signal::Trigger` on the
/// relay outbound channel. No captures declared, no inputs sent — the
/// minimal end-to-end happy path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_envelope_flows_end_to_end() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    // Register a workflow row so the translator's lookup succeeds.
    let workflow = empty_workflow("nats-ingress-test-trigger");
    let workflow_id = Uuid::parse_str(&workflow.id).expect("workflow id");
    insert_workflow(&pool, &workflow).await;

    // Capturing relay sender so the translator's forwarded Signal is
    // observable without the global relay channel and without standing up
    // the full gRPC streaming connection. Per-test instance avoids the
    // race other parallel tests would otherwise create on a process-wide
    // sender slot.
    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    // Spawn the translator. It creates the stream + consumer if absent on
    // its first iteration, then waits for messages.
    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    // Wait for the translator to create the stream + consumer before
    // publishing. A short poll is reliable: `init_stream_and_consumer`
    // returns on the first translator-loop iteration, well under 1s.
    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready, "translator must create the JetStream stream");

    // Publish a v=1 Trigger envelope.
    let idempotency_key = format!("ext-test-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": idempotency_key,
        "workflow_id": workflow_id.to_string(),
    });
    let bytes = serde_json::to_vec(&envelope).expect("encode envelope");

    js.publish(nats_ingress::SUBJECT, bytes.into())
        .await
        .expect("publish envelope")
        .await
        .expect("publish ack");

    // Receive the forwarded signal. The translator's processing chain is
    // non-trivial (idempotency cache, captures extraction, Postgres + NATS
    // writes), so a generous deadline absorbs container startup jitter
    // without giving false confidence on a hang.
    let signal = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
        .await
        .expect("relay receives the forwarded signal within deadline")
        .expect("channel still open");

    assert_eq!(
        signal.idempotency_key.as_deref(),
        Some(idempotency_key.as_str())
    );
    match signal.variant {
        Some(sp::signal::Variant::Trigger(t)) => {
            assert_eq!(t.workflow_id, workflow_id.to_string());
            assert!(t.scheduled_at.is_none());
            // External NATS-ingress path stamps the wire source so the
            // server records `External` provenance on the resulting instance.
            match t.source.and_then(|s| s.source) {
                Some(sp::trigger_source::Source::External(e)) => {
                    assert_eq!(
                        e.subject,
                        tickr_proto::coord::all_nats::EVENT_INGRESS_SUBJECT
                    );
                }
                other => panic!("expected TriggerSource::External, got {:?}", other),
            }
        }
        other => panic!("expected Signal::Trigger, got {:?}", other),
    }
    let activity_signal_id = Uuid::parse_str(&signal.signal_id).expect("Activity Signal UUID");
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool_arc.as_ref().clone());
    let activity_signal = reader
        .activity_signal(activity_signal_id)
        .await
        .unwrap()
        .expect("translated Trigger Activity Signal");
    let activity_event = reader
        .activity_event(activity_signal.event_id.expect("External Event parent"))
        .await
        .unwrap()
        .expect("acquired NATS Activity Event");
    assert_eq!(activity_event.transport, "Nats");
    assert_eq!(activity_event.state, "Settled");
    assert_eq!(activity_event.result.as_deref(), Some("Translated"));
    assert_eq!(activity_signal.variant, "Trigger");
    assert_eq!(activity_signal.source_kind, "ExternalEvent");
    assert_eq!(activity_signal.state, "Dispatching");
    assert_eq!(activity_signal.result, None);
    assert_eq!(activity_signal.expected_effect_count, Some(1));

    shutdown.cancel();
    let _ = translator.await;
}

/// Stream + consumer creation is create-if-absent: a second translator
/// instance attaching to the same NATS server picks up the existing
/// stream and consumer rather than failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_and_consumer_creation_is_idempotent() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    // First init: should create the stream + consumer.
    let _ = nats_ingress::init_stream_and_consumer(&nats)
        .await
        .expect("first init creates");

    // Second init: must succeed against the existing stream + consumer.
    let _ = nats_ingress::init_stream_and_consumer(&nats)
        .await
        .expect("second init reuses");

    // Sanity: the stream + consumer exist.
    let js = jetstream::new(nats.clone());
    js.get_stream(nats_ingress::STREAM_NAME)
        .await
        .expect("stream exists");

    drop(pool);
}

/// Slice 02 acceptance: a v=1 Cancel envelope flows end-to-end producing
/// a `Signal::Cancel` on the relay outbound channel with the expected
/// target / reason / note fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_envelope_flows_end_to_end() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let instance_id = Uuid::new_v4();
    let idempotency_key = format!("ext-cancel-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Cancel",
        "idempotency_key": idempotency_key,
        "target": { "Instance": { "workflow_instance_id": instance_id.to_string(), "node_id": null } },
        "reason": { "UserRequested": { "actor": "alice" } },
        "note": "operator cancel",
    });
    let bytes = serde_json::to_vec(&envelope).expect("encode envelope");

    js.publish(nats_ingress::SUBJECT, bytes.into())
        .await
        .expect("publish envelope")
        .await
        .expect("publish ack");

    let signal = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
        .await
        .expect("relay receives the forwarded signal within deadline")
        .expect("channel still open");

    assert_eq!(
        signal.idempotency_key.as_deref(),
        Some(idempotency_key.as_str())
    );
    match signal.variant {
        Some(sp::signal::Variant::Cancel(c)) => {
            match c.target.and_then(|t| t.addressing) {
                Some(sp::target::Addressing::Instance(i)) => {
                    assert_eq!(i.workflow_instance_id, instance_id.to_string());
                    assert_eq!(i.node_id, None);
                }
                other => panic!("expected Target::Instance, got {:?}", other),
            }
            match c.reason.and_then(|r| r.reason) {
                Some(sp::cancel_reason::Reason::UserRequested(u)) => {
                    assert_eq!(u.actor.as_deref(), Some("alice"));
                }
                other => panic!("expected UserRequested, got {:?}", other),
            }
            assert_eq!(c.note.as_deref(), Some("operator cancel"));
        }
        other => panic!("expected Signal::Cancel, got {:?}", other),
    }
    let activity_signal_id = Uuid::parse_str(&signal.signal_id).expect("Activity Signal UUID");
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool_arc.as_ref().clone());
    let activity_signal = reader
        .activity_signal(activity_signal_id)
        .await
        .unwrap()
        .expect("translated Cancel Activity Signal");
    let activity_event = reader
        .activity_event(activity_signal.event_id.expect("External Event parent"))
        .await
        .unwrap()
        .expect("acquired NATS Activity Event");
    assert_eq!(activity_event.transport, "Nats");
    assert_eq!(activity_event.result.as_deref(), Some("Translated"));
    assert_eq!(activity_signal.variant, "Cancel");
    assert_eq!(activity_signal.source_kind, "ExternalEvent");
    assert_eq!(activity_signal.state, "Dispatching");
    assert_eq!(activity_signal.expected_effect_count, Some(1));

    shutdown.cancel();
    let _ = translator.await;
}

/// External Cancel redelivery is absorbed by the NATS idempotency bucket.
/// The duplicate performs no SQL-backed Signal audit write and produces no
/// second relay effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_redelivery_uses_nats_idempotency_without_sql_or_second_relay() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let instance_id = Uuid::new_v4();
    let idempotency_key = format!("ext-cancel-redelivery-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Cancel",
        "idempotency_key": idempotency_key,
        "target": { "Instance": { "workflow_instance_id": instance_id.to_string(), "node_id": null } },
        "reason": { "UserRequested": { "actor": "alice" } },
        "note": "operator cancel",
    });
    let bytes = serde_json::to_vec(&envelope).expect("encode envelope");

    // First publish → Fresh → forward.
    js.publish(nats_ingress::SUBJECT, bytes.clone().into())
        .await
        .expect("publish 1")
        .await
        .expect("publish 1 ack");
    let first = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
        .await
        .expect("first arrival forwarded")
        .expect("channel still open");
    let first_signal_id = first.signal_id;

    let dedup_baseline = nats_ingress::signals_deduplicated();

    // Second publish with byte-identical payload → Deduplicated → no forward.
    js.publish(nats_ingress::SUBJECT, bytes.into())
        .await
        .expect("publish 2")
        .await
        .expect("publish 2 ack");

    let second = tokio::time::timeout(Duration::from_millis(750), relay_rx.recv()).await;
    assert!(
        second.is_err(),
        "second publish must NOT produce a second relay forward (got {:?}, first was {})",
        second,
        first_signal_id
    );

    // Dedup counter increments past baseline.
    let mut dedup_bumped = false;
    for _ in 0..50 {
        if nats_ingress::signals_deduplicated() > dedup_baseline {
            dedup_bumped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        dedup_bumped,
        "signals_deduplicated counter must increment for duplicate envelope"
    );
    let sql_signal_rows: i64 = sqlx::query_scalar(
        "SELECT
            (SELECT COUNT(*) FROM signal_cancels)
          + (SELECT COUNT(*) FROM signal_captures)
          + (SELECT COUNT(*) FROM signal_wakeups)",
    )
    .fetch_one(pool_arc.as_ref())
    .await
    .expect("read SQL-backed Signal audit counts");
    assert_eq!(
        sql_signal_rows, 0,
        "external Cancel delivery and redelivery must not touch SQL-backed Signal state"
    );

    shutdown.cancel();
    let _ = translator.await;
}

/// Slice 02 acceptance: same idempotency_key + different payload returns
/// the Collision outcome — the second arrival is dropped, the matching
/// counter increments, no relay forward.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collision_envelope_drops_with_counter_and_no_forward() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let workflow_a = empty_workflow("nats-ingress-test-collision-a");
    let workflow_b = empty_workflow("nats-ingress-test-collision-b");
    let wid_a = Uuid::parse_str(&workflow_a.id).expect("workflow id");
    let wid_b = Uuid::parse_str(&workflow_b.id).expect("workflow id");
    insert_workflow(&pool, &workflow_a).await;
    insert_workflow(&pool, &workflow_b).await;

    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let idempotency_key = format!("ext-collision-{}", Uuid::new_v4());

    // First publish targeting workflow A.
    let env_a = json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": idempotency_key,
        "workflow_id": wid_a.to_string(),
    });
    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&env_a).unwrap().into(),
    )
    .await
    .expect("publish A")
    .await
    .expect("publish A ack");
    let _first = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
        .await
        .expect("first arrival forwarded")
        .expect("channel still open");

    let collision_baseline = nats_ingress::signals_dropped_idempotency_collision();

    // Second publish: same key, different payload (targets workflow B).
    let env_b = json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": idempotency_key,
        "workflow_id": wid_b.to_string(),
    });
    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&env_b).unwrap().into(),
    )
    .await
    .expect("publish B")
    .await
    .expect("publish B ack");

    let mut collision_bumped = false;
    for _ in 0..50 {
        if nats_ingress::signals_dropped_idempotency_collision() > collision_baseline {
            collision_bumped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        collision_bumped,
        "signals_dropped_idempotency_collision counter must increment for collision"
    );

    let forwarded = tokio::time::timeout(Duration::from_millis(750), relay_rx.recv()).await;
    assert!(
        forwarded.is_err(),
        "collision must NOT produce a relay forward (got {:?})",
        forwarded
    );

    shutdown.cancel();
    let _ = translator.await;
}

/// A v=1 Wakeup envelope with no waits-on-signal subscribers parses,
/// runs the idempotency check, writes the audit row, and acks without
/// forwarding any wire signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wakeup_envelope_with_no_subscribers_acks_without_forwarding() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    // Wire the global relay channel — the translator's
    // `DefaultRelaySender` forwards through it. The capturing sender is
    // for the trigger/cancel paths and stays unused here.
    let (relay_global_tx, mut relay_global_rx) =
        mpsc::channel::<tickr_proto::ConductorRelayMessage>(32);
    tickr_conductor::relay::init_relay_tx(relay_global_tx).await;

    let (relay_tx, _relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let instance_id = Uuid::new_v4();
    let idempotency_key = format!("ext-wakeup-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Wakeup",
        "idempotency_key": idempotency_key,
        "name": format!("no-subscribers-{}", Uuid::new_v4()),
        "target": { "Instance": { "workflow_instance_id": instance_id.to_string(), "node_id": null } },
        "payload": { "order_id": "C-123" },
    });

    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&envelope).unwrap().into(),
    )
    .await
    .expect("publish wakeup")
    .await
    .expect("publish wakeup ack");

    // No subscribers → no Trigger forwarded → relay channel stays empty.
    let nothing_forwarded =
        tokio::time::timeout(Duration::from_secs(2), relay_global_rx.recv()).await;
    assert!(
        matches!(&nothing_forwarded, Err(_) | Ok(None)),
        "no subscribers must not surface any wire signal (got {:?})",
        nothing_forwarded
    );
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool_arc.as_ref().clone());
    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 1);
    assert_eq!(events.items[0].transport, "Nats");
    assert_eq!(events.items[0].result.as_deref(), Some("Translated"));
    let signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(signals.matching_count, 1);
    assert_eq!(signals.items[0].variant, "Wakeup");
    assert_eq!(signals.items[0].source_kind, "ExternalEvent");
    assert_eq!(signals.items[0].state, "Settled");
    assert_eq!(signals.items[0].result.as_deref(), Some("NoEffect"));
    assert_eq!(signals.items[0].expected_effect_count, Some(0));

    shutdown.cancel();
    let _ = translator.await;
}

/// A v=1 Wakeup envelope with two Workflow matches and one Edge match crosses
/// the real NATS handler as one authoritative Wakeup Activity Signal with three
/// typed planned effects. All synthesized operations retain that Signal UUID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wakeup_envelope_with_subscriber_forwards_trigger() {
    use std::collections::HashSet;
    use tickr_conductor::gate_index_lifecycle::gate_index;
    use tickr_conductor::waits_on_signal_lifecycle::{
        apply_workflow_state, signal_subscription_index,
    };
    use tickr_proto::workflow as wf;

    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let (relay_global_tx, mut relay_global_rx) =
        mpsc::channel::<tickr_proto::ConductorRelayMessage>(32);
    tickr_conductor::relay::init_relay_tx(relay_global_tx).await;

    let (relay_tx, _relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    // Register a subscriber into the conductor's in-process index.
    let signal_name = format!("nats-paid-{}", Uuid::new_v4());
    let wf = wf::WorkflowDefinition {
        id: Uuid::new_v4().to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("test").to_string(),
        namespace: "default".to_string(),
        slug: "nats-sub".to_string(),
        name: "nats-sub".to_string(),
        trigger: Some(wf::Trigger {
            kind: Some(wf::trigger::Kind::WaitsOnSignal(wf::WaitsOnSignalConfig {
                signal_name: signal_name.clone(),
                predicate: None,
                captures: vec![],
            })),
        }),
        ..Default::default()
    };
    apply_workflow_state(&wf).expect("register subscriber");
    let workflow_id = Uuid::parse_str(&wf.id).expect("workflow id");
    let second_wf = wf::WorkflowDefinition {
        id: Uuid::new_v4().to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("test").to_string(),
        namespace: "default".to_string(),
        slug: "nats-sub-two".to_string(),
        name: "nats-sub-two".to_string(),
        trigger: Some(wf::Trigger {
            kind: Some(wf::trigger::Kind::WaitsOnSignal(wf::WaitsOnSignalConfig {
                signal_name: signal_name.clone(),
                predicate: None,
                captures: vec![],
            })),
        }),
        ..Default::default()
    };
    apply_workflow_state(&second_wf).expect("register second subscriber");
    let second_workflow_id = Uuid::parse_str(&second_wf.id).expect("workflow id");
    let workflow_instance_id = Uuid::new_v4();
    let edge_id = Uuid::new_v4();
    gate_index()
        .register(workflow_instance_id, edge_id, &signal_name, None, vec![])
        .expect("register dispatched Edge");

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let idempotency_key = format!("ext-wakeup-fanout-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Wakeup",
        "idempotency_key": idempotency_key,
        "name": signal_name,
        "target": null,
        "payload": { "x": 1 },
    });

    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&envelope).unwrap().into(),
    )
    .await
    .expect("publish wakeup")
    .await
    .expect("publish wakeup ack");

    let mut workflow_targets = HashSet::new();
    let mut gate_target = None;
    let mut activity_signal_ids = HashSet::new();
    for _ in 0..3 {
        let msg = tokio::time::timeout(Duration::from_secs(10), relay_global_rx.recv())
            .await
            .expect("NATS Wakeup fan-out crosses relay")
            .expect("relay channel still open");
        assert_eq!(msg.entity_type, EntityType::RelayDelivery as i32);
        let delivery =
            RelayDelivery::decode(msg.payload.as_slice()).expect("decode Wakeup relay delivery");
        record_relay_settlement(&RelaySettlement {
            effect_id: delivery.effect_id.clone(),
            source_adapter: delivery.source_adapter.clone(),
            effect_kind: delivery.effect_kind,
            state: RelaySettlementState::Applied as i32,
            domain_result: None,
        })
        .expect("settle Wakeup relay delivery");
        if delivery.effect_kind == EntityType::Signal as i32 {
            let signal = sp::Signal::decode(delivery.payload.as_slice()).expect("decode Trigger");
            activity_signal_ids.insert(Uuid::parse_str(&signal.signal_id).unwrap());
            match signal.variant {
                Some(sp::signal::Variant::Trigger(trigger)) => {
                    workflow_targets.insert(Uuid::parse_str(&trigger.workflow_id).unwrap());
                    match trigger.source.and_then(|source| source.source) {
                        Some(sp::trigger_source::Source::Wakeup(wakeup)) => {
                            assert_eq!(wakeup.name, signal_name);
                        }
                        other => panic!("expected Wakeup source, got {other:?}"),
                    }
                }
                other => panic!("expected Trigger variant, got {other:?}"),
            }
        } else if delivery.effect_kind == EntityType::GateOutcome as i32 {
            let outcome =
                sp::GateOutcome::decode(delivery.payload.as_slice()).expect("decode GateOutcome");
            activity_signal_ids.insert(Uuid::parse_str(&outcome.signal_id).unwrap());
            gate_target = Some((
                Uuid::parse_str(&outcome.workflow_instance_id).unwrap(),
                Uuid::parse_str(&outcome.edge_id).unwrap(),
            ));
        } else {
            panic!(
                "unexpected Wakeup relay effect kind {}",
                delivery.effect_kind
            );
        }
    }
    assert_eq!(
        workflow_targets,
        HashSet::from([workflow_id, second_workflow_id])
    );
    assert_eq!(gate_target, Some((workflow_instance_id, edge_id)));
    assert_eq!(activity_signal_ids.len(), 1);
    let activity_signal_id = *activity_signal_ids.iter().next().unwrap();
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool_arc.as_ref().clone());
    let activity_signal = reader
        .activity_signal(activity_signal_id)
        .await
        .unwrap()
        .expect("one authoritative Wakeup Activity Signal");
    assert_eq!(activity_signal.variant, "Wakeup");
    assert_eq!(activity_signal.source_kind, "ExternalEvent");
    assert_eq!(activity_signal.state, "Dispatching");
    assert_eq!(activity_signal.result, None);
    assert_eq!(activity_signal.expected_effect_count, Some(3));
    let effects = reader.activity_effects(activity_signal_id).await.unwrap();
    assert_eq!(effects.len(), 3);
    assert_eq!(
        effects
            .iter()
            .filter(|effect| effect.kind == "Trigger")
            .filter_map(|effect| effect.workflow_id)
            .collect::<HashSet<_>>(),
        HashSet::from([workflow_id, second_workflow_id])
    );
    let gate_effect = effects
        .iter()
        .find(|effect| effect.kind == "GateOutcome")
        .expect("planned Edge effect");
    assert_eq!(gate_effect.target_kind.as_deref(), Some("Edge"));
    assert_eq!(gate_effect.workflow_instance_id, Some(workflow_instance_id));
    assert_eq!(gate_effect.edge_id, Some(edge_id));

    signal_subscription_index().unregister(workflow_id);
    signal_subscription_index().unregister(second_workflow_id);
    shutdown.cancel();
    let _ = translator.await;
}

/// Slice 03 acceptance: when the relay outbound buffer is saturated, the
/// translator NAKs the NATS message (so NATS holds + redelivers) and
/// increments `signals_relay_outbound_saturation`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_relay_buffer_results_in_nak_with_counter() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    // Use a workflow with no captures so the trigger path doesn't fail on
    // a Postgres write before reaching the relay-send step.
    let workflow = empty_workflow("nats-ingress-test-saturation");
    let workflow_id = Uuid::parse_str(&workflow.id).expect("workflow id");
    insert_workflow(&pool, &workflow).await;

    // Always-saturated sender so every relay forward returns `Saturated`.
    let sender = Arc::new(AlwaysSaturatedSender);

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let idempotency_key = format!("ext-saturate-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": idempotency_key,
        "workflow_id": workflow_id.to_string(),
    });

    let saturation_baseline = nats_ingress::signals_relay_outbound_saturation();

    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&envelope).unwrap().into(),
    )
    .await
    .expect("publish trigger")
    .await
    .expect("publish ack");

    // The translator should detect saturation, NAK, and increment the
    // counter. Wait for the bump.
    let mut counter_bumped = false;
    for _ in 0..50 {
        if nats_ingress::signals_relay_outbound_saturation() > saturation_baseline {
            counter_bumped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        counter_bumped,
        "signals_relay_outbound_saturation counter must increment on saturation"
    );
    let mut stream = js
        .get_stream(nats_ingress::STREAM_NAME)
        .await
        .expect("ingress stream");
    assert_eq!(
        stream.info().await.unwrap().state.messages,
        1,
        "source acknowledgement must remain withheld across the relay gap"
    );
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool_arc.as_ref().clone());
    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    let signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 1);
    assert_eq!(events.items[0].state, "Settled");
    assert_eq!(events.items[0].result.as_deref(), Some("Translated"));
    assert_eq!(signals.matching_count, 1);
    assert_eq!(signals.items[0].state, "Dispatching");
    assert_eq!(signals.items[0].result, None);
    assert_eq!(signals.items[0].expected_effect_count, Some(1));

    shutdown.cancel();
    let _ = translator.await;
}

/// Malformed envelope is rejected (log + ack) and the matching counter
/// increments. The translator does not forward anything to the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_envelope_increments_rejection_counter_and_does_not_forward() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });

    let shutdown = CancellationToken::new();
    let pool_arc = Arc::new(pool);
    let translator_nats = nats.clone();
    let translator_shutdown = shutdown.clone();
    let translator_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let translator = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            translator_nats,
            translator_repositories,
            sender,
            translator_shutdown,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    let baseline = nats_ingress::rejected_malformed_json();
    js.publish(nats_ingress::SUBJECT, b"{not json".to_vec().into())
        .await
        .expect("publish raw bytes")
        .await
        .expect("publish ack");

    // The translator should process and reject without forwarding. We can't
    // race-free assert against the process-global counter (other tests may
    // be incrementing it concurrently), but we can wait until the counter
    // has bumped past the baseline value we captured before publishing —
    // the absolute counter is per-process but the delta from a captured
    // baseline is monotone, so any bump signals the rejection happened.
    let mut counter_bumped = false;
    for _ in 0..50 {
        if nats_ingress::rejected_malformed_json() > baseline {
            counter_bumped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        counter_bumped,
        "rejected_malformed_json counter must increment past baseline"
    );

    // No forward to this test's capturing sender should have happened —
    // the translator only sees messages on this test's NATS server, and
    // the only message published was malformed.
    let forwarded = tokio::time::timeout(Duration::from_millis(500), relay_rx.recv()).await;
    assert!(
        forwarded.is_err(),
        "no relay forward expected for malformed envelope (got {:?})",
        forwarded
    );

    shutdown.cancel();
    let _ = translator.await;
}

/// Slice 01 AC: the translator-loop survives a conductor restart cleanly
/// — pending messages on the subject are picked up on next startup. The
/// durable consumer (`tickr-conductor-external`) persists across translator
/// restarts; messages published while the first translator is down land in
/// the JetStream stream (WorkQueue retention) and the second translator's
/// pull subscription consumes them on next startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn translator_restart_picks_up_pending_messages() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let workflow = empty_workflow("nats-restart");
    let workflow_id = Uuid::parse_str(&workflow.id).expect("workflow id");
    insert_workflow(&pool, &workflow).await;
    let pool_arc = Arc::new(pool);

    // Round 1: T1 starts, creates the durable consumer + stream, drains
    // anything pending, then shuts down. The consumer persists in NATS.
    let (t1_tx, mut t1_rx) = mpsc::channel::<sp::Signal>(32);
    let t1_sender = Arc::new(CapturingRelaySender { tx: t1_tx });
    let t1_shutdown = CancellationToken::new();
    let t1_nats = nats.clone();
    let t1_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let t1_shutdown_clone = t1_shutdown.clone();
    let t1 = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            t1_nats,
            t1_repositories,
            t1_sender,
            t1_shutdown_clone,
        )
        .await
    });

    let js = jetstream::new(nats.clone());
    let mut stream_ready = false;
    for _ in 0..50 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            stream_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(stream_ready);

    // Confirm T1 isn't seeing anything yet (clean state).
    let nothing_t1 = tokio::time::timeout(Duration::from_millis(500), t1_rx.recv()).await;
    assert!(nothing_t1.is_err(), "T1 should see no messages yet");

    // Tear T1 down. The durable consumer persists in NATS; the stream
    // retains anything published after this point until a consumer drains.
    t1_shutdown.cancel();
    let _ = t1.await;

    // Publish AFTER T1 is down. The message lands in the stream and waits
    // for the next consumer pull — proving the stream + consumer survive a
    // translator restart and pending work is held in flight.
    let idempotency_key = format!("ext-restart-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": idempotency_key,
        "workflow_id": workflow_id.to_string(),
    });
    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&envelope).unwrap().into(),
    )
    .await
    .expect("publish trigger to dormant subject")
    .await
    .expect("publish trigger ack");

    // Round 2: T2 starts and attaches to the same durable consumer. The
    // pending message is delivered on the first pull.
    let (t2_tx, mut t2_rx) = mpsc::channel::<sp::Signal>(32);
    let t2_sender = Arc::new(CapturingRelaySender { tx: t2_tx });
    let t2_shutdown = CancellationToken::new();
    let t2_nats = nats.clone();
    let t2_repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool_arc.as_ref().clone(),
    ));
    let t2_shutdown_clone = t2_shutdown.clone();
    let t2 = tokio::spawn(async move {
        nats_ingress::run_translator_with_sender(
            t2_nats,
            t2_repositories,
            t2_sender,
            t2_shutdown_clone,
        )
        .await
    });

    let signal = tokio::time::timeout(Duration::from_secs(10), t2_rx.recv())
        .await
        .expect("T2 picks up the pending envelope within deadline")
        .expect("channel still open");
    assert_eq!(
        signal.idempotency_key.as_deref(),
        Some(idempotency_key.as_str())
    );
    match signal.variant {
        Some(sp::signal::Variant::Trigger(t)) => {
            assert_eq!(t.workflow_id, workflow_id.to_string());
        }
        other => panic!("expected Trigger variant on restart, got {:?}", other),
    }

    t2_shutdown.cancel();
    let _ = t2.await;
}

/// A syntactically valid Trigger must acquire its durable reservation before a
/// missing Workflow becomes a permanent typed rejection. The NATS receipt is
/// acknowledged only after the rejected Activity Event is materialized, and a
/// terminal redelivery must reuse that Event identity without minting a Signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_event_consumer_materializes_typed_trigger_rejection_before_ack() {
    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let pool = Arc::new(pool);
    let repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool.as_ref().clone(),
    ));
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool.as_ref().clone());
    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(8);
    let (shutdown, consumer) = spawn_real_nats_event_consumer(
        &nats,
        repositories,
        Arc::new(CapturingActivityRelaySender { tx: relay_tx }),
    )
    .await;
    let js = jetstream::new(nats.clone());

    let idempotency_key = format!("nats-rejected-trigger-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": idempotency_key,
        "workflow_id": Uuid::new_v4(),
    });
    let bytes = serde_json::to_vec(&envelope).expect("encode rejected Trigger");
    js.publish(nats_ingress::SUBJECT, bytes.clone().into())
        .await
        .expect("publish rejected Trigger")
        .await
        .expect("persist rejected Trigger");

    let event_id = wait_for_settled_activity_event(&reader, &idempotency_key).await;
    let event = reader
        .activity_event(event_id)
        .await
        .unwrap()
        .expect("rejected Activity Event");
    assert_eq!(event.transport, "Nats");
    assert_eq!(event.state, "Settled");
    assert_eq!(event.result.as_deref(), Some("Rejected"));
    assert_eq!(event.rejection_reason.as_deref(), Some("WorkflowNotFound"));
    assert_eq!(
        reader.activity_signals_for_event(event_id).await.unwrap(),
        vec![],
        "post-acquisition rejection must not mint a child Activity Signal"
    );
    assert!(
        matches!(relay_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "permanently rejected Trigger must not reach the relay"
    );

    // The Activity settlement is observable before the source receipt reaches
    // its terminal ACK. Once ACKed, a byte-identical producer redelivery must
    // complete from the retained rejection proof without reminting lineage.
    wait_until_ingress_delivery_is_acked(&js).await;
    js.publish(nats_ingress::SUBJECT, bytes.into())
        .await
        .expect("publish terminal redelivery")
        .await
        .expect("persist terminal redelivery");
    wait_until_ingress_delivery_is_acked(&js).await;

    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 1);
    assert_eq!(events.items[0].event_id, event_id);
    assert_eq!(events.items[0].result.as_deref(), Some("Rejected"));
    assert_eq!(
        events.items[0].rejection_reason.as_deref(),
        Some("WorkflowNotFound")
    );
    assert_eq!(
        reader
            .activity_signals_page(None, None, 10)
            .await
            .unwrap()
            .matching_count,
        0,
        "terminal rejection redelivery must not mint a Signal or effects"
    );
    assert!(
        matches!(relay_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "terminal rejection redelivery must remain relay-silent"
    );

    shutdown.cancel();
    consumer
        .await
        .expect("join real NATS Event consumer")
        .expect("real NATS Event consumer");
}

/// One waits-on-signal match crosses the real NATS adapter and substrate-neutral
/// handler as one root Wakeup Activity Signal and exactly one Trigger effect.
/// The child remains Dispatching until authoritative downstream evidence exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_event_consumer_records_one_match_wakeup_root_and_exact_effect() {
    use tickr_conductor::waits_on_signal_lifecycle::{
        apply_workflow_state, signal_subscription_index,
    };

    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let signal_name = format!("nats-one-match-{}", Uuid::new_v4());
    let workflow = wf::WorkflowDefinition {
        id: Uuid::new_v4().to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("test").to_string(),
        namespace: "default".to_string(),
        slug: format!("one-match-{}", Uuid::new_v4()),
        name: "one-match".to_string(),
        version: 1,
        trigger: Some(wf::Trigger {
            kind: Some(wf::trigger::Kind::WaitsOnSignal(wf::WaitsOnSignalConfig {
                signal_name: signal_name.clone(),
                predicate: None,
                captures: vec![],
            })),
        }),
        ..Default::default()
    };
    apply_workflow_state(&workflow).expect("register one Wakeup subscriber");
    let workflow_id = Uuid::parse_str(&workflow.id).expect("workflow id");

    let pool = Arc::new(pool);
    let repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool.as_ref().clone(),
    ));
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool.as_ref().clone());
    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(8);
    let (shutdown, consumer) = spawn_real_nats_event_consumer(
        &nats,
        repositories,
        Arc::new(CapturingActivityRelaySender { tx: relay_tx }),
    )
    .await;
    let js = jetstream::new(nats.clone());

    let idempotency_key = format!("nats-wakeup-one-{}", Uuid::new_v4());
    let envelope = json!({
        "version": 1,
        "variant": "Wakeup",
        "idempotency_key": idempotency_key,
        "name": signal_name,
        "target": null,
        "payload": { "order_id": "one" },
    });
    js.publish(
        nats_ingress::SUBJECT,
        serde_json::to_vec(&envelope).unwrap().into(),
    )
    .await
    .expect("publish one-match Wakeup")
    .await
    .expect("persist one-match Wakeup");

    let relay_signal = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
        .await
        .expect("one Wakeup effect reaches relay")
        .expect("relay remains open");
    let root_signal_id =
        Uuid::parse_str(&relay_signal.signal_id).expect("stable Wakeup Activity Signal id");
    match relay_signal.variant {
        Some(sp::signal::Variant::Trigger(trigger)) => {
            assert_eq!(trigger.workflow_id, workflow_id.to_string());
            match trigger.source.and_then(|source| source.source) {
                Some(sp::trigger_source::Source::Wakeup(source)) => {
                    assert_eq!(source.name, signal_name);
                }
                other => panic!("expected Wakeup Trigger source, got {other:?}"),
            }
        }
        other => panic!("expected one synthesized Trigger, got {other:?}"),
    }

    let event_id = wait_for_settled_activity_event(&reader, &idempotency_key).await;
    wait_until_ingress_delivery_is_acked(&js).await;
    assert!(
        matches!(relay_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "one match must emit exactly one relay effect"
    );

    let event = reader
        .activity_event(event_id)
        .await
        .unwrap()
        .expect("Wakeup Activity Event");
    assert_eq!(event.transport, "Nats");
    assert_eq!(event.state, "Settled");
    assert_eq!(event.result.as_deref(), Some("Translated"));
    assert_eq!(event.rejection_reason, None);
    let children = reader.activity_signals_for_event(event_id).await.unwrap();
    assert_eq!(children.len(), 1, "one authoritative Wakeup root");
    let root = &children[0];
    assert_eq!(root.signal_id, root_signal_id);
    assert_eq!(root.variant, "Wakeup");
    assert_eq!(root.source_kind, "ExternalEvent");
    assert_eq!(root.state, "Dispatching");
    assert_eq!(root.result, None);
    assert_eq!(root.expected_effect_count, Some(1));
    assert_eq!(root.applied_effect_count, 0);
    let effects = reader.activity_effects(root.signal_id).await.unwrap();
    assert_eq!(effects.len(), 1);
    let effect = &effects[0];
    assert_eq!(effect.signal_id, root.signal_id);
    assert_eq!(effect.kind, "Trigger");
    assert_eq!(effect.target_kind.as_deref(), Some("Workflow"));
    assert_eq!(effect.target_id, Some(workflow_id));
    assert_eq!(effect.workflow_id, Some(workflow_id));
    assert_eq!(effect.workflow_instance_id, None);
    assert_eq!(effect.edge_id, None);
    assert_eq!(effect.server_event_id, None);
    assert_eq!(effect.server_event_occurred_at, None);
    assert_eq!(effect.authoritative_evidence_count, None);

    shutdown.cancel();
    consumer
        .await
        .expect("join real NATS Event consumer")
        .expect("real NATS Event consumer");
    signal_subscription_index().unregister(workflow_id);
}

/// External ByTag Cancels remain one authoritative root operation when
/// downstream fan-out reports either no matches or a positive match count.
/// SignalApplied evidence closes the one persisted ByTag effect, and duplicate
/// evidence plus terminal source redelivery cannot expand any cardinality.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_event_consumer_settles_external_bytag_roots_from_authoritative_evidence() {
    use std::collections::HashMap;

    let Some((_pg_container, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };

    let pool = Arc::new(pool);
    let repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(
        pool.as_ref().clone(),
    ));
    let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool.as_ref().clone());
    let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(8);
    let (shutdown, consumer) = spawn_real_nats_event_consumer(
        &nats,
        repositories.clone(),
        Arc::new(CapturingActivityRelaySender { tx: relay_tx }),
    )
    .await;
    let js = jetstream::new(nats.clone());
    let expected_filter = HashMap::from([
        ("environment".to_string(), "production".to_string()),
        ("team".to_string(), "payments".to_string()),
    ]);
    let mut roots = Vec::new();

    for (label, matched_count) in [("zero", 0_u32), ("positive", 7_u32)] {
        let idempotency_key = format!("nats-cancel-bytag-{label}-{}", Uuid::new_v4());
        let envelope = json!({
            "version": 1,
            "variant": "Cancel",
            "idempotency_key": idempotency_key,
            "target": { "ByTag": { "filter": expected_filter.clone() } },
            "reason": { "External": { "source": "incident-commander" } },
            "note": "cancel matching runs",
        });
        let bytes = serde_json::to_vec(&envelope).expect("encode ByTag Cancel");
        js.publish(nats_ingress::SUBJECT, bytes.clone().into())
            .await
            .expect("publish ByTag Cancel")
            .await
            .expect("persist ByTag Cancel");

        let relay_signal = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
            .await
            .expect("ByTag Cancel reaches relay")
            .expect("relay remains open");
        let root_signal_id =
            Uuid::parse_str(&relay_signal.signal_id).expect("stable Cancel Activity Signal id");
        assert_eq!(
            relay_signal.idempotency_key.as_deref(),
            Some(idempotency_key.as_str())
        );
        match relay_signal.variant {
            Some(sp::signal::Variant::Cancel(cancel)) => {
                match cancel.target.and_then(|target| target.addressing) {
                    Some(sp::target::Addressing::ByTag(target)) => {
                        assert_eq!(target.filter, expected_filter);
                    }
                    other => panic!("expected exact ByTag Cancel target, got {other:?}"),
                }
                match cancel.reason.and_then(|reason| reason.reason) {
                    Some(sp::cancel_reason::Reason::External(reason)) => {
                        assert_eq!(reason.source, "incident-commander");
                    }
                    other => panic!("expected External Cancel reason, got {other:?}"),
                }
                assert_eq!(cancel.note.as_deref(), Some("cancel matching runs"));
            }
            other => panic!("expected root Cancel Signal, got {other:?}"),
        }

        let event_id = wait_for_settled_activity_event(&reader, &idempotency_key).await;
        wait_until_ingress_delivery_is_acked(&js).await;
        roots.push((
            idempotency_key,
            bytes,
            event_id,
            root_signal_id,
            matched_count,
        ));
    }

    assert!(
        matches!(relay_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "two external Cancels must emit exactly two root relay Signals"
    );

    for (_, _, _, signal_id, matched_count) in &roots {
        let applied = sp::SignalApplied {
            signal_id: signal_id.to_string(),
            matched_count: *matched_count,
            workflow_instance_id: None,
            instance_admission_rejection: None,
        };
        assert_eq!(
            tickr_conductor::relay::persist_signal_applied_evidence(
                repositories.as_ref(),
                &applied,
            )
            .await
            .expect("persist authoritative SignalApplied evidence"),
            *signal_id
        );
    }

    let mut settled_snapshots = Vec::new();

    for (_, _, event_id, signal_id, matched_count) in &roots {
        let children = reader
            .activity_signals_for_event(*event_id)
            .await
            .expect("read Cancel roots");
        assert_eq!(children.len(), 1, "one authoritative Cancel root");
        assert_eq!(children[0].signal_id, *signal_id);

        let root = reader
            .activity_signal(*signal_id)
            .await
            .expect("read settled Cancel root")
            .expect("settled Cancel root");
        assert_eq!(root.state, "Settled");
        assert_eq!(
            root.result.as_deref(),
            Some(if *matched_count == 0 {
                "NoEffect"
            } else {
                "Applied"
            })
        );
        assert_eq!(root.expected_effect_count, Some(1));
        assert_eq!(
            root.applied_effect_count,
            if *matched_count == 0 { 0 } else { 1 }
        );

        let effects = reader
            .activity_effects(*signal_id)
            .await
            .expect("read closed ByTag effect");
        assert_eq!(effects.len(), 1, "one closed ByTag effect");
        let effect = &effects[0];
        assert_eq!(effect.signal_id, *signal_id);
        assert_eq!(effect.kind, "Cancel");
        assert_eq!(effect.target_kind.as_deref(), Some("ByTag"));
        assert_eq!(effect.target_id, None);
        assert_eq!(effect.workflow_id, None);
        assert_eq!(effect.workflow_instance_id, None);
        assert_eq!(effect.edge_id, None);
        assert_eq!(effect.server_event_id, None);
        assert_eq!(effect.server_event_occurred_at, None);
        assert_eq!(
            effect.authoritative_evidence_count,
            Some(i64::from(*matched_count))
        );
        settled_snapshots.push((*signal_id, root, effects));
    }

    // Relay-back redelivery must be an idempotent observation of the same
    // authoritative outcome, not a second application or a reminted root.
    for (_, _, _, signal_id, matched_count) in &roots {
        let duplicate = sp::SignalApplied {
            signal_id: signal_id.to_string(),
            matched_count: *matched_count,
            workflow_instance_id: None,
            instance_admission_rejection: None,
        };
        assert_eq!(
            tickr_conductor::relay::persist_signal_applied_evidence(
                repositories.as_ref(),
                &duplicate,
            )
            .await
            .expect("persist duplicate SignalApplied evidence"),
            *signal_id
        );
    }

    for (_, bytes, _, _, _) in &roots {
        js.publish(nats_ingress::SUBJECT, bytes.clone().into())
            .await
            .expect("publish terminal ByTag redelivery")
            .await
            .expect("persist terminal ByTag redelivery");
    }
    wait_until_ingress_delivery_is_acked(&js).await;
    assert!(
        matches!(relay_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "terminal ByTag redelivery must remain relay-silent"
    );

    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 2);
    let signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(
        signals.matching_count, 2,
        "redelivery must not mint per-target or replacement Signals"
    );

    for (idempotency_key, _, event_id, signal_id, _) in &roots {
        let event = reader
            .activity_event(*event_id)
            .await
            .expect("read terminal Activity Event")
            .expect("terminal Activity Event");
        assert_eq!(event.event_id, *event_id);
        assert_eq!(
            event.idempotency_key.as_deref(),
            Some(idempotency_key.as_str())
        );
        assert_eq!(event.transport, "Nats");
        assert_eq!(event.state, "Settled");
        assert_eq!(event.result.as_deref(), Some("Translated"));
        assert_eq!(event.rejection_reason, None);

        let children = reader
            .activity_signals_for_event(*event_id)
            .await
            .expect("read roots after duplicate delivery");
        assert_eq!(children.len(), 1);
        let (_, expected_root, expected_effects) = settled_snapshots
            .iter()
            .find(|(settled_signal_id, _, _)| settled_signal_id == signal_id)
            .expect("settled snapshot for root");
        assert_eq!(
            &children[0], expected_root,
            "duplicate evidence and terminal ingress redelivery must preserve the root"
        );

        let effects = reader
            .activity_effects(*signal_id)
            .await
            .expect("read effect after duplicate delivery");
        assert_eq!(
            &effects, expected_effects,
            "duplicate evidence and terminal ingress redelivery must preserve the effect row"
        );
    }

    shutdown.cancel();
    consumer
        .await
        .expect("join real NATS Event consumer")
        .expect("real NATS Event consumer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "subprocess entrypoint for the real-process ingress crash matrix"]
async fn ingress_crash_worker() {
    if std::env::var("TICKR_TEST_INGRESS_CRASH_WORKER").as_deref() != Ok("1") {
        return;
    }
    let nats =
        async_nats::connect(std::env::var("TICKR_TEST_INGRESS_NATS_URL").expect("worker NATS URL"))
            .await
            .expect("worker NATS connect");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&std::env::var("TICKR_TEST_INGRESS_DATABASE_URL").expect("worker database URL"))
        .await
        .expect("worker database connect");
    let repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(pool));
    let (relay_tx, _relay_rx) = mpsc::channel::<sp::Signal>(32);
    let sender = Arc::new(CapturingRelaySender { tx: relay_tx });
    nats_ingress::run_translator_with_sender(nats, repositories, sender, CancellationToken::new())
        .await
        .expect("worker translator");
    panic!("ingress crash boundary was not reached");
}

async fn wait_for_ingress_stream(js: &jetstream::Context) {
    for _ in 0..100 {
        if js.get_stream(nats_ingress::STREAM_NAME).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("ingress stream was not created");
}

async fn wait_until_ingress_delivery_is_acked(js: &jetstream::Context) {
    for _ in 0..100 {
        let mut stream = js
            .get_stream(nats_ingress::STREAM_NAME)
            .await
            .expect("ingress stream");
        if stream
            .info()
            .await
            .expect("ingress stream info")
            .state
            .messages
            == 0
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("ingress delivery remained pending");
}

/// Crashes the actual translator process at every Event-ingress durable
/// boundary, then restarts the translator against the same Postgres and NATS
/// state. Stable Signal ids keep capture effects singular while pending source
/// deliveries and retained relay intents converge to acknowledgement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_process_crash_matrix_recovers_every_ingress_boundary() {
    let Some((database, pool)) = start_postgres_with_migrations().await else {
        return;
    };
    let Some((_nats_container, nats, nats_url)) = start_nats_with_url().await else {
        return;
    };
    let workflow = empty_workflow("nats-ingress-crash-matrix");
    let workflow_id = Uuid::parse_str(&workflow.id).expect("workflow id");
    insert_workflow(&pool, &workflow).await;
    let js = jetstream::new(nats.clone());
    let database_url = database.database_url();
    let executable = std::env::current_exe().expect("current integration-test executable");
    let boundaries = [
        ("after-reservation", true),
        ("after-capture-persistence", true),
        ("after-effects", true),
        ("after-relay-intent-persistence", true),
        ("after-permanent-rejection", false),
        ("before-delivery-ack", true),
    ];
    let mut expected_capture_rows = 0_i64;

    for (boundary, valid_trigger) in boundaries {
        let mut child = tokio::process::Command::new(&executable)
            .arg("--exact")
            .arg("ingress_crash_worker")
            .arg("--ignored")
            .arg("--nocapture")
            .env("TICKR_TEST_INGRESS_CRASH_WORKER", "1")
            .env("TICKR_TEST_INGRESS_CRASH_BOUNDARY", boundary)
            .env("TICKR_TEST_INGRESS_CLAIM_LEASE_MS", "100")
            .env("TICKR_TEST_INGRESS_ACK_WAIT_MS", "200")
            .env("TICKR_TEST_INGRESS_NATS_URL", &nats_url)
            .env("TICKR_TEST_INGRESS_DATABASE_URL", &database_url)
            .kill_on_drop(true)
            .spawn()
            .expect("spawn ingress crash worker");
        wait_for_ingress_stream(&js).await;

        let producer_key = format!("crash-{boundary}-{}", Uuid::new_v4());
        let bytes = if valid_trigger {
            serde_json::to_vec(&json!({
                "version": 1,
                "variant": "Trigger",
                "idempotency_key": producer_key,
                "workflow_id": workflow_id,
            }))
            .expect("encode crash trigger")
        } else {
            b"{permanent rejection".to_vec()
        };
        js.publish(nats_ingress::SUBJECT, bytes.into())
            .await
            .expect("publish crash-boundary delivery")
            .await
            .expect("publish crash-boundary ack");

        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .expect("crash worker exits")
            .expect("wait crash worker");
        assert_eq!(
            status.code(),
            Some(86),
            "worker must exit at boundary {boundary}"
        );
        let mut ingress_stream = js
            .get_stream(nats_ingress::STREAM_NAME)
            .await
            .expect("ingress stream");
        assert!(
            ingress_stream.info().await.unwrap().state.messages > 0,
            "boundary {boundary} acknowledged before required recovery"
        );

        tokio::time::sleep(Duration::from_millis(250)).await;
        let (relay_tx, mut relay_rx) = mpsc::channel::<sp::Signal>(32);
        let sender = Arc::new(CapturingRelaySender { tx: relay_tx });
        let shutdown = CancellationToken::new();
        let recovery_shutdown = shutdown.clone();
        let recovery_nats = nats.clone();
        let repositories = Arc::new(WriterRepositoryBundle::from_postgres_pool(pool.clone()));
        let recovery = tokio::spawn(async move {
            nats_ingress::run_translator_with_sender(
                recovery_nats,
                repositories,
                sender,
                recovery_shutdown,
            )
            .await
        });

        if valid_trigger && boundary != "before-delivery-ack" {
            let signal = tokio::time::timeout(Duration::from_secs(10), relay_rx.recv())
                .await
                .expect("recovery forwards retained Signal intent")
                .expect("recovery relay remains open");
            assert_eq!(
                signal.idempotency_key.as_deref(),
                Some(producer_key.as_str())
            );
        }
        wait_until_ingress_delivery_is_acked(&js).await;
        shutdown.cancel();
        recovery
            .await
            .expect("join recovery translator")
            .expect("recovery translator");

        let reader = ReadOnlyRepositoryBundle::from_postgres_pool(pool.clone());
        let expected_activity_rows = expected_capture_rows + i64::from(valid_trigger);
        let events = reader.activity_events_page(None, None, 100).await.unwrap();
        let signals = reader.activity_signals_page(None, None, 100).await.unwrap();
        assert_eq!(events.matching_count, expected_activity_rows);
        assert_eq!(signals.matching_count, expected_activity_rows);
        if valid_trigger {
            let event = events
                .items
                .iter()
                .find(|event| event.idempotency_key.as_deref() == Some(producer_key.as_str()))
                .expect("reclaim repairs Activity materialization");
            assert_eq!(event.transport, "Nats");
            assert_eq!(event.state, "Settled");
            assert_eq!(event.result.as_deref(), Some("Translated"));
            let children = reader
                .activity_signals_for_event(event.event_id)
                .await
                .unwrap();
            assert_eq!(children.len(), 1);
            assert_eq!(children[0].variant, "Trigger");
            assert_eq!(children[0].state, "Dispatching");
            assert_eq!(children[0].expected_effect_count, Some(1));
            assert_eq!(
                reader
                    .activity_effects(children[0].signal_id)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
        if valid_trigger {
            expected_capture_rows += 1;
            let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM signal_captures")
                .fetch_one(&pool)
                .await
                .expect("count producer-idempotent capture effects");
            assert_eq!(
                rows, expected_capture_rows,
                "boundary {boundary} must retain one Signal capture effect"
            );
        }
    }
}
