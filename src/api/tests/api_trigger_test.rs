//! End-to-end test for `POST /api/workflows/{id}/trigger` over the command
//! bus. Inserts crafted workflow rows directly (no Nickel dependency), drives
//! triggers through the API HTTP server, and asserts status + body match the
//! conductor's HTTP handler across all seven outcomes:
//! Fresh / Deduplicated / Conflict / WorkflowNotFound / InputsProvidedButNoCaptures
//! / CapturesExtractionFailed / relay-unreachable.
//!
//! Requires Docker (testcontainers Postgres + NATS). Skipped automatically
//! when unavailable.

#![cfg(not(madsim))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_nats::Client as NatsClient;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_proto::workflow as wf;
use tickr_proto::ConductorRelayMessage;
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use tickr_conductor::api_commands_consumer::{start, ApiCommandsState};
use tickr_conductor::gate_index_lifecycle::gate_index;
use tickr_conductor::wakeup_translator::DefaultRelaySender;

// The in-process conductor exposes one relay sender per process; serialize
// these integration cases so the deliberately uninitialized-relay case cannot
// observe another case's sender.
static RELAY_TEST_LOCK: Mutex<()> = Mutex::const_new(());
struct RecordingScopeStore {
    create_calls: AtomicUsize,
    created: std::sync::OnceLock<(Uuid, String, String, usize)>,
    fail_create: bool,
}

impl RecordingScopeStore {
    fn succeeds() -> Arc<Self> {
        Arc::new(Self {
            create_calls: AtomicUsize::new(0),
            created: std::sync::OnceLock::new(),
            fail_create: false,
        })
    }

    fn fails() -> Arc<Self> {
        Arc::new(Self {
            create_calls: AtomicUsize::new(0),
            created: std::sync::OnceLock::new(),
            fail_create: true,
        })
    }
}

impl tickr_migrations::scope_repository::ScopeStore for RecordingScopeStore {
    fn create_tickr_ctx_scope<'a>(
        &'a self,
        input: tickr_migrations::scope_repository::CreateTickrCtxScopeInput<'a>,
    ) -> tickr_migrations::scope_repository::ScopeStoreFuture<
        'a,
        tickr_migrations::scope_repository::ScopeCreationOutcome,
    > {
        self.create_calls.fetch_add(1, Ordering::SeqCst);
        self.created
            .set((
                input.scope_id,
                input.namespace.to_owned(),
                input.run_id.to_owned(),
                input.values.len(),
            ))
            .expect("one ScopeStore create");
        Box::pin(async move {
            if self.fail_create {
                Err(
                    Box::new(std::io::Error::other("injected ScopeStore failure"))
                        as tickr_migrations::scope_repository::ScopeStoreError,
                )
            } else {
                Ok(tickr_migrations::scope_repository::ScopeCreationOutcome::Created)
            }
        })
    }

    fn write_tickr_ctx_scope<'a>(
        &'a self,
        _input: tickr_migrations::scope_repository::WriteTickrCtxScopeInput<'a>,
    ) -> tickr_migrations::scope_repository::ScopeStoreFuture<
        'a,
        tickr_migrations::scope_repository::ScopeWriteOutcome,
    > {
        Box::pin(async { Ok(tickr_migrations::scope_repository::ScopeWriteOutcome::Missing) })
    }

    fn delete_tickr_ctx_scope_value<'a>(
        &'a self,
        _input: tickr_migrations::scope_repository::DeleteTickrCtxScopeInput<'a>,
    ) -> tickr_migrations::scope_repository::ScopeStoreFuture<
        'a,
        tickr_migrations::scope_repository::ScopeDeleteOutcome,
    > {
        Box::pin(async { Ok(tickr_migrations::scope_repository::ScopeDeleteOutcome::Missing) })
    }

    fn read_tickr_ctx_scope(
        &self,
        _scope_id: Uuid,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> tickr_migrations::scope_repository::ScopeStoreFuture<
        '_,
        tickr_migrations::scope_repository::ScopeReadOutcome,
    > {
        Box::pin(async { Ok(tickr_migrations::scope_repository::ScopeReadOutcome::Missing) })
    }

    fn read_tickr_ctx_scope_for_run<'a>(
        &'a self,
        _namespace: &'a str,
        _run_id: &'a str,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> tickr_migrations::scope_repository::ScopeStoreFuture<
        'a,
        tickr_migrations::scope_repository::ScopeReadOutcome,
    > {
        Box::pin(async { Ok(tickr_migrations::scope_repository::ScopeReadOutcome::Missing) })
    }

    fn snapshot_tickr_ctx_scope_for_run<'a>(
        &'a self,
        _namespace: &'a str,
        _run_id: &'a str,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> tickr_migrations::scope_repository::ScopeStoreFuture<
        'a,
        tickr_migrations::scope_repository::ScopeSnapshotOutcome,
    > {
        Box::pin(async { Ok(tickr_migrations::scope_repository::ScopeSnapshotOutcome::Missing) })
    }
}

async fn start_nats() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    NatsClient,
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
    for _ in 0..20 {
        if let Ok(c) = async_nats::connect(&url).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Some((container, client.expect("nats connect")))
}

async fn start_postgres() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Postgres>,
    sqlx::PgPool,
)> {
    let container = match Postgres::default().start().await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("skipping: Postgres testcontainer unavailable: {}", e);
            return None;
        }
    };
    let port = container.get_host_port_ipv4(5432).await.ok()?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", port);
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .ok()?;
    tickr_migrations::apply_target(tickr_migrations::MigrationTarget::Conductor, &pool)
        .await
        .ok()?;
    Some((container, pool))
}

/// Insert a published workflow-definition fixture at `Ready`.
async fn insert_workflow(pool: &sqlx::PgPool, workflow: &wf::WorkflowDefinition) {
    let definition = serde_json::to_value(workflow).expect("serialize workflow definition");
    sqlx::query(
        r#"
        INSERT INTO workflows (id, version, name, status, definition, nickel_source, namespace, slug, content_hash, cosmetic_hash)
        VALUES ($1, $2, $3, 'Ready', $4, '', $5, $6, 'testhash', 'testcos')
        "#,
    )
    .bind(Uuid::parse_str(&workflow.id).expect("workflow id"))
    .bind(workflow.version)
    .bind(&workflow.name)
    .bind(&definition)
    .bind(&workflow.namespace)
    .bind(&workflow.slug)
    .execute(pool)
    .await
    .expect("insert workflow row");
}

fn bare_workflow() -> wf::WorkflowDefinition {
    wf::WorkflowDefinition {
        id: Uuid::new_v4().to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("test").to_string(),
        namespace: "default".to_string(),
        slug: "bare".to_string(),
        name: "bare".to_string(),
        trigger: Some(wf::Trigger {
            kind: Some(wf::trigger::Kind::FireNow(wf::trigger::FireNow {})),
        }),
        ..Default::default()
    }
}

/// Insert a workflow declaring a single trigger capture with the given
/// JSONPath. The declaration is authored directly on the published definition
/// shape the parser writes. Returns the id.
async fn insert_capture_workflow(pool: &sqlx::PgPool, jsonpath: &str) -> Uuid {
    let mut proto = bare_workflow();
    proto.name = "captured".to_string();
    proto.slug = "captured".to_string();
    let id = Uuid::parse_str(&proto.id).expect("workflow id");
    let version = proto.version;
    proto.captures = vec![tickr_proto::workflow::CaptureDeclaration {
        name: "v".to_string(),
        from: Some(tickr_proto::workflow::CaptureSource {
            source: Some(tickr_proto::workflow::capture_source::Source::Trigger(
                tickr_proto::workflow::capture_source::Trigger {
                    jsonpath: jsonpath.to_string(),
                },
            )),
        }),
    }];
    let definition = serde_json::to_value(&proto).expect("serialize proto definition");
    sqlx::query(
        r#"
        INSERT INTO workflows (id, version, name, status, definition, nickel_source, namespace, slug, content_hash, cosmetic_hash)
        VALUES ($1, $2, $3, 'Ready', $4, '', $5, $6, 'testhash', 'testcos')
        "#,
    )
    .bind(id)
    .bind(&version)
    .bind("captured")
    .bind(&definition)
    .bind(&proto.namespace)
    .bind(&proto.slug)
    .execute(pool)
    .await
    .expect("insert capture workflow row");
    id
}

/// Spawn the conductor subscriber. When `init_relay` is set, the global relay
/// channel is wired to a drained receiver so `Fresh` forwards succeed; when
/// unset, a `Fresh` forward fails with "relay not initialized" -> 503.
async fn spawn_subscriber(
    nats: NatsClient,
    pool: Arc<sqlx::PgPool>,
    init_relay: bool,
    trigger_scope_store: Option<Arc<dyn tickr_migrations::scope_repository::ScopeStore>>,
) -> CancellationToken {
    if init_relay {
        let (tx, mut rx) = mpsc::channel::<ConductorRelayMessage>(64);
        tickr_conductor::relay::init_relay_tx(tx).await;
        tokio::spawn(async move { while rx.recv().await.is_some() {} });
    }
    let cancel = CancellationToken::new();
    let definition_repository = Arc::new(
        tickr_migrations::backend::WriterRepositoryBundle::from_postgres_pool(
            pool.as_ref().clone(),
        ),
    );
    let state = ApiCommandsState {
        definition_repository,
        nats: nats.clone(),
        trigger_scope_store,
        signal_applied_notifications:
            tickr_conductor::signal_applied_notifier::all_nats_signal_applied_notifications(
                nats.clone(),
            )
            .await
            .unwrap()
            .reconciliation(),
        relay_sender: Arc::new(DefaultRelaySender),
        patch_relay_sender: Arc::new(tickr_conductor::patch_pipeline::DefaultPatchRelaySender),
        gate_index: gate_index(),
    };
    let token = cancel.clone();
    tokio::spawn(async move {
        let _ = start(state, token).await;
    });
    tokio::time::sleep(Duration::from_millis(800)).await;
    cancel
}

async fn spawn_api(nats: NatsClient, pool: Arc<sqlx::PgPool>) -> String {
    let control_plane = Arc::new(
        tickr_api::http::control_plane_client::ControlPlaneClient::new(
            "http://127.0.0.1:1".to_string(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            true,
        )
        .unwrap(),
    );
    let s3 = opendal::services::S3::default()
        .bucket("ignored")
        .endpoint("http://127.0.0.1:1")
        .access_key_id("x")
        .secret_access_key("x")
        .region("us-east-1");
    let minio = opendal::Operator::new(s3).expect("s3 stub").finish();
    let logs = Arc::new(tickr_api::http::logs_resolver::LogsResolver::new(
        minio,
        Arc::new(tickr_executor::log_stream::AllNatsLogStreamProvider::new(
            Arc::new(nats.clone()),
            Duration::from_secs(5),
        )),
    ));
    let state = tickr_api::http::routes::build_app_state(
        Arc::new(nats),
        Arc::new(
            tickr_migrations::backend::ReadOnlyRepositoryBundle::from_postgres_pool(
                pool.as_ref().clone(),
            ),
        ),
        control_plane,
        logs,
    );
    let app = tickr_api::http::routes::build_router(state);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind ephemeral");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{}", addr)
}

/// Bring up PG + NATS + subscriber + API. Returns None to skip when Docker is
/// unavailable. `_pg` / `_nats` containers are kept alive by the caller.
async fn harness(
    init_relay: bool,
) -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Postgres>,
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    sqlx::PgPool,
    String,
    CancellationToken,
)> {
    let (pg, pool) = start_postgres().await?;
    let (nats_c, nats) = start_nats().await?;
    let pool = Arc::new(pool);
    let cancel = spawn_subscriber(nats.clone(), Arc::clone(&pool), init_relay, None).await;
    let base = spawn_api(nats, Arc::clone(&pool)).await;
    Some((pg, nats_c, (*pool).clone(), base, cancel))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_fresh_returns_200() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats, pool, base, _cancel)) = harness(true).await else {
        return;
    };
    let wf = bare_workflow();
    insert_workflow(&pool, &wf).await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/api/workflows/{}/trigger", base, wf.id))
        .json(&json!({}))
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["deduplicated"].as_bool(), Some(false));
    assert!(body["signal_id"].as_str().is_some());
    let event_id = Uuid::parse_str(body["event_id"].as_str().expect("event identity")).unwrap();
    assert!(body["event_code"].as_str().unwrap().starts_with("EV-"));
    let persisted: (String, String, i64) = sqlx::query_as(
        "SELECT e.result, s.state, COUNT(c.signal_id) \
         FROM activity_events e \
         JOIN activity_signals s ON s.event_id = e.event_id \
         JOIN signal_captures c ON c.signal_id = s.signal_id \
         WHERE e.event_id = $1 GROUP BY e.result, s.state",
    )
    .bind(event_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        persisted,
        ("Translated".to_string(), "Dispatching".to_string(), 1)
    );
    let events_page: serde_json::Value = client
        .get(format!("{base}/api/activity/events"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(events_page["matching_count"], 1);
    assert_eq!(events_page["items"][0]["event_id"], event_id.to_string());
    assert!(events_page["items"][0].get("payload").is_none());
    let event_detail: serde_json::Value = client
        .get(format!("{base}/api/activity/events/{event_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let signal_id = event_detail["signals"][0]["signal_id"]
        .as_str()
        .expect("Signal relation");
    assert!(event_detail["payload"].is_null());
    assert_eq!(event_detail["event"]["payload_availability"], "Unavailable");
    let signal_detail: serde_json::Value = client
        .get(format!("{base}/api/activity/signals/{signal_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(signal_detail["signal"]["event_id"], event_id.to_string());
    assert_eq!(signal_detail["signal"]["source_kind"], "ExternalEvent");
    let signal_uuid = Uuid::parse_str(signal_id).unwrap();
    let server_event_id = Uuid::new_v4();
    let workflow_instance_id = Uuid::new_v4();
    let writer =
        tickr_migrations::backend::WriterRepositoryBundle::from_postgres_pool(pool.clone());
    assert_eq!(
        writer
            .insert_event_page(&[tickr_migrations::event_repository::EventProjectionInput {
                id: server_event_id,
                ts: chrono::Utc::now(),
                event_type: "WorkflowInstanceCreated".to_owned(),
                payload: json!({
                    "WorkflowInstanceCreated": {
                        "originating_signal_id": signal_uuid,
                        "workflow_instance_id": workflow_instance_id,
                    }
                }),
                archived_at: chrono::Utc::now(),
            }
            .with_derived_context()])
            .await
            .unwrap(),
        1
    );
    let exact_event: serde_json::Value = client
        .get(format!("{base}/api/events/{server_event_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exact_event["id"], server_event_id.to_string());
    let external_reference = exact_event["normalized"]["references"]
        .as_array()
        .unwrap()
        .iter()
        .find(|reference| reference["kind"] == "ExternalEvent")
        .unwrap();
    assert_eq!(external_reference["id"], event_id.to_string());
    assert_eq!(
        external_reference["code"],
        format!("EV-{}", tickr_proto::operator_code(&event_id))
    );
    let malformed = client
        .get(format!("{base}/api/activity/events/not-a-uuid"))
        .send()
        .await
        .unwrap();
    assert_eq!(malformed.status(), 400);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_workflow_not_found_returns_404() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats, _pool, base, _cancel)) = harness(true).await else {
        return;
    };
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/api/workflows/{}/trigger", base, Uuid::new_v4()))
        .json(&json!({}))
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), 404);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["error"].as_str(), Some("workflow not found"));
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM activity_events WHERE result = 'Rejected' AND rejection_reason = 'WorkflowNotFound'",
    )
    .fetch_one(&_pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_inputs_without_captures_returns_400() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats, pool, base, _cancel)) = harness(true).await else {
        return;
    };
    let wf = bare_workflow();
    insert_workflow(&pool, &wf).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/api/workflows/{}/trigger", base, wf.id))
        .json(&json!({ "inputs": { "anything": 1 } }))
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), 400);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert!(body["error"]
        .as_str()
        .unwrap_or_default()
        .contains("declares no captures"));
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM activity_events WHERE result = 'Rejected' AND rejection_reason = 'InputValidation'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_malformed_capture_jsonpath_returns_400() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats, pool, base, _cancel)) = harness(true).await else {
        return;
    };
    // A capture whose JSONPath can't parse — reachable only via a persisted
    // definition the registration validator never blessed, crafted here
    // directly. The extraction step fails with CapturesExtractionFailed.
    let wid = insert_capture_workflow(&pool, "$[").await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/api/workflows/{}/trigger", base, wid))
        .json(&json!({}))
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), 400);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert!(body["error"]
        .as_str()
        .unwrap_or_default()
        .contains("failed to apply"));
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM activity_events WHERE result = 'Rejected' AND rejection_reason = 'CaptureExtraction'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_dedup_and_conflict_on_idempotency_key() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats, pool, base, _cancel)) = harness(true).await else {
        return;
    };
    let wid = insert_capture_workflow(&pool, "$.k").await;
    let client = reqwest::Client::new();
    let url = format!("{}/api/workflows/{}/trigger", base, wid);
    let key = "trigger-idem-key";

    // First: Fresh.
    let first = client
        .post(&url)
        .header("Idempotency-Key", key)
        .json(&json!({ "inputs": { "k": 1 } }))
        .send()
        .await
        .expect("first");
    assert_eq!(first.status(), 200);
    let first_body: serde_json::Value = first.json().await.expect("json");
    assert_eq!(first_body["deduplicated"].as_bool(), Some(false));
    let first_sid = first_body["signal_id"].as_str().unwrap().to_string();
    let first_event = first_body["event_id"].as_str().unwrap().to_string();

    // Same key + same payload: Deduplicated, original signal_id, no re-forward.
    let second = client
        .post(&url)
        .header("Idempotency-Key", key)
        .json(&json!({ "inputs": { "k": 1 } }))
        .send()
        .await
        .expect("second");
    assert_eq!(second.status(), 200);
    let second_body: serde_json::Value = second.json().await.expect("json");
    assert_eq!(second_body["deduplicated"].as_bool(), Some(true));
    assert_eq!(second_body["signal_id"].as_str(), Some(first_sid.as_str()));
    assert_eq!(second_body["event_id"].as_str(), Some(first_event.as_str()));
    assert_eq!(second_body["event_code"], first_body["event_code"]);
    let activity_counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM activity_events), (SELECT COUNT(*) FROM activity_signals)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(activity_counts, (1, 1));

    // Same key + different payload: Conflict (409) with both hashes.
    let third = client
        .post(&url)
        .header("Idempotency-Key", key)
        .json(&json!({ "inputs": { "k": 2 } }))
        .send()
        .await
        .expect("third");
    assert_eq!(third.status(), 409);
    let third_body: serde_json::Value = third.json().await.expect("json");
    assert_eq!(
        third_body["original_signal_id"].as_str(),
        Some(first_sid.as_str())
    );
    assert!(third_body["original_input_hash"].as_str().is_some());
    assert!(third_body["your_input_hash"].as_str().is_some());
    let unchanged_counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM activity_events), (SELECT COUNT(*) FROM activity_signals)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(unchanged_counts, (1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_relay_unreachable_returns_503() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    // Relay channel deliberately left uninitialized: the Fresh forward fails.
    let Some((_pg, _nats, pool, base, _cancel)) = harness(false).await else {
        return;
    };
    let wf = bare_workflow();
    insert_workflow(&pool, &wf).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/api/workflows/{}/trigger", base, wf.id))
        .json(&json!({}))
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["error"], "internal server error");
    let persisted: (String, String) = sqlx::query_as(
        "SELECT e.result, s.state FROM activity_events e \
         JOIN activity_signals s ON s.event_id = e.event_id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        persisted,
        ("Translated".to_string(), "Dispatching".to_string())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_uses_formation_selected_scope_store_before_dispatch() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, pool)) = start_postgres().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    let pool = Arc::new(pool);
    let scope_store = RecordingScopeStore::succeeds();
    let _cancel = spawn_subscriber(
        nats.clone(),
        Arc::clone(&pool),
        true,
        Some(scope_store.clone()),
    )
    .await;
    let base = spawn_api(nats, Arc::clone(&pool)).await;
    let workflow_id = insert_capture_workflow(pool.as_ref(), "$.value").await;

    let response = reqwest::Client::new()
        .post(format!("{base}/api/workflows/{workflow_id}/trigger"))
        .json(&json!({ "inputs": { "value": "captured" } }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    assert!(body["event_id"].as_str().is_some());
    assert_eq!(scope_store.create_calls.load(Ordering::SeqCst), 1);
    let signal_id = Uuid::parse_str(body["signal_id"].as_str().unwrap()).unwrap();
    assert_eq!(
        scope_store.created.get(),
        Some(&(signal_id, "default".to_owned(), signal_id.to_string(), 1))
    );
    let persisted: (String, String, i64) = sqlx::query_as(
        "SELECT e.result, s.state, COUNT(c.signal_id) \
         FROM activity_events e \
         JOIN activity_signals s ON s.event_id = e.event_id \
         JOIN signal_captures c ON c.signal_id = s.signal_id \
         GROUP BY e.result, s.state",
    )
    .fetch_one(pool.as_ref())
    .await
    .unwrap();
    assert_eq!(
        persisted,
        ("Translated".to_owned(), "Dispatching".to_owned(), 1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_scope_failure_after_commit_preserves_minted_lineage() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, pool)) = start_postgres().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    let pool = Arc::new(pool);
    let scope_store = RecordingScopeStore::fails();
    let _cancel = spawn_subscriber(
        nats.clone(),
        Arc::clone(&pool),
        true,
        Some(scope_store.clone()),
    )
    .await;
    let base = spawn_api(nats, Arc::clone(&pool)).await;
    let workflow_id = insert_capture_workflow(pool.as_ref(), "$.value").await;

    let response = reqwest::Client::new()
        .post(format!("{base}/api/workflows/{workflow_id}/trigger"))
        .json(&json!({ "inputs": { "value": "captured" } }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 500);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["error"], "internal server error");
    assert_eq!(scope_store.create_calls.load(Ordering::SeqCst), 1);
    let persisted: (String, String, i64) = sqlx::query_as(
        "SELECT e.result, s.state, COUNT(c.signal_id) \
         FROM activity_events e \
         JOIN activity_signals s ON s.event_id = e.event_id \
         JOIN signal_captures c ON c.signal_id = s.signal_id \
         GROUP BY e.result, s.state",
    )
    .fetch_one(pool.as_ref())
    .await
    .unwrap();
    assert_eq!(persisted, ("Translated".to_owned(), "Minted".to_owned(), 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trigger_api_validation_rejects_before_conductor_receipt() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats, pool, base, _cancel)) = harness(true).await else {
        return;
    };
    let client = reqwest::Client::new();

    let invalid_id = client
        .post(format!("{base}/api/workflows/not-a-uuid/trigger"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid_id.status(), 400);
    assert_eq!(
        invalid_id.json::<serde_json::Value>().await.unwrap(),
        json!({ "error": "invalid workflow id" })
    );

    let overlong_name = client
        .post(format!("{base}/api/workflows/{}/trigger", Uuid::new_v4()))
        .json(&json!({ "name": "x".repeat(201) }))
        .send()
        .await
        .unwrap();
    assert_eq!(overlong_name.status(), 400);
    assert_eq!(
        overlong_name.json::<serde_json::Value>().await.unwrap(),
        json!({ "error": "run name exceeds 200 characters" })
    );
    let activity_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM activity_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(activity_count, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_event_cursor_is_absent_at_200_and_present_at_201_rows() {
    let Some((_pg, pool)) = start_postgres().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    let pool = Arc::new(pool);
    let base = spawn_api(nats, Arc::clone(&pool)).await;
    let writer = tickr_migrations::backend::WriterRepositoryBundle::from_postgres_pool(
        pool.as_ref().clone(),
    );
    let workflow_id = Uuid::new_v4();
    for _ in 0..200 {
        writer
            .record_http_activity_accepted(
                &tickr_migrations::activity_repository::HttpActivityAcceptedInput {
                    event_id: Uuid::new_v4(),
                    signal_id: Uuid::new_v4(),
                    received_at: chrono::Utc::now(),
                    workflow_id,
                    workflow_version: Some(1),
                    trigger_name: None,
                    idempotency_key: None,
                    captures: json!([]),
                },
            )
            .await
            .unwrap();
    }
    let client = reqwest::Client::new();
    let exact_page: serde_json::Value = client
        .get(format!("{base}/api/activity/events"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exact_page["matching_count"], 200);
    assert_eq!(exact_page["items"].as_array().unwrap().len(), 200);
    assert!(exact_page["next_cursor"].is_null());

    writer
        .record_http_activity_accepted(
            &tickr_migrations::activity_repository::HttpActivityAcceptedInput {
                event_id: Uuid::new_v4(),
                signal_id: Uuid::new_v4(),
                received_at: chrono::Utc::now(),
                workflow_id,
                workflow_version: Some(1),
                trigger_name: None,
                idempotency_key: None,
                captures: json!([]),
            },
        )
        .await
        .unwrap();
    let first_page: serde_json::Value = client
        .get(format!("{base}/api/activity/events"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first_page["matching_count"], 201);
    assert_eq!(first_page["items"].as_array().unwrap().len(), 200);
    let cursor = first_page["next_cursor"].as_str().unwrap();
    let mismatched = client
        .get(format!(
            "{base}/api/activity/events?cursor={cursor}&transport=Redis"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(mismatched.status(), 400);
    let reset: serde_json::Value = client
        .get(format!("{base}/api/activity/events?transport=Redis"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reset["matching_count"], 0);
    assert!(reset["items"].as_array().unwrap().is_empty());
    let last_page: serde_json::Value = client
        .get(format!("{base}/api/activity/events?cursor={cursor}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(last_page["matching_count"], 201);
    assert_eq!(last_page["items"].as_array().unwrap().len(), 1);
    assert!(last_page["next_cursor"].is_null());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_idempotency_claim_deduplicates_without_backfilling_activity() {
    let _relay_lock = RELAY_TEST_LOCK.lock().await;
    let Some((_pg, _nats_container, pool, base, _cancel)) = harness(true).await else {
        return;
    };
    let workflow_id = insert_capture_workflow(&pool, "$.k").await;
    let key = "orphan-activity-claim";
    let orphan_signal_id = Uuid::new_v4();
    let input = json!({ "k": 1 });
    let nats_port = _nats_container.get_host_port_ipv4(4222).await.unwrap();
    let bucket_client = async_nats::connect(format!("nats://127.0.0.1:{nats_port}"))
        .await
        .unwrap();
    let bucket = tickr_conductor::idempotency::open_bucket(&bucket_client)
        .await
        .unwrap();
    tickr_conductor::idempotency::check_or_insert(
        &bucket,
        key,
        orphan_signal_id,
        &tickr_conductor::canonical_json::hash(Some(&input)),
    )
    .await
    .unwrap();

    let response = reqwest::Client::new()
        .post(format!("{base}/api/workflows/{workflow_id}/trigger"))
        .header("Idempotency-Key", key)
        .json(&json!({ "inputs": input }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["deduplicated"], true);
    assert_eq!(body["signal_id"], orphan_signal_id.to_string());
    assert!(body["event_id"].is_null());
    assert!(body["event_code"].is_null());
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM activity_events), \
                (SELECT COUNT(*) FROM activity_signals)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_filters_cover_stored_source_matrix_and_unreachable_results_are_empty() {
    use tickr_migrations::activity_repository::{
        ActivityEffectKind, ActivityEffectTargetKind, IngressActivityInput,
        PlannedActivityEffectInput, StandaloneActivitySignalInput,
    };

    let Some((_pg, pool)) = start_postgres().await else {
        return;
    };
    let Some((_nats_container, nats)) = start_nats().await else {
        return;
    };
    let pool = Arc::new(pool);
    let base_url = spawn_api(nats, Arc::clone(&pool)).await;
    let writer =
        tickr_migrations::backend::WriterRepositoryBundle::from_postgres_pool((*pool).clone());
    let occurred_at = chrono::Utc::now();
    let workflow_id = Uuid::new_v4();

    let nats_event_id = Uuid::new_v4();
    let nats_signal_id = Uuid::new_v4();
    let nats = IngressActivityInput {
        event_id: nats_event_id,
        signal_id: nats_signal_id,
        occurred_at,
        transport: "Nats",
        variant: "Trigger",
        workflow_id: Some(workflow_id),
        name: Some("nats-trigger".to_owned()),
        idempotency_key: Some("nats-filter".to_owned()),
    };
    writer
        .record_ingress_activity_received(&nats)
        .await
        .unwrap();
    writer
        .mark_ingress_activity_translating(nats_event_id)
        .await
        .unwrap();
    writer
        .settle_ingress_activity_translated(
            &nats,
            &[PlannedActivityEffectInput {
                signal_id: nats_signal_id,
                kind: ActivityEffectKind::Trigger,
                target_kind: Some(ActivityEffectTargetKind::Workflow),
                target_id: Some(workflow_id),
                workflow_id: Some(workflow_id),
                workflow_instance_id: None,
                edge_id: None,
            }],
        )
        .await
        .unwrap();
    assert!(writer
        .mark_activity_signal_dispatching(nats_signal_id)
        .await
        .unwrap());

    let redis_wakeup_event_id = Uuid::new_v4();
    let redis_wakeup_signal_id = Uuid::new_v4();
    let redis_wakeup = IngressActivityInput {
        event_id: redis_wakeup_event_id,
        signal_id: redis_wakeup_signal_id,
        occurred_at: occurred_at + chrono::Duration::seconds(1),
        transport: "Redis",
        variant: "Wakeup",
        workflow_id: None,
        name: Some("no-match".to_owned()),
        idempotency_key: Some("redis-wakeup-filter".to_owned()),
    };
    writer
        .record_ingress_activity_received(&redis_wakeup)
        .await
        .unwrap();
    writer
        .mark_ingress_activity_translating(redis_wakeup_event_id)
        .await
        .unwrap();
    writer
        .settle_ingress_activity_translated(&redis_wakeup, &[])
        .await
        .unwrap();

    let redis_cancel_event_id = Uuid::new_v4();
    let redis_cancel_signal_id = Uuid::new_v4();
    let cancel_target_id = Uuid::new_v4();
    let redis_cancel = IngressActivityInput {
        event_id: redis_cancel_event_id,
        signal_id: redis_cancel_signal_id,
        occurred_at: occurred_at + chrono::Duration::seconds(2),
        transport: "Redis",
        variant: "Cancel",
        workflow_id: None,
        name: None,
        idempotency_key: Some("redis-cancel-filter".to_owned()),
    };
    writer
        .record_ingress_activity_received(&redis_cancel)
        .await
        .unwrap();
    writer
        .mark_ingress_activity_translating(redis_cancel_event_id)
        .await
        .unwrap();
    writer
        .settle_ingress_activity_translated(
            &redis_cancel,
            &[PlannedActivityEffectInput {
                signal_id: redis_cancel_signal_id,
                kind: ActivityEffectKind::Cancel,
                target_kind: Some(ActivityEffectTargetKind::WorkflowInstance),
                target_id: Some(cancel_target_id),
                workflow_id: None,
                workflow_instance_id: Some(cancel_target_id),
                edge_id: None,
            }],
        )
        .await
        .unwrap();
    assert!(writer
        .mark_activity_signal_dispatching(redis_cancel_signal_id)
        .await
        .unwrap());

    let resume_signal_id = Uuid::new_v4();
    writer
        .record_standalone_activity_signal(
            &StandaloneActivitySignalInput {
                signal_id: resume_signal_id,
                minted_at: occurred_at + chrono::Duration::seconds(3),
                variant: "Resume",
                source_kind: "Internal",
            },
            &[PlannedActivityEffectInput {
                signal_id: resume_signal_id,
                kind: ActivityEffectKind::ReplayResume,
                target_kind: Some(ActivityEffectTargetKind::WorkflowInstance),
                target_id: Some(cancel_target_id),
                workflow_id: None,
                workflow_instance_id: Some(cancel_target_id),
                edge_id: None,
            }],
        )
        .await
        .unwrap();
    assert!(writer
        .mark_activity_signal_dispatching(resume_signal_id)
        .await
        .unwrap());

    let client = reqwest::Client::new();
    let occurred_after = (occurred_at - chrono::Duration::seconds(1)).to_rfc3339();
    let occurred_before = (occurred_at + chrono::Duration::seconds(4)).to_rfc3339();
    let events: serde_json::Value = client
        .get(format!("{base_url}/api/activity/events"))
        .query(&[
            ("state", "Settled"),
            ("result", "Translated"),
            ("transport", "Nats"),
            ("transport", "Redis"),
            ("occurred_after", occurred_after.as_str()),
            ("occurred_before", occurred_before.as_str()),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(events["matching_count"], 3);
    assert_eq!(events["items"].as_array().unwrap().len(), 3);
    assert!(events["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| matches!(row["transport"].as_str(), Some("Nats" | "Redis"))));

    let signals: serde_json::Value = client
        .get(format!("{base_url}/api/activity/signals"))
        .query(&[
            ("state", "Settled"),
            ("state", "Dispatching"),
            ("variant", "Wakeup"),
            ("variant", "Cancel"),
            ("source_kind", "ExternalEvent"),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(signals["matching_count"], 2);
    assert!(signals["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["source_kind"] == "ExternalEvent"));

    let resume: serde_json::Value = client
        .get(format!("{base_url}/api/activity/signals"))
        .query(&[
            ("variant", "Resume"),
            ("source_kind", "Internal"),
            ("state", "Dispatching"),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resume["matching_count"], 1);
    assert_eq!(
        resume["items"][0]["signal_id"],
        resume_signal_id.to_string()
    );
    assert!(resume["items"][0]["event_id"].is_null());

    for result in ["Unmatched", "PartiallyTranslated"] {
        let response = client
            .get(format!("{base_url}/api/activity/events"))
            .query(&[("result", result)])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let page: serde_json::Value = response.json().await.unwrap();
        assert_eq!(page["matching_count"], 0);
        assert!(page["items"].as_array().unwrap().is_empty());
    }
    for result in ["PartiallyApplied", "Failed"] {
        let response = client
            .get(format!("{base_url}/api/activity/signals"))
            .query(&[("result", result)])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let page: serde_json::Value = response.json().await.unwrap();
        assert_eq!(page["matching_count"], 0);
        assert!(page["items"].as_array().unwrap().is_empty());
    }

    let detail: serde_json::Value = client
        .get(format!(
            "{base_url}/api/activity/signals/{redis_cancel_signal_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["effects"].as_array().unwrap().len(), 1);
    assert_eq!(detail["effects"][0]["kind"], "Cancel");
    assert_eq!(detail["effects"][0]["target_kind"], "WorkflowInstance");
    assert_eq!(
        detail["effects"][0]["workflow_instance_id"],
        cancel_target_id.to_string()
    );
}
