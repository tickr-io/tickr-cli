//! Postgres integration tests for the Event Pull cycle.
//!
//! The cycle derives its Archive cursor from the selected repository, performs
//! the control-plane fetch before insertion begins, and lets atomic idempotent
//! insertion absorb concurrent duplicate fetches.

#![cfg(not(madsim))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use chrono::{DateTime, Utc};
use sqlx::sqlite::SqlitePoolOptions;
use sqlx::PgPool;
use tempfile::TempDir;
use tickr_conductor::system_tasks::{pull_once, EventsPullClient, EventsPullError, PullOutcome};
use tickr_migrations::backend::{
    ReadOnlyRepositoryBundle, RepositoryFactory, WriterRepositoryBundle,
};
use tickr_migrations::event_repository::{EventCategory, EventFilter, EventHistoryFilter};
use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
use tickr_proto::config::DataPlaneSql;
use tokio::sync::Mutex;
use uuid::Uuid;

mod common;

const TEST_BEARER_TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TEST_AUTHORIZATION: &str = "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

#[derive(serde::Serialize, Clone)]
struct StubEvent {
    id: Uuid,
    ts: DateTime<Utc>,
    event_type: String,
    payload: serde_json::Value,
    archived_at: DateTime<Utc>,
}

fn stub_event(event_type: &str, archived_at: DateTime<Utc>) -> StubEvent {
    StubEvent {
        id: Uuid::new_v4(),
        ts: archived_at - chrono::Duration::seconds(3),
        event_type: event_type.to_owned(),
        payload: serde_json::json!({ event_type: {} }),
        archived_at,
    }
}

#[derive(Debug, Clone, serde::Deserialize, PartialEq, Eq)]
struct StubAncestryRequest {
    workflow_instance_ids: Vec<Uuid>,
    task_instance_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, serde::Serialize)]
struct StubWorkflowAncestry {
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
}

#[derive(Debug, Clone, serde::Serialize)]
struct StubTaskAncestry {
    task_instance_id: Uuid,
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
}

struct StubState {
    rows: Vec<StubEvent>,
    respect_cursor: bool,
    stall: AtomicBool,
    response_delay: Duration,
    requests: AtomicUsize,
    saw_cursor: AtomicBool,
    status: StatusCode,
    saw_authorization: AtomicBool,
    ancestry_status: StatusCode,
    ancestry_requests: AtomicUsize,
    ancestry_workflows: Vec<StubWorkflowAncestry>,
    ancestry_tasks: Vec<StubTaskAncestry>,
    ancestry_bodies: Mutex<Vec<StubAncestryRequest>>,
    event_tenants: Mutex<Vec<Uuid>>,
    ancestry_tenants: Mutex<Vec<Uuid>>,
}

#[derive(serde::Deserialize)]
struct StubQuery {
    tenant: Uuid,
    after_archived_at: Option<DateTime<Utc>>,
    after_id: Option<Uuid>,
    #[allow(dead_code)]
    limit: Option<u32>,
}

#[derive(serde::Deserialize)]
struct StubAncestryQuery {
    tenant: Uuid,
}

async fn spawn_stub_coordinator(state: Arc<StubState>) -> String {
    let events_state = Arc::clone(&state);
    let ancestry_state = Arc::clone(&state);
    let app = axum::Router::new()
        .route(
            "/api/internal/events",
            axum::routing::get(
                move |headers: HeaderMap,
                      axum::extract::Query(query): axum::extract::Query<StubQuery>| {
                    let state = Arc::clone(&events_state);
                    async move {
                        state.requests.fetch_add(1, Ordering::SeqCst);
                        if headers
                            .get(AUTHORIZATION)
                            .and_then(|value| value.to_str().ok())
                            != Some(TEST_AUTHORIZATION)
                        {
                            return StatusCode::UNAUTHORIZED.into_response();
                        }
                        state.saw_authorization.store(true, Ordering::SeqCst);
                        state.event_tenants.lock().await.push(query.tenant);
                        if state.status != StatusCode::OK {
                            return state.status.into_response();
                        }
                        if state.stall.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_secs(60)).await;
                        }
                        tokio::time::sleep(state.response_delay).await;
                        let cursor = query.after_archived_at.zip(query.after_id);
                        if cursor.is_some() {
                            state.saw_cursor.store(true, Ordering::SeqCst);
                        }
                        let mut rows = state
                            .rows
                            .iter()
                            .filter(|row| {
                                !state.respect_cursor
                                    || cursor.is_none_or(|cursor| {
                                        (row.archived_at, row.id) > cursor
                                    })
                            })
                            .cloned()
                            .collect::<Vec<_>>();
                        rows.sort_by_key(|row| (row.archived_at, row.id));
                        axum::Json(rows).into_response()
                    }
                },
            ),
        )
        .route(
            "/api/internal/event-entity-contexts",
            axum::routing::post(
                move |headers: HeaderMap,
                      axum::extract::Query(query): axum::extract::Query<
                    StubAncestryQuery,
                >,
                      axum::Json(request): axum::Json<StubAncestryRequest>| {
                    let state = Arc::clone(&ancestry_state);
                    async move {
                        state.ancestry_requests.fetch_add(1, Ordering::SeqCst);
                        if headers
                            .get(AUTHORIZATION)
                            .and_then(|value| value.to_str().ok())
                            != Some(TEST_AUTHORIZATION)
                        {
                            return StatusCode::UNAUTHORIZED.into_response();
                        }
                        state.ancestry_tenants.lock().await.push(query.tenant);
                        state.ancestry_bodies.lock().await.push(request.clone());
                        if state.ancestry_status != StatusCode::OK {
                            return state.ancestry_status.into_response();
                        }
                        let workflow_instances = state
                            .ancestry_workflows
                            .iter()
                            .filter(|row| {
                                request
                                    .workflow_instance_ids
                                    .contains(&row.workflow_instance_id)
                            })
                            .cloned()
                            .collect::<Vec<_>>();
                        let task_instances = state
                            .ancestry_tasks
                            .iter()
                            .filter(|row| request.task_instance_ids.contains(&row.task_instance_id))
                            .cloned()
                            .collect::<Vec<_>>();
                        axum::Json(serde_json::json!({
                            "workflow_instances": workflow_instances,
                            "task_instances": task_instances,
                        }))
                        .into_response()
                    }
                },
            ),
        );
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind stub");
    let addr = listener.local_addr().expect("stub address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

async fn conductor_pg() -> Option<(common::DbGuard, PgPool)> {
    common::test_db().await
}

fn events_client(url: &str) -> EventsPullClient {
    EventsPullClient::new(url, TEST_BEARER_TOKEN, true).unwrap()
}

fn lifecycle_rows() -> Vec<StubEvent> {
    let sweep_1 = Utc::now() - chrono::Duration::seconds(60);
    let sweep_2 = Utc::now() - chrono::Duration::seconds(30);
    vec![
        stub_event("WorkflowInstanceCreated", sweep_1),
        stub_event("WorkflowTriggered", sweep_1),
        stub_event("TaskInstanceCreated", sweep_1),
        stub_event("TaskQueued", sweep_1),
        stub_event("TaskStarted", sweep_2),
        stub_event("TaskCompleted", sweep_2),
        stub_event("WorkflowCompleted", sweep_2),
    ]
}

fn repositories(pool: &PgPool) -> (WriterRepositoryBundle, ReadOnlyRepositoryBundle) {
    (
        WriterRepositoryBundle::from_postgres_pool(pool.clone()),
        ReadOnlyRepositoryBundle::from_postgres_pool(pool.clone()),
    )
}

fn ancestry_state(
    rows: Vec<StubEvent>,
    respect_cursor: bool,
    ancestry_status: StatusCode,
    ancestry_workflows: Vec<StubWorkflowAncestry>,
    ancestry_tasks: Vec<StubTaskAncestry>,
) -> Arc<StubState> {
    Arc::new(StubState {
        rows,
        respect_cursor,
        stall: AtomicBool::new(false),
        response_delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        saw_cursor: AtomicBool::new(false),
        status: StatusCode::OK,
        saw_authorization: AtomicBool::new(false),
        ancestry_status,
        ancestry_requests: AtomicUsize::new(0),
        ancestry_workflows,
        ancestry_tasks,
        ancestry_bodies: Mutex::new(Vec::new()),
        event_tenants: Mutex::new(Vec::new()),
        ancestry_tenants: Mutex::new(Vec::new()),
    })
}

fn state(rows: Vec<StubEvent>, respect_cursor: bool) -> Arc<StubState> {
    ancestry_state(rows, respect_cursor, StatusCode::OK, Vec::new(), Vec::new())
}

fn child_event(
    id: u128,
    event_type: &str,
    payload: serde_json::Value,
    archived_at: DateTime<Utc>,
) -> StubEvent {
    StubEvent {
        id: Uuid::from_u128(id),
        ts: archived_at - chrono::Duration::seconds(1),
        event_type: event_type.to_owned(),
        payload,
        archived_at,
    }
}

async fn insert_archive_ancestry(
    pool: &PgPool,
    workflow_id: Uuid,
    workflow_instance_id: Uuid,
    task_instance_id: Uuid,
) {
    sqlx::query(
        "INSERT INTO workflow_instances (id, workflow_id, name, state, instance) \
         VALUES ($1, $2, 'archived run', 'Completed', $3)",
    )
    .bind(workflow_instance_id)
    .bind(workflow_id)
    .bind(serde_json::json!({}))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO task_instances \
         (id, workflow_instance_id, workflow_id, task_id, name, state, task_instance) \
         VALUES ($1, $2, $3, $4, 'archived task', 'Completed', $5)",
    )
    .bind(task_instance_id)
    .bind(workflow_instance_id)
    .bind(workflow_id)
    .bind(Uuid::new_v4())
    .bind(serde_json::json!({}))
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lifecycle_lands_once_and_replayed_page_consumes_no_sequence() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let rows = lifecycle_rows();
    let state = state(rows.clone(), false);
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let tenant = tickr_proto::TenantId::from_slug("acme").as_uuid();
    let (writer, reader) = repositories(&pool);

    assert_eq!(
        pull_once(&writer, &client, tenant).await.unwrap(),
        PullOutcome {
            fetched: rows.len(),
            inserted: rows.len() as u64,
        }
    );
    let first = reader.events(EventFilter::All, None, 500).await.unwrap();
    assert_eq!(first.len(), rows.len());
    assert!(first.windows(2).all(|pair| pair[0].seq > pair[1].seq));
    let highest = first[0].seq;

    assert_eq!(
        pull_once(&writer, &client, tenant).await.unwrap(),
        PullOutcome {
            fetched: rows.len(),
            inserted: 0,
        }
    );
    let replayed = reader.events(EventFilter::All, None, 500).await.unwrap();
    assert_eq!(replayed.len(), rows.len());
    assert_eq!(replayed[0].seq, highest);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loop_events_pull_preserves_all_variants_and_coordinates() {
    let directory = TempDir::new().unwrap();
    let url = format!(
        "sqlite://{}",
        directory.path().join("loop-events.db").display()
    );
    let migration_pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(sqlite_writer_options(&url, true).unwrap())
        .await
        .unwrap();
    apply_sqlite(MigrationTarget::Conductor, &migration_pool)
        .await
        .unwrap();
    migration_pool.close().await;
    let factory = RepositoryFactory::new(DataPlaneSql::Sqlite { url });
    let writer = factory.open_writer().await.unwrap();
    let reader = factory.open_read_only().await.unwrap();
    let workflow_id = Uuid::from_u128(81_000);
    let workflow_instance_id = Uuid::from_u128(81_001);
    let loop_id = Uuid::from_u128(81_002);
    let activation_id = Uuid::from_u128(81_003);
    let archived_at = Utc::now() - chrono::Duration::seconds(30);
    let event_types = [
        "LoopActivated",
        "LoopIterationAdvanced",
        "LoopEntryCoalesced",
        "LoopSucceeded",
        "LoopFailed",
        "LoopExhausted",
        "LoopCancelled",
        "LoopControlIgnored",
    ];
    let rows = event_types
        .iter()
        .enumerate()
        .map(|(index, event_type)| {
            child_event(
                82_000 + index as u128,
                event_type,
                serde_json::json!({
                    "workflow_instance_id": workflow_instance_id,
                    "loop_id": loop_id,
                    "loop_name": "review",
                    "activation_id": activation_id,
                    "iteration": index as u32 + 1,
                }),
                archived_at,
            )
        })
        .collect::<Vec<_>>();
    let state = ancestry_state(
        rows,
        true,
        StatusCode::OK,
        vec![StubWorkflowAncestry {
            workflow_instance_id,
            workflow_id,
        }],
        Vec::new(),
    );
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let tenant = tickr_proto::TenantId::from_slug("loop-events").as_uuid();

    assert_eq!(
        pull_once(&writer, &client, tenant).await.unwrap(),
        PullOutcome {
            fetched: event_types.len(),
            inserted: event_types.len() as u64,
        }
    );
    assert!(state.saw_authorization.load(Ordering::SeqCst));
    assert_eq!(state.ancestry_requests.load(Ordering::SeqCst), 1);
    assert_eq!(*state.event_tenants.lock().await, vec![tenant]);
    assert_eq!(*state.ancestry_tenants.lock().await, vec![tenant]);

    let page = reader
        .event_history_page(
            &EventHistoryFilter {
                categories: vec![EventCategory::Loop],
                event_types: event_types
                    .iter()
                    .map(|event_type| (*event_type).to_owned())
                    .collect(),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(page.matching_count, event_types.len() as i64);
    assert_eq!(page.rows.len(), event_types.len());
    assert!(page.rows.iter().all(|row| {
        event_types.contains(&row.event_type.as_str())
            && row.payload["loop_id"] == serde_json::json!(loop_id)
            && row.payload["activation_id"] == serde_json::json!(activation_id)
    }));
    reader.close().await;
    writer.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_cycles_duplicate_fetch_but_commit_one_dense_projection() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let rows = lifecycle_rows();
    let state = Arc::new(StubState {
        rows: rows.clone(),
        respect_cursor: true,
        stall: AtomicBool::new(false),
        response_delay: Duration::from_millis(150),
        requests: AtomicUsize::new(0),
        saw_cursor: AtomicBool::new(false),
        status: StatusCode::OK,
        saw_authorization: AtomicBool::new(false),
        ancestry_status: StatusCode::OK,
        ancestry_requests: AtomicUsize::new(0),
        ancestry_workflows: Vec::new(),
        ancestry_tasks: Vec::new(),
        ancestry_bodies: Mutex::new(Vec::new()),
        event_tenants: Mutex::new(Vec::new()),
        ancestry_tenants: Mutex::new(Vec::new()),
    });
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let tenant = tickr_proto::TenantId::from_slug("acme").as_uuid();
    let (writer, reader) = repositories(&pool);

    let (left, right) = tokio::join!(
        pull_once(&writer, &client, tenant),
        pull_once(&writer, &client, tenant)
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
    assert_eq!(left.fetched + right.fetched, rows.len() * 2);
    assert_eq!(left.inserted + right.inserted, rows.len() as u64);
    let projected = reader.events(EventFilter::All, None, 500).await.unwrap();
    assert_eq!(projected.len(), rows.len());
    assert_eq!(
        projected
            .iter()
            .rev()
            .map(|row| row.seq)
            .collect::<Vec<_>>(),
        (1..=rows.len() as i64).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_plane_fetch_completes_before_insertion_waits_for_writer_lock() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let rows = lifecycle_rows();
    let state = state(rows.clone(), true);
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let tenant = tickr_proto::TenantId::from_slug("acme").as_uuid();
    let (writer, reader) = repositories(&pool);
    let client = events_client(&url);

    let mut holder = pool.begin().await.expect("writer lock transaction");
    sqlx::query("LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .expect("hold Event writer lock");

    let task = tokio::spawn({
        let writer = writer.clone();
        async move { pull_once(&writer, &client, tenant).await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.requests.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fetch should occur while the writer lock is occupied");
    assert!(
        !task.is_finished(),
        "insertion must still wait for the writer lock"
    );
    holder.rollback().await.expect("release writer lock");

    assert_eq!(task.await.unwrap().unwrap().inserted, rows.len() as u64);
    assert_eq!(
        reader.event_count(EventFilter::All).await.unwrap(),
        rows.len() as i64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cursor_is_derived_after_commit_and_retention_rebuild_keeps_seq_monotonic() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let rows = lifecycle_rows();
    let state = state(rows.clone(), true);
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let tenant = tickr_proto::TenantId::from_slug("acme").as_uuid();
    let (writer, reader) = repositories(&pool);

    pull_once(&writer, &client, tenant).await.unwrap();
    assert!(!state.saw_cursor.load(Ordering::SeqCst));
    let old_highest = reader.events(EventFilter::All, None, 1).await.unwrap()[0].seq;

    pull_once(&writer, &client, tenant).await.unwrap();
    assert!(state.saw_cursor.load(Ordering::SeqCst));

    writer
        .delete_events_archived_before(Utc::now() + chrono::Duration::days(1))
        .await
        .unwrap();
    assert!(writer.event_archive_cursor().await.unwrap().is_none());
    state.saw_cursor.store(false, Ordering::SeqCst);
    pull_once(&writer, &client, tenant).await.unwrap();
    assert!(!state.saw_cursor.load(Ordering::SeqCst));
    let rebuilt = reader.events(EventFilter::All, None, 500).await.unwrap();
    assert_eq!(rebuilt.len(), rows.len());
    assert!(rebuilt.iter().all(|row| row.seq > old_highest));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_fetch_times_out_without_open_transaction_or_projection_change() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let rows = lifecycle_rows();
    let state = state(rows.clone(), true);
    state.stall.store(true, Ordering::SeqCst);
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let tenant = tickr_proto::TenantId::from_slug("acme").as_uuid();
    let (writer, reader) = repositories(&pool);

    let started = Instant::now();
    assert!(matches!(
        pull_once(&writer, &client, tenant).await,
        Err(EventsPullError::Timeout)
    ));
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 0);

    state.stall.store(false, Ordering::SeqCst);
    assert_eq!(
        pull_once(&writer, &client, tenant).await.unwrap().inserted,
        rows.len() as u64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_failures_are_typed_and_leave_the_projection_unchanged() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let tenant = tickr_proto::TenantId::from_slug("acme").as_uuid();
    let (writer, reader) = repositories(&pool);

    for (status, expected) in [
        (StatusCode::UNAUTHORIZED, EventsPullError::Unauthenticated),
        (StatusCode::FORBIDDEN, EventsPullError::Forbidden),
    ] {
        let state = Arc::new(StubState {
            rows: lifecycle_rows(),
            respect_cursor: true,
            stall: AtomicBool::new(false),
            response_delay: Duration::ZERO,
            requests: AtomicUsize::new(0),
            saw_cursor: AtomicBool::new(false),
            status,
            saw_authorization: AtomicBool::new(false),
            ancestry_status: StatusCode::OK,
            ancestry_requests: AtomicUsize::new(0),
            ancestry_workflows: Vec::new(),
            ancestry_tasks: Vec::new(),
            ancestry_bodies: Mutex::new(Vec::new()),
            event_tenants: Mutex::new(Vec::new()),
            ancestry_tenants: Mutex::new(Vec::new()),
        });
        let url = spawn_stub_coordinator(Arc::clone(&state)).await;
        let client = events_client(&url);
        let error = pull_once(&writer, &client, tenant).await.unwrap_err();
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(&expected)
        );
        assert!(state.saw_authorization.load(Ordering::SeqCst));
        assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 0);
        assert!(writer.event_archive_cursor().await.unwrap().is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_only_child_resolution_skips_ancestry_http_and_keeps_tenant_binding() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let tenant = tickr_proto::TenantId::from_slug("archive-only").as_uuid();
    let workflow_id = Uuid::from_u128(110_000);
    let workflow_instance_id = Uuid::from_u128(110_001);
    let task_instance_id = Uuid::from_u128(110_002);
    insert_archive_ancestry(&pool, workflow_id, workflow_instance_id, task_instance_id).await;
    let archived_at = Utc::now() - chrono::Duration::seconds(10);
    let rows = vec![child_event(
        110_100,
        "TaskCompleted",
        serde_json::json!({"TaskCompleted": {
            "task_instance_id": task_instance_id
        }}),
        archived_at,
    )];
    let state = state(rows, true);
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let (writer, reader) = repositories(&pool);

    assert_eq!(
        pull_once(&writer, &client, tenant).await.unwrap(),
        PullOutcome {
            fetched: 1,
            inserted: 1,
        }
    );
    assert_eq!(state.ancestry_requests.load(Ordering::SeqCst), 0);
    assert_eq!(*state.event_tenants.lock().await, vec![tenant]);
    for filter in [
        EventHistoryFilter {
            workflow_id: Some(workflow_id),
            ..Default::default()
        },
        EventHistoryFilter {
            workflow_instance_id: Some(workflow_instance_id),
            ..Default::default()
        },
        EventHistoryFilter {
            task_instance_id: Some(task_instance_id),
            ..Default::default()
        },
    ] {
        let page = reader.event_history_page(&filter, None).await.unwrap();
        assert_eq!(page.matching_count, 1);
        assert_eq!(page.rows[0].id, Uuid::from_u128(110_100));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolved_sets_use_one_ancestry_batch_and_commit_complete_contexts() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let tenant = tickr_proto::TenantId::from_slug("one-batch").as_uuid();
    let workflow_id = Uuid::from_u128(120_000);
    let workflow_instance_id = Uuid::from_u128(120_001);
    let first_task_id = Uuid::from_u128(120_002);
    let second_task_id = Uuid::from_u128(120_003);
    let archived_at = Utc::now() - chrono::Duration::seconds(10);
    let rows = vec![
        child_event(
            120_100,
            "TaskCompleted",
            serde_json::json!({"TaskCompleted": {"task_instance_id": first_task_id}}),
            archived_at,
        ),
        child_event(
            120_101,
            "TaskFailed",
            serde_json::json!({"TaskFailed": {"task_instance_id": second_task_id}}),
            archived_at + chrono::Duration::seconds(1),
        ),
        child_event(
            120_102,
            "WorkflowCompleted",
            serde_json::json!({"WorkflowCompleted": {
                "workflow_instance_id": workflow_instance_id
            }}),
            archived_at + chrono::Duration::seconds(2),
        ),
    ];
    let state = ancestry_state(
        rows,
        true,
        StatusCode::OK,
        vec![StubWorkflowAncestry {
            workflow_instance_id,
            workflow_id,
        }],
        vec![
            StubTaskAncestry {
                task_instance_id: first_task_id,
                workflow_instance_id,
                workflow_id,
            },
            StubTaskAncestry {
                task_instance_id: second_task_id,
                workflow_instance_id,
                workflow_id,
            },
        ],
    );
    let url = spawn_stub_coordinator(Arc::clone(&state)).await;
    let client = events_client(&url);
    let (writer, reader) = repositories(&pool);

    assert_eq!(
        pull_once(&writer, &client, tenant).await.unwrap().inserted,
        3
    );
    assert_eq!(state.ancestry_requests.load(Ordering::SeqCst), 1);
    assert_eq!(*state.event_tenants.lock().await, vec![tenant]);
    assert_eq!(*state.ancestry_tenants.lock().await, vec![tenant]);
    assert_eq!(
        *state.ancestry_bodies.lock().await,
        vec![StubAncestryRequest {
            workflow_instance_ids: vec![workflow_instance_id],
            task_instance_ids: vec![first_task_id, second_task_id],
        }]
    );
    assert_eq!(
        reader
            .event_history_page(
                &EventHistoryFilter {
                    workflow_id: Some(workflow_id),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap()
            .matching_count,
        3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolved_child_exposes_no_partial_batch_and_retry_commits_all_rows() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let tenant = tickr_proto::TenantId::from_slug("transactional").as_uuid();
    let workflow_id = Uuid::from_u128(130_000);
    let workflow_instance_id = Uuid::from_u128(130_001);
    let first_task_id = Uuid::from_u128(130_002);
    let second_task_id = Uuid::from_u128(130_003);
    let archived_at = Utc::now() - chrono::Duration::seconds(10);
    let rows = vec![
        child_event(
            130_100,
            "TaskCompleted",
            serde_json::json!({"TaskCompleted": {"task_instance_id": first_task_id}}),
            archived_at,
        ),
        child_event(
            130_101,
            "TaskFailed",
            serde_json::json!({"TaskFailed": {"task_instance_id": second_task_id}}),
            archived_at + chrono::Duration::seconds(1),
        ),
    ];
    let incomplete_state = ancestry_state(
        rows.clone(),
        true,
        StatusCode::OK,
        Vec::new(),
        vec![StubTaskAncestry {
            task_instance_id: first_task_id,
            workflow_instance_id,
            workflow_id,
        }],
    );
    let incomplete_url = spawn_stub_coordinator(Arc::clone(&incomplete_state)).await;
    let (writer, reader) = repositories(&pool);

    assert!(matches!(
        pull_once(&writer, &events_client(&incomplete_url), tenant).await,
        Err(EventsPullError::InvalidContext)
    ));
    assert_eq!(incomplete_state.ancestry_requests.load(Ordering::SeqCst), 1);
    assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 0);
    assert!(writer.event_archive_cursor().await.unwrap().is_none());

    let complete_state = ancestry_state(
        rows,
        true,
        StatusCode::OK,
        Vec::new(),
        vec![
            StubTaskAncestry {
                task_instance_id: first_task_id,
                workflow_instance_id,
                workflow_id,
            },
            StubTaskAncestry {
                task_instance_id: second_task_id,
                workflow_instance_id,
                workflow_id,
            },
        ],
    );
    let complete_url = spawn_stub_coordinator(Arc::clone(&complete_state)).await;
    assert_eq!(
        pull_once(&writer, &events_client(&complete_url), tenant)
            .await
            .unwrap()
            .inserted,
        2
    );
    assert_eq!(complete_state.ancestry_requests.load(Ordering::SeqCst), 1);
    assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ancestry_http_statuses_are_typed_and_never_expose_event_rows() {
    let Some((_guard, pool)) = conductor_pg().await else {
        return;
    };
    let tenant = tickr_proto::TenantId::from_slug("ancestry-status").as_uuid();
    let task_instance_id = Uuid::from_u128(140_001);
    let archived_at = Utc::now() - chrono::Duration::seconds(10);
    let rows = vec![child_event(
        140_100,
        "TaskCompleted",
        serde_json::json!({"TaskCompleted": {"task_instance_id": task_instance_id}}),
        archived_at,
    )];
    let (writer, reader) = repositories(&pool);

    for status in [
        StatusCode::BAD_REQUEST,
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::GATEWAY_TIMEOUT,
    ] {
        let state = ancestry_state(rows.clone(), true, status, Vec::new(), Vec::new());
        let url = spawn_stub_coordinator(Arc::clone(&state)).await;
        let error = pull_once(&writer, &events_client(&url), tenant)
            .await
            .unwrap_err();
        match status {
            StatusCode::BAD_REQUEST | StatusCode::INTERNAL_SERVER_ERROR => {
                assert!(matches!(
                    error,
                    EventsPullError::UnexpectedStatus(actual) if actual == status
                ));
            }
            StatusCode::UNAUTHORIZED => {
                assert!(matches!(error, EventsPullError::Unauthenticated));
            }
            StatusCode::FORBIDDEN => {
                assert!(matches!(error, EventsPullError::Forbidden));
            }
            StatusCode::SERVICE_UNAVAILABLE => {
                assert!(matches!(error, EventsPullError::Unavailable));
            }
            StatusCode::GATEWAY_TIMEOUT => {
                assert!(matches!(error, EventsPullError::Timeout));
            }
            _ => unreachable!(),
        }
        assert_eq!(state.ancestry_requests.load(Ordering::SeqCst), 1);
        assert_eq!(*state.ancestry_tenants.lock().await, vec![tenant]);
        assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 0);
        assert!(writer.event_archive_cursor().await.unwrap().is_none());
    }
}
