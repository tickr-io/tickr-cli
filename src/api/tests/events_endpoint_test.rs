//! HTTP integration coverage for the complete Event-history routes.
//!
//! The tests drive the real Axum router in process against the migrated
//! Postgres repository. They cover the global route and both scoped routes,
//! including opaque snapshot cursors and the fail-closed context-backfill gate.

#![cfg(not(madsim))]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_nats::Client as NatsClient;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Map, Value};
use sqlx::postgres::PgPoolOptions;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tickr_migrations::backend::WriterRepositoryBundle;
use tickr_migrations::event_repository::{EventProjectionInput, ResolvedEventProjection};
use tower::Service;
use uuid::Uuid;

struct TestApi {
    _postgres: ContainerAsync<Postgres>,
    _nats: ContainerAsync<Nats>,
    pool: sqlx::PgPool,
    writer: WriterRepositoryBundle,
    app: Router,
}

impl TestApi {
    async fn start() -> Option<Self> {
        let postgres = match Postgres::default().start().await {
            Ok(container) => container,
            Err(error) => {
                eprintln!("skipping: Postgres testcontainer unavailable: {error}");
                return None;
            }
        };
        let port = postgres.get_host_port_ipv4(5432).await.ok()?;
        let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await
            .ok()?;
        tickr_migrations::apply_target(tickr_migrations::MigrationTarget::Conductor, &pool)
            .await
            .ok()?;

        let cmd = NatsServerCmd::default().with_jetstream();
        let nats_container = match Nats::default().with_cmd(&cmd).start().await {
            Ok(container) => container,
            Err(error) => {
                eprintln!("skipping: NATS testcontainer unavailable: {error}");
                return None;
            }
        };
        let nats_port = nats_container.get_host_port_ipv4(4222).await.ok()?;
        let nats_url = format!("nats://127.0.0.1:{nats_port}");
        let mut nats = None;
        for _ in 0..20 {
            if let Ok(client) = async_nats::connect(&nats_url).await {
                nats = Some(client);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let nats = nats?;
        let writer = WriterRepositoryBundle::from_postgres_pool(pool.clone());
        let app = build_test_router(nats, pool.clone());

        Some(Self {
            _postgres: postgres,
            _nats: nats_container,
            pool,
            writer,
            app,
        })
    }
}

fn build_test_router(nats: NatsClient, pool: sqlx::PgPool) -> Router {
    let control_plane = Arc::new(
        tickr_api::http::control_plane_client::ControlPlaneClient::new(
            "http://127.0.0.1:1".to_owned(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            true,
        )
        .expect("control-plane client"),
    );
    let s3 = opendal::services::S3::default()
        .bucket("ignored")
        .endpoint("http://127.0.0.1:1")
        .access_key_id("x")
        .secret_access_key("x")
        .region("us-east-1");
    let minio = opendal::Operator::new(s3).expect("S3 stub").finish();
    let logs = Arc::new(tickr_api::http::logs_resolver::LogsResolver::new(
        minio,
        Arc::new(tickr_executor::log_stream::AllNatsLogStreamProvider::new(
            Arc::new(nats.clone()),
            Duration::from_secs(5),
        )),
    ));
    let state = tickr_api::http::routes::build_app_state(
        Arc::new(nats),
        Arc::new(tickr_migrations::backend::ReadOnlyRepositoryBundle::from_postgres_pool(pool)),
        control_plane,
        logs,
    );
    tickr_api::http::routes::build_router(state)
}

fn tagged_projection(event_type: &str, fields: Value) -> ResolvedEventProjection {
    let mut payload = Map::new();
    payload.insert(event_type.to_owned(), fields);
    EventProjectionInput {
        id: Uuid::new_v4(),
        ts: Utc::now(),
        event_type: event_type.to_owned(),
        payload: Value::Object(payload),
        archived_at: Utc::now(),
    }
    .with_derived_context()
}

fn workflow_event(event_type: &str, workflow_instance_id: Uuid) -> ResolvedEventProjection {
    tagged_projection(
        event_type,
        json!({ "workflow_instance_id": workflow_instance_id }),
    )
}

fn task_created_event(task_instance_id: Uuid) -> ResolvedEventProjection {
    tagged_projection(
        "TaskInstanceCreated",
        json!({ "task_instance_id": task_instance_id }),
    )
}

fn child_only_task_event(
    workflow_id: Uuid,
    workflow_instance_id: Uuid,
    task_instance_id: Uuid,
) -> ResolvedEventProjection {
    let mut projection = task_created_event(task_instance_id);
    projection.context.workflow_id = Some(workflow_id);
    projection.context.workflow_instance_id = Some(workflow_instance_id);
    projection
}

async fn get_json(app: &Router, uri: &str) -> (StatusCode, Value) {
    let mut app = app.clone();
    let response = app
        .call(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("router response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice(&bytes).expect("JSON response");
    (status, body)
}

fn assert_event_page_shape(page: &Value) {
    let object = page.as_object().expect("EventPage object");
    let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = BTreeSet::from([
        "items",
        "matching_count",
        "snapshot_high_water",
        "older_cursor",
        "newer_cursor",
        "at_live_head",
    ]);
    assert_eq!(actual, expected, "EventPage fields changed");
    assert!(page["items"].is_array());
    assert!(page["matching_count"].is_i64());
    assert!(page["snapshot_high_water"].is_i64());
    assert!(page["older_cursor"].is_null() || page["older_cursor"].is_string());
    assert!(page["newer_cursor"].is_null() || page["newer_cursor"].is_string());
    assert!(page["at_live_head"].is_boolean());

    for item in page["items"].as_array().expect("items") {
        let actual = item
            .as_object()
            .expect("Event object")
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        assert_eq!(
            actual,
            BTreeSet::from([
                "seq",
                "id",
                "server_event_code",
                "ts",
                "event_type",
                "payload",
                "normalized",
            ]),
            "Event fields changed"
        );
    }
}

fn page_seqs(page: &Value) -> Vec<i64> {
    page["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|item| item["seq"].as_i64().expect("numeric seq"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_routes_enforce_snapshot_filter_scope_and_backfill_contract() {
    let Some(api) = TestApi::start().await else {
        return;
    };

    // Alternating Workflow and Task rows prove that the Event-type filter is
    // applied before the fixed 200-row page cap. There are 230 matching rows,
    // but only 100 of them occur among the newest 200 unfiltered rows.
    let global_workflow_instance = Uuid::new_v4();
    let global_task_instance = Uuid::new_v4();
    let mut history = Vec::with_capacity(460);
    for index in 0..460 {
        history.push(if index % 2 == 0 {
            workflow_event("WorkflowCompleted", global_workflow_instance)
        } else {
            task_created_event(global_task_instance)
        });
    }
    api.writer
        .insert_event_page(&history)
        .await
        .expect("seed global history");

    let (status, first) = get_json(&api.app, "/api/events?event_type=WorkflowCompleted").await;
    assert_eq!(status, StatusCode::OK);
    assert_event_page_shape(&first);
    assert_eq!(first["matching_count"], 230);
    assert_eq!(first["snapshot_high_water"], 460);
    assert_eq!(first["items"].as_array().unwrap().len(), 200);
    assert_eq!(
        page_seqs(&first),
        (61..=459).rev().step_by(2).collect::<Vec<_>>()
    );
    assert!(first["older_cursor"].is_string());
    assert!(first["newer_cursor"].is_null());
    assert_eq!(first["at_live_head"], true);
    assert!(first["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["event_type"] == "WorkflowCompleted"));

    let older_cursor = first["older_cursor"]
        .as_str()
        .expect("older cursor")
        .to_owned();
    assert!(
        older_cursor.starts_with("ev1.") && older_cursor.parse::<i64>().is_err(),
        "navigation cursor must remain opaque rather than exposing a sequence"
    );

    // Rows arriving after the cursor was issued must not move its high-water
    // or appear while traversing that snapshot.
    let new_head = (0..5)
        .map(|_| workflow_event("WorkflowCompleted", global_workflow_instance))
        .collect::<Vec<_>>();
    api.writer
        .insert_event_page(&new_head)
        .await
        .expect("seed post-snapshot head");
    let (status, fresh) = get_json(&api.app, "/api/events?event_type=WorkflowCompleted").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fresh["matching_count"], 235);
    assert_eq!(fresh["snapshot_high_water"], 465);
    assert_eq!(page_seqs(&fresh)[0], 465);

    let (status, older) = get_json(
        &api.app,
        &format!("/api/events?event_type=WorkflowCompleted&cursor={older_cursor}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_event_page_shape(&older);
    assert_eq!(older["matching_count"], 230);
    assert_eq!(older["snapshot_high_water"], 460);
    assert_eq!(
        page_seqs(&older),
        (1..=59).rev().step_by(2).collect::<Vec<_>>()
    );
    assert!(older["older_cursor"].is_null());
    assert!(older["newer_cursor"].is_string());
    assert_eq!(older["at_live_head"], false);

    let newer_cursor = older["newer_cursor"]
        .as_str()
        .expect("newer cursor")
        .to_owned();
    let (status, newer) = get_json(
        &api.app,
        &format!("/api/events?event_type=WorkflowCompleted&cursor={newer_cursor}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(newer["matching_count"], 230);
    assert_eq!(newer["snapshot_high_water"], 460);
    assert_eq!(page_seqs(&newer), page_seqs(&first));
    assert!(newer["older_cursor"].is_string());
    assert!(newer["newer_cursor"].is_null());
    assert_eq!(newer["at_live_head"], true);

    let (status, _) = get_json(
        &api.app,
        &format!(
            "/api/events?event_type=WorkflowCompleted&category=Workflow&cursor={older_cursor}"
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a cursor cannot be replayed under changed filters"
    );

    // The Workflow-scoped route includes the child-only creation Event via its
    // persisted ancestry, while both scoped routes exclude neighboring
    // Workflow and Task instances.
    let workflow_id_a = Uuid::new_v4();
    let workflow_instance_a = Uuid::new_v4();
    let task_instance_a = Uuid::new_v4();
    let task_id_a = Uuid::new_v4();
    let workflow_id_b = Uuid::new_v4();
    let workflow_instance_b = Uuid::new_v4();
    let task_instance_b = Uuid::new_v4();
    let scoped = vec![
        child_only_task_event(workflow_id_a, workflow_instance_a, task_instance_a),
        tagged_projection(
            "TaskDelivered",
            json!({
                "workflow_instance_id": workflow_instance_a,
                "task_instance_id": task_instance_a,
                "task_id": task_id_a,
            }),
        ),
        workflow_event("WorkflowCompleted", workflow_instance_a),
        workflow_event("WorkflowFailed", workflow_instance_b),
        child_only_task_event(workflow_id_b, workflow_instance_b, task_instance_b),
    ];
    api.writer
        .insert_event_page(&scoped)
        .await
        .expect("seed scoped history");

    let workflow_path = format!("/api/workflows/instances/{workflow_instance_a}/events");
    let (status, workflow_page) = get_json(&api.app, &workflow_path).await;
    assert_eq!(status, StatusCode::OK);
    assert_event_page_shape(&workflow_page);
    assert_eq!(workflow_page["matching_count"], 3);
    let workflow_types = workflow_page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["event_type"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        workflow_types,
        BTreeSet::from(["TaskInstanceCreated", "TaskDelivered", "WorkflowCompleted",])
    );
    let child = workflow_page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["event_type"] == "TaskInstanceCreated")
        .expect("child-only Event rolls up to its Workflow instance");
    assert!(
        child["payload"]["TaskInstanceCreated"]
            .get("workflow_instance_id")
            .is_none(),
        "fixture must remain child-only on the archived payload"
    );

    let task_path =
        format!("/api/workflows/instances/{workflow_instance_a}/tasks/{task_instance_a}/events");
    let (status, task_page) = get_json(&api.app, &task_path).await;
    assert_eq!(status, StatusCode::OK);
    assert_event_page_shape(&task_page);
    assert_eq!(task_page["matching_count"], 2);
    assert_eq!(
        task_page["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["event_type"].as_str().unwrap())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["TaskDelivered", "TaskInstanceCreated"])
    );

    let mismatched_parent_path =
        format!("/api/workflows/instances/{workflow_instance_b}/tasks/{task_instance_a}/events");
    let (status, mismatched_parent_page) = get_json(&api.app, &mismatched_parent_path).await;
    assert_eq!(status, StatusCode::OK);
    assert_event_page_shape(&mismatched_parent_page);
    assert_eq!(mismatched_parent_page["matching_count"], 0);
    assert_eq!(mismatched_parent_page["items"], json!([]));
    assert_eq!(
        mismatched_parent_page["snapshot_high_water"],
        task_page["snapshot_high_water"]
    );
    assert!(mismatched_parent_page["older_cursor"].is_null());
    assert!(mismatched_parent_page["newer_cursor"].is_null());
    assert_eq!(mismatched_parent_page["at_live_head"], true);

    let empty_task_path = format!(
        "/api/workflows/instances/{workflow_instance_a}/tasks/{}/events",
        Uuid::new_v4()
    );
    let (status, empty_task_page) = get_json(&api.app, &empty_task_path).await;
    assert_eq!(status, StatusCode::OK);
    assert_event_page_shape(&empty_task_page);
    assert_eq!(empty_task_page["matching_count"], 0);
    assert_eq!(empty_task_page["items"], json!([]));
    assert_eq!(
        empty_task_page["snapshot_high_water"],
        task_page["snapshot_high_water"]
    );
    assert!(empty_task_page["older_cursor"].is_null());
    assert!(empty_task_page["newer_cursor"].is_null());
    assert_eq!(empty_task_page["at_live_head"], true);

    // A pending migrated-history context backfill fails closed on every Event
    // history surface, rather than serving an incomplete scope.
    sqlx::query(
        "UPDATE event_context_backfill_state \
         SET status = 'Pending', archived_at = NULL, event_id = NULL \
         WHERE singleton = 1",
    )
    .execute(&api.pool)
    .await
    .expect("mark context backfill pending");

    // Invalid path identities must fail before touching the unavailable
    // Server event projection.
    for (path, expected_error) in [
        (
            format!("/api/workflows/instances/not-a-uuid/tasks/{task_instance_a}/events"),
            "invalid events query: invalid workflow instance id",
        ),
        (
            format!("/api/workflows/instances/{workflow_instance_a}/tasks/not-a-uuid/events"),
            "invalid events query: invalid task instance id",
        ),
    ] {
        let (status, body) = get_json(&api.app, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"error": expected_error}));
    }
    for path in ["/api/events".to_owned(), workflow_path, task_path] {
        let (status, body) = get_json(&api.app, &path).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{path} must fail closed while ancestry is incomplete: {body}"
        );
    }
}
