//! Integration test for the API component's merged task-list path:
//!
//!   - The selected read-only repository rehydrates archived Task projections
//!     in stable completion/UUID order.
//! - `control_plane_client::list_task_instances` decodes the Control plane's
//!   live response into the same DTO the API serves.
//! - `merge_tasks` combines live + archive with archive-wins-on-collision.
//! - The Control-plane client's default timeout is the Conductor's 1.5s value.
//!
//! Requires Docker (testcontainers Postgres) for the archive half. The fake
//! Control plane runs purely in-process.

#![cfg(not(madsim))]

use async_nats::Client as NatsClient;
use axum::{extract::Path, http::StatusCode, response::IntoResponse, routing::get, Json, Router};
use sqlx::postgres::PgPoolOptions;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_api::http::control_plane_client::{ControlPlaneClient, DEFAULT_TIMEOUT};
use tickr_api::http::dto::TaskInstanceResponse;
use tickr_api::http::live_archive_merge::merge_tasks;
use tickr_migrations::backend::ReadOnlyRepositoryBundle;
use tickr_proto::instance as ip;
use uuid::Uuid;

mod common;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_query_returns_task_projections_in_completion_order(
) -> Result<(), Box<dyn std::error::Error>> {
    let container = match Postgres::default().start().await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("skipping: testcontainers Postgres unavailable: {}", e);
            return Ok(());
        }
    };
    let port = container.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", port);
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await?;
    tickr_migrations::apply_target(tickr_migrations::MigrationTarget::Conductor, &pool).await?;

    // The parent archive row satisfies the task table's foreign key. Each task
    // payload is constructed from the published snapshot projection directly.
    let wf = Uuid::new_v4();
    let wi = Uuid::new_v4();
    common::insert_instance(&pool, &common::instance_blob(wi, wf, "Completed", None)).await;
    let first = snapshot_task(Uuid::new_v4(), Uuid::new_v4(), "extract", "Completed");
    insert_archived_task(&pool, wi, wf, &first).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let second = snapshot_task(Uuid::new_v4(), Uuid::new_v4(), "load", "Failed");
    insert_archived_task(&pool, wi, wf, &second).await;

    let repository = ReadOnlyRepositoryBundle::from_postgres_pool(pool.clone());
    let rows = repository.archived_task_instances(wi).await?;
    assert_eq!(rows.len(), 2, "both task records must be returned");
    assert_eq!(rows[0].id, first.id, "oldest archived_at first");
    assert_eq!(rows[0].name, "extract");
    assert_eq!(rows[1].id, second.id);
    assert_eq!(rows[1].name, "load");
    // The workflow/instance ids the embedded task projection omits are supplied
    // from the task archive's indexed parent identity.
    assert_eq!(rows[0].workflow_instance_id, wi.to_string());
    assert_eq!(rows[0].workflow_id, wf.to_string());
    Ok(())
}

fn snapshot_task(id: Uuid, task_id: Uuid, name: &str, state: &str) -> ip::SnapshotTaskInstance {
    ip::SnapshotTaskInstance {
        id: id.to_string(),
        task_instance_code: String::new(),
        task_id: task_id.to_string(),
        name: name.to_string(),
        task_type: "RegularTask".to_string(),
        state: state.to_string(),
        executor_id: None,
        attempt: 0,
        started_at: None,
        completed_at: None,
        cancel_reason: None,
        kill_confirmation: None,
        transitions: Vec::new(),
    }
}

async fn insert_archived_task(
    pool: &sqlx::PgPool,
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
    task: &ip::SnapshotTaskInstance,
) {
    sqlx::query(
        r#"
        INSERT INTO task_instances
            (id, workflow_instance_id, workflow_id, task_id, name, state, task_instance, attempt)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        "#,
    )
    .bind(Uuid::parse_str(&task.id).expect("task instance id"))
    .bind(workflow_instance_id)
    .bind(workflow_id)
    .bind(Uuid::parse_str(&task.task_id).expect("task id"))
    .bind(&task.name)
    .bind(&task.state)
    .bind(serde_json::to_value(task).expect("serialize task projection"))
    .bind(task.attempt as i32)
    .execute(pool)
    .await
    .expect("insert archived task");
}

/// Spawn a fake Control plane serving the live task-list route.
async fn spawn_fake_control_plane<F, Fut>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(String) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = axum::response::Response> + Send + 'static,
{
    let app = Router::new().route(
        "/api/workflows/instances/{id}/tasks",
        get({
            move |Path(id): Path<String>| {
                let handler = handler.clone();
                async move { handler(id).await }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind fake Control plane");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap_or(()) });
    (format!("http://{}", addr), handle)
}

async fn start_nats() -> Option<(
    testcontainers_modules::testcontainers::ContainerAsync<Nats>,
    NatsClient,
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
    let client = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .ok()?;
    Some((container, client))
}

async fn spawn_api(nats: NatsClient, pool: Arc<sqlx::PgPool>, control_plane_url: &str) -> String {
    let control_plane = Arc::new(
        ControlPlaneClient::new(
            control_plane_url.to_string(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            true,
        )
        .expect("Control-plane client"),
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
        Arc::new(ReadOnlyRepositoryBundle::from_postgres_pool(
            pool.as_ref().clone(),
        )),
        control_plane,
        logs,
    );
    let app = tickr_api::http::routes::build_router(state);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind API component");
    let address = listener.local_addr().expect("API component address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve API component");
    });
    format!("http://{address}")
}

fn task_response(id: &str, state: &str, attempt: u32) -> TaskInstanceResponse {
    TaskInstanceResponse {
        id: id.to_string(),
        task_instance_code: String::new(),
        task_id: Uuid::new_v4().to_string(),
        workflow_instance_id: Uuid::new_v4().to_string(),
        workflow_instance_code: String::new(),
        workflow_id: Uuid::new_v4().to_string(),
        name: "t".to_string(),
        task_type: "RegularTask".to_string(),
        state: state.to_string(),
        executor_id: None,
        attempt,
    }
}

fn routed_task(
    id: Uuid,
    task_id: Uuid,
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
    state: &str,
    attempt: u32,
) -> TaskInstanceResponse {
    TaskInstanceResponse {
        id: id.to_string(),
        task_instance_code: String::new(),
        task_id: task_id.to_string(),
        workflow_instance_id: workflow_instance_id.to_string(),
        workflow_instance_code: String::new(),
        workflow_id: workflow_id.to_string(),
        name: format!("task-{task_id}"),
        task_type: "RegularTask".to_string(),
        state: state.to_string(),
        executor_id: None,
        attempt,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_plane_client_decodes_live_task_list() -> Result<(), Box<dyn std::error::Error>> {
    let (base, _server) = spawn_fake_control_plane(|_id| async move {
        Json(vec![
            task_response(&Uuid::new_v4().to_string(), "Running", 0),
            task_response(&Uuid::new_v4().to_string(), "Queued", 0),
        ])
        .into_response()
    })
    .await;

    let client =
        ControlPlaneClient::new(base, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", true).unwrap();
    let live = client.list_task_instances(Uuid::new_v4()).await?;
    assert_eq!(live.len(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_tasks_resolves_collision_to_archive() {
    // Same task id in both halves; archive carries the higher attempt. Archive
    // must win the dedup.
    let live = vec![task_response("shared", "Running", 0)];
    let archive = vec![task_response("shared", "Failed", 2)];
    let merged = merge_tasks(live, archive);
    assert_eq!(merged.len(), 1, "collision collapses to one row");
    assert_eq!(merged[0].state, "Failed", "archive wins");
    assert_eq!(merged[0].attempt, 2, "archived attempt survives");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_instance_collection_orders_then_limits_and_keeps_headers_independent(
) -> Result<(), Box<dyn std::error::Error>> {
    let _postgres = match Postgres::default().start().await {
        Ok(container) => container,
        Err(error) => {
            eprintln!("skipping: testcontainers Postgres unavailable: {error}");
            return Ok(());
        }
    };
    let port = _postgres.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = Arc::new(
        PgPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await?,
    );
    tickr_migrations::apply_target(tickr_migrations::MigrationTarget::Conductor, pool.as_ref())
        .await?;
    let Some((_nats, nats)) = start_nats().await else {
        return Ok(());
    };

    let workflow_id = Uuid::from_u128(100);
    let workflow_instance_id = Uuid::from_u128(200);
    common::insert_instance(
        pool.as_ref(),
        &common::instance_blob(
            workflow_instance_id,
            workflow_id,
            "Completed",
            Some("2026-01-01T00:00:00Z"),
        ),
    )
    .await;

    let first_task_id = Uuid::from_u128(10);
    let second_task_id = Uuid::from_u128(20);
    let first_archive_id = Uuid::from_u128(4);
    let second_archive_id = Uuid::from_u128(2);
    let mut first_archive = snapshot_task(
        first_archive_id,
        first_task_id,
        "first-archive",
        "Completed",
    );
    first_archive.attempt = 1;
    insert_archived_task(
        pool.as_ref(),
        workflow_instance_id,
        workflow_id,
        &first_archive,
    )
    .await;
    let second_archive = snapshot_task(
        second_archive_id,
        second_task_id,
        "second-archive",
        "Completed",
    );
    insert_archived_task(
        pool.as_ref(),
        workflow_instance_id,
        workflow_id,
        &second_archive,
    )
    .await;

    let first_live_id = Uuid::from_u128(3);
    let second_live_id = Uuid::from_u128(1);
    let live_rows = vec![
        routed_task(
            second_live_id,
            second_task_id,
            workflow_instance_id,
            workflow_id,
            "Running",
            0,
        ),
        routed_task(
            first_live_id,
            first_task_id,
            workflow_instance_id,
            workflow_id,
            "Running",
            0,
        ),
    ];
    let (live_control_plane, _live_server) = spawn_fake_control_plane(move |_id| {
        let rows = live_rows.clone();
        async move { Json(rows).into_response() }
    })
    .await;
    let live_api = spawn_api(nats.clone(), Arc::clone(&pool), &live_control_plane).await;
    let client = reqwest::Client::new();
    let expected_ids = [
        first_live_id.to_string(),
        first_archive_id.to_string(),
        second_live_id.to_string(),
        second_archive_id.to_string(),
    ];

    let omitted = client
        .get(format!(
            "{live_api}/api/workflows/instances/{workflow_instance_id}/tasks"
        ))
        .send()
        .await?;
    assert_eq!(omitted.status(), 200);
    assert_eq!(omitted.headers()["x-live-data-available"], "true");
    assert_eq!(omitted.headers()["x-tickr-result-truncated"], "false");
    let rows: Vec<serde_json::Value> = omitted.json().await?;
    let ids: Vec<_> = rows
        .iter()
        .map(|row| row["id"].as_str().expect("Task-instance identity"))
        .collect();
    assert_eq!(
        ids, expected_ids,
        "Task identity, Attempt, then Task-instance identity ascending"
    );

    for (limit, expected_len, truncated) in [(5, 4, "false"), (4, 4, "false"), (3, 3, "true")] {
        let response = client
            .get(format!(
                "{live_api}/api/workflows/instances/{workflow_instance_id}/tasks?limit={limit}"
            ))
            .send()
            .await?;
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["x-live-data-available"], "true");
        assert_eq!(response.headers()["x-tickr-result-truncated"], truncated);
        let rows: Vec<serde_json::Value> = response.json().await?;
        assert_eq!(rows.len(), expected_len);
        let ids: Vec<_> = rows
            .iter()
            .map(|row| row["id"].as_str().expect("Task-instance identity"))
            .collect();
        assert_eq!(ids, &expected_ids[..expected_len]);
    }

    for valid_limit in [1, 200] {
        let response = client
            .get(format!(
                "{live_api}/api/workflows/instances/{workflow_instance_id}/tasks?limit={valid_limit}"
            ))
            .send()
            .await?;
        assert_eq!(response.status(), 200, "limit {valid_limit} is accepted");
    }
    for invalid_limit in [0, 201] {
        let response = client
            .get(format!(
                "{live_api}/api/workflows/instances/{workflow_instance_id}/tasks?limit={invalid_limit}"
            ))
            .send()
            .await?;
        assert_eq!(response.status(), 400, "limit {invalid_limit} is rejected");
    }

    let (unavailable_control_plane, _unavailable_server) = spawn_fake_control_plane(
        |_id| async move { StatusCode::SERVICE_UNAVAILABLE.into_response() },
    )
    .await;
    let degraded_api = spawn_api(nats, Arc::clone(&pool), &unavailable_control_plane).await;

    let degraded_omitted = client
        .get(format!(
            "{degraded_api}/api/workflows/instances/{workflow_instance_id}/tasks"
        ))
        .send()
        .await?;
    assert_eq!(degraded_omitted.status(), 200);
    assert_eq!(degraded_omitted.headers()["x-live-data-available"], "false");
    assert_eq!(
        degraded_omitted.headers()["x-tickr-result-truncated"],
        "false"
    );
    assert_eq!(
        degraded_omitted
            .json::<Vec<serde_json::Value>>()
            .await?
            .len(),
        2
    );

    let degraded_limited = client
        .get(format!(
            "{degraded_api}/api/workflows/instances/{workflow_instance_id}/tasks?limit=1"
        ))
        .send()
        .await?;
    assert_eq!(degraded_limited.status(), 200);
    assert_eq!(degraded_limited.headers()["x-live-data-available"], "false");
    assert_eq!(
        degraded_limited.headers()["x-tickr-result-truncated"],
        "true"
    );
    assert_eq!(
        degraded_limited
            .json::<Vec<serde_json::Value>>()
            .await?
            .len(),
        1
    );

    Ok(())
}

#[test]
fn control_plane_client_default_timeout_is_1500ms() {
    assert_eq!(
        DEFAULT_TIMEOUT,
        Duration::from_millis(1_500),
        "matches the conductor's coordinator-call budget"
    );
}
