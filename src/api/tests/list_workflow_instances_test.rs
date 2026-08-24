//! Integration test for the API component's merged list-instances path:
//!
//!   - the selected archive repository returns Workflow-instance rows newest
//!     first with stable tie-breaks.
//! - `control_plane_client::list_workflow_instances` decodes the Control
//!   plane's live response into the same DTO the API serves.
//! - The merge resolves collisions with the archive row winning and combines
//!   live and archive rows disjointly.
//!
//! Requires Docker (testcontainers Postgres) for the archive half. The fake
//! Control plane runs purely in-process.

#![cfg(not(madsim))]

use async_nats::Client as NatsClient;
use axum::{extract::Path, http::StatusCode, response::IntoResponse, routing::get, Json, Router};
use sqlx::postgres::PgPoolOptions;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_api::http::control_plane_client::ControlPlaneClient;
use tickr_api::http::dto::WorkflowInstanceResponse;
use tickr_api::http::live_archive_merge::merge_instances;
use tickr_migrations::archive_repository::ArchivePage;
use tickr_migrations::backend::ReadOnlyRepositoryBundle;
use uuid::Uuid;

mod common;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_query_returns_rows_for_workflow_newest_first(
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

    let wf = Uuid::new_v4();
    let earlier_id = Uuid::new_v4();
    common::insert_instance(
        &pool,
        &common::instance_blob(earlier_id, wf, "Completed", None),
    )
    .await;
    // Force a non-zero archived_at gap so the order assertion is meaningful.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let later_id = Uuid::new_v4();
    common::insert_instance(&pool, &common::instance_blob(later_id, wf, "Failed", None)).await;

    let repository = ReadOnlyRepositoryBundle::from_postgres_pool(pool.clone());
    let rows = repository
        .archived_workflow_instances(wf, ArchivePage::unbounded())
        .await?;
    assert_eq!(rows.len(), 2, "both rows must be returned");
    assert_eq!(rows[0].id, later_id.to_string(), "newest archived_at first");
    assert_eq!(rows[1].id, earlier_id.to_string());
    Ok(())
}

/// Spawn an Axum router with the given handler at the Control-plane live-instances route.
async fn spawn_fake_control_plane<F, Fut>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(String) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = axum::response::Response> + Send + 'static,
{
    let app = Router::new().route(
        "/api/workflows/{id}/instances",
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

fn live_instance(id: Uuid, workflow_id: Uuid, scheduled_at: &str) -> WorkflowInstanceResponse {
    WorkflowInstanceResponse {
        id: id.to_string(),
        workflow_instance_code: String::new(),
        workflow_id: workflow_id.to_string(),
        workflow_version: 0,
        name: format!("live-{id}"),
        state: "Running".to_string(),
        scheduled_at: Some(scheduled_at.to_string()),
        task_count: 0,
        completed_tasks: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_plane_client_decodes_list_of_instances() -> Result<(), Box<dyn std::error::Error>>
{
    let wf = Uuid::new_v4();
    let (base, _server) = spawn_fake_control_plane(move |_id| async move {
        Json(vec![
            WorkflowInstanceResponse {
                id: Uuid::new_v4().to_string(),
                workflow_instance_code: String::new(),
                workflow_id: wf.to_string(),
                workflow_version: 0,
                name: String::new(),
                state: "Running".to_string(),
                scheduled_at: None,
                task_count: 0,
                completed_tasks: 0,
            },
            WorkflowInstanceResponse {
                id: Uuid::new_v4().to_string(),
                workflow_instance_code: String::new(),
                workflow_id: wf.to_string(),
                workflow_version: 0,
                name: String::new(),
                state: "Scheduled".to_string(),
                scheduled_at: None,
                task_count: 0,
                completed_tasks: 0,
            },
        ])
        .into_response()
    })
    .await;

    let client =
        ControlPlaneClient::new(base, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", true).unwrap();
    let live = client.list_workflow_instances(wf).await?;
    assert_eq!(live.len(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_plane_timeout_surfaces_as_typed_error() -> Result<(), Box<dyn std::error::Error>> {
    let (base, _server) = spawn_fake_control_plane(|_id| async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        (StatusCode::OK, "late").into_response()
    })
    .await;

    // The handler degrades to archive-only on any Control-plane HTTP error; this asserts
    // the client surfaces the timeout the handler keys its `live_data_available:
    // false` branch off of.
    let client = ControlPlaneClient::with_timeout(
        base,
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        true,
        Duration::from_millis(100),
    )
    .unwrap();
    let err = client
        .list_workflow_instances(Uuid::new_v4())
        .await
        .expect_err("expected timeout");
    assert!(
        matches!(
            err,
            tickr_api::http::control_plane_client::ControlPlaneClientError::Timeout
        ),
        "got {:?}",
        err
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_includes_live_and_archive_disjointly() {
    let live = vec![WorkflowInstanceResponse {
        id: "a".to_string(),
        workflow_instance_code: String::new(),
        workflow_id: "w".to_string(),
        workflow_version: 0,
        name: String::new(),
        state: "Running".to_string(),
        scheduled_at: None,
        task_count: 0,
        completed_tasks: 0,
    }];
    let archive = vec![WorkflowInstanceResponse {
        id: "b".to_string(),
        workflow_instance_code: String::new(),
        workflow_id: "w".to_string(),
        workflow_version: 0,
        name: String::new(),
        state: "Completed".to_string(),
        scheduled_at: None,
        task_count: 0,
        completed_tasks: 0,
    }];
    let merged = merge_instances(live, archive);
    let ids: HashSet<&str> = merged.iter().map(|i| i.id.as_str()).collect();
    assert_eq!(merged.len(), 2);
    assert!(ids.contains("a"));
    assert!(ids.contains("b"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_resolves_collision_to_archive() {
    let live = vec![WorkflowInstanceResponse {
        id: "z".to_string(),
        workflow_instance_code: String::new(),
        workflow_id: "w".to_string(),
        workflow_version: 0,
        name: String::new(),
        state: "Running".to_string(),
        scheduled_at: None,
        task_count: 0,
        completed_tasks: 0,
    }];
    let archive = vec![WorkflowInstanceResponse {
        id: "z".to_string(),
        workflow_instance_code: String::new(),
        workflow_id: "w".to_string(),
        workflow_version: 0,
        name: String::new(),
        state: "Completed".to_string(),
        scheduled_at: None,
        task_count: 0,
        completed_tasks: 0,
    }];
    let merged = merge_instances(live, archive);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].state, "Completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_instance_collection_orders_then_limits_and_keeps_headers_independent(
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
    let oldest_archive_id = Uuid::from_u128(2);
    let newest_archive_id = Uuid::from_u128(4);
    common::insert_instance(
        pool.as_ref(),
        &common::instance_blob(
            oldest_archive_id,
            workflow_id,
            "Completed",
            Some("2026-01-01T00:00:00Z"),
        ),
    )
    .await;
    common::insert_instance(
        pool.as_ref(),
        &common::instance_blob(
            newest_archive_id,
            workflow_id,
            "Completed",
            Some("2026-01-03T00:00:00Z"),
        ),
    )
    .await;

    let tied_live_id = Uuid::from_u128(1);
    let middle_live_id = Uuid::from_u128(3);
    let live_rows = vec![
        live_instance(middle_live_id, workflow_id, "2026-01-02T00:00:00Z"),
        live_instance(tied_live_id, workflow_id, "2026-01-03T00:00:00Z"),
    ];
    let (live_control_plane, _live_server) = spawn_fake_control_plane(move |_id| {
        let rows = live_rows.clone();
        async move { Json(rows).into_response() }
    })
    .await;
    let live_api = spawn_api(nats.clone(), Arc::clone(&pool), &live_control_plane).await;
    let client = reqwest::Client::new();
    let expected_ids = [
        newest_archive_id.to_string(),
        tied_live_id.to_string(),
        middle_live_id.to_string(),
        oldest_archive_id.to_string(),
    ];

    let omitted = client
        .get(format!("{live_api}/api/workflows/{workflow_id}/instances"))
        .send()
        .await?;
    assert_eq!(omitted.status(), 200);
    assert_eq!(omitted.headers()["x-live-data-available"], "true");
    assert_eq!(omitted.headers()["x-tickr-result-truncated"], "false");
    let rows: Vec<serde_json::Value> = omitted.json().await?;
    let ids: Vec<_> = rows
        .iter()
        .map(|row| row["id"].as_str().expect("Workflow-instance identity"))
        .collect();
    assert_eq!(ids, expected_ids, "scheduled time then identity descending");

    let local_date = client
        .get(format!(
            "{live_api}/api/workflows/{workflow_id}/instances?date=2026-01-03&tz=UTC"
        ))
        .send()
        .await?;
    assert_eq!(local_date.status(), 200);
    assert_eq!(local_date.headers()["x-live-data-available"], "true");
    assert_eq!(local_date.headers()["x-tickr-result-truncated"], "false");
    let rows: Vec<serde_json::Value> = local_date.json().await?;
    let ids: Vec<_> = rows
        .iter()
        .map(|row| row["id"].as_str().expect("Workflow-instance identity"))
        .collect();
    assert_eq!(ids, &expected_ids[..2], "omission preserves date filtering");

    for (limit, expected_len, truncated) in [(5, 4, "false"), (4, 4, "false"), (3, 3, "true")] {
        let response = client
            .get(format!(
                "{live_api}/api/workflows/{workflow_id}/instances?limit={limit}"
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
            .map(|row| row["id"].as_str().expect("Workflow-instance identity"))
            .collect();
        assert_eq!(ids, &expected_ids[..expected_len]);
    }

    for valid_limit in [1, 200] {
        let response = client
            .get(format!(
                "{live_api}/api/workflows/{workflow_id}/instances?limit={valid_limit}"
            ))
            .send()
            .await?;
        assert_eq!(response.status(), 200, "limit {valid_limit} is accepted");
    }
    for invalid_limit in [0, 201] {
        let response = client
            .get(format!(
                "{live_api}/api/workflows/{workflow_id}/instances?limit={invalid_limit}"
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
            "{degraded_api}/api/workflows/{workflow_id}/instances"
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
            "{degraded_api}/api/workflows/{workflow_id}/instances?limit=1"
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
