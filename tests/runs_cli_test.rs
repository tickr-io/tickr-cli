use std::{
    collections::HashMap,
    net::SocketAddr,
    process::Command,
    sync::{Arc, Mutex},
};

use axum::{extract::Query, routing::get, Json, Router};
use tokio::sync::oneshot;

const WORKFLOW_ID: &str = "123e4567-e89b-12d3-a456-426614174000";
const INSTANCE_ID: &str = "00000000-0000-0000-0000-000000001d0c";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_list_preserves_name_code_uuid_and_uuid_only_filter() {
    let (query_tx, query_rx) = oneshot::channel();
    let query_tx = Arc::new(Mutex::new(Some(query_tx)));
    let app = Router::new().route(
        "/api/runs",
        get(move |Query(query): Query<HashMap<String, String>>| {
            let query_tx = Arc::clone(&query_tx);
            async move {
                if let Some(tx) = query_tx.lock().expect("query sender lock").take() {
                    tx.send(query).expect("capture query");
                }
                Json(serde_json::json!({
                    "items": [{
                        "id": INSTANCE_ID,
                        "workflow_instance_code": "WI-CX8BJJ",
                        "workflow_id": WORKFLOW_ID,
                        "workflow_version": 3,
                        "name": "nightly settlement",
                        "state": "Completed",
                        "scheduled_at": "2026-08-23T00:00:00Z",
                        "task_count": 4,
                        "archived_at": "2026-08-23T00:05:00Z"
                    }],
                    "next_cursor": null
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind runs API");
    let address = listener.local_addr().expect("runs API address");
    let server = tokio::spawn(async move { axum::serve(listener, app).await });

    let output = Command::new(env!("CARGO_BIN_EXE_tickr-cli"))
        .args([
            "runs",
            "list",
            "--api-url",
            &format!("http://{address}"),
            "--workflow-id",
            WORKFLOW_ID,
        ])
        .output()
        .expect("invoke tickr runs list");

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 stdout");
    assert!(stdout.contains("nightly settlement  WI-CX8BJJ"));
    assert!(stdout.contains(INSTANCE_ID));
    let query = query_rx.await.expect("runs request observed");
    assert_eq!(
        query.get("workflow_id").map(String::as_str),
        Some(WORKFLOW_ID)
    );
    assert!(!query.values().any(|value| value == "WI-CX8BJJ"));

    server.abort();
}
