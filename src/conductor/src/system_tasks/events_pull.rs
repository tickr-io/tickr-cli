//! Events pull cycle: lands tenant-visible server events in the tenant
//! events projection (the conductor-side `events` table).
//!
//! Each tick derives the next upstream keyset cursor from committed projection
//! rows, fetches one page without holding a SQL transaction or writer lock, and
//! delegates atomic idempotent insertion to the selected repository.
//!
//! Concurrent cycles may fetch the same page. Correctness comes from the
//! repository's duplicate suppression and contiguous public `seq` assignment,
//! not from serializing network work. An empty projection means "pull from the
//! beginning" — the rebuild path is the boot path, with no stored high-water.

use chrono::{DateTime, Utc};
use reqwest::StatusCode;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tickr_migrations::backend::{RepositoryError, WriterRepositoryBundle};
use tickr_migrations::event_repository::{
    EventContext, EventProjectionInput, ResolvedEventProjection, TaskInstanceEventContext,
    WorkflowInstanceEventContext,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use crate::config::ControlPlaneConfigError as EventsPullConfigError;
use crate::config::ControlPlaneHttpClient;

/// Tick interval — one leg of the Event log page's staleness budget
/// (sweep 5s + watermark 2s + pull 5s + UI poll 5s ≈ 17s worst case).
pub const PULL_INTERVAL: Duration = Duration::from_secs(5);

/// Hard client budget for the Control-plane HTTP call.
const CONTROL_PLANE_TIMEOUT: Duration = Duration::from_secs(3);

/// Batch cap requested per pull. The serve side caps at 1000; its default keeps
/// one transactionally inserted page bounded.
const PULL_BATCH_LIMIT: u32 = 500;

#[derive(Debug, thiserror::Error)]
pub enum EventsPullError {
    #[error("Control-plane rejected Events Pull authentication")]
    Unauthenticated,
    #[error("Control-plane rejected Events Pull Tenant binding")]
    Forbidden,
    #[error("Events Pull timed out")]
    Timeout,
    #[error("Control-plane Events Pull peer is unavailable")]
    Unavailable,
    #[error("Control-plane Events Pull returned HTTP status {0}")]
    UnexpectedStatus(StatusCode),
    #[error("Control-plane Events Pull response is invalid")]
    InvalidResponse,
    #[error("Tenant events projection operation failed")]
    Projection(#[source] RepositoryError),
    #[error("Event child ancestry could not be resolved consistently")]
    InvalidContext,
}

/// Stable failure classes consumed by formation readiness and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventsPullFailureClass {
    Auth,
    Archive,
    Timeout,
    Projection,
}

/// Latest observation from the Event Pull loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventsPullHealth {
    Pending,
    Healthy(PullOutcome),
    Failed(EventsPullFailureClass),
}

impl EventsPullHealth {
    pub fn is_healthy(self) -> bool {
        matches!(self, Self::Healthy(_))
    }
}

impl EventsPullError {
    fn failure_class(&self) -> EventsPullFailureClass {
        match self {
            Self::Unauthenticated | Self::Forbidden => EventsPullFailureClass::Auth,
            Self::Timeout => EventsPullFailureClass::Timeout,
            Self::Unavailable | Self::UnexpectedStatus(_) | Self::InvalidResponse => {
                EventsPullFailureClass::Archive
            }
            Self::Projection(_) | Self::InvalidContext => EventsPullFailureClass::Projection,
        }
    }
}

pub fn events_pull_health_channel() -> (
    watch::Sender<EventsPullHealth>,
    watch::Receiver<EventsPullHealth>,
) {
    watch::channel(EventsPullHealth::Pending)
}

#[derive(Clone)]
pub struct EventsPullClient {
    http: ControlPlaneHttpClient,
}

impl fmt::Debug for EventsPullClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EventsPullClient")
            .field("http", &self.http)
            .finish()
    }
}

impl EventsPullClient {
    pub fn from_env(
        control_plane_http_url: Option<String>,
    ) -> Result<Option<Self>, EventsPullConfigError> {
        ControlPlaneHttpClient::from_env(control_plane_http_url)
            .map(|client| client.map(|http| Self { http }))
    }

    pub fn new(
        control_plane_http_url: &str,
        bearer_token: &str,
        allow_insecure_loopback: bool,
    ) -> Result<Self, EventsPullConfigError> {
        ControlPlaneHttpClient::new(
            control_plane_http_url,
            bearer_token,
            allow_insecure_loopback,
        )
        .map(|http| Self { http })
    }

    #[cfg(test)]
    fn from_values(
        control_plane_http_url: Option<&str>,
        bearer_token: Option<&str>,
        allow_insecure_loopback: Option<&str>,
    ) -> Result<Option<Self>, EventsPullConfigError> {
        ControlPlaneHttpClient::from_values(
            control_plane_http_url,
            bearer_token,
            allow_insecure_loopback,
        )
        .map(|client| client.map(|http| Self { http }))
    }

    #[cfg(test)]
    pub(crate) fn with_client(
        client: reqwest::Client,
        control_plane_http_url: &str,
        bearer_token: &str,
    ) -> Result<Self, EventsPullConfigError> {
        ControlPlaneHttpClient::with_client(client, control_plane_http_url, bearer_token)
            .map(|http| Self { http })
    }
}
/// Local serde DTOs freeze the private HTTP ancestry seam without publishing a
/// new protocol dependency.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
struct EventEntityContextsRequest {
    workflow_instance_ids: Vec<Uuid>,
    task_instance_ids: Vec<Uuid>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
struct WorkflowInstanceEventContextResponse {
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
struct TaskInstanceEventContextResponse {
    task_instance_id: Uuid,
    workflow_instance_id: Uuid,
    workflow_id: Uuid,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Default, PartialEq, Eq)]
struct EventEntityContextsResponse {
    workflow_instances: Vec<WorkflowInstanceEventContextResponse>,
    task_instances: Vec<TaskInstanceEventContextResponse>,
}

/// One served event row as the Control plane's JSON encodes it. Field names
/// match the Control plane's `EventResponse` / the archive's column names.
#[derive(serde::Deserialize, Debug, Clone)]
pub struct PulledEvent {
    pub id: Uuid,
    pub ts: DateTime<Utc>,
    pub event_type: String,
    pub payload: serde_json::Value,
    pub archived_at: DateTime<Utc>,
}

/// What one tick did — surfaced for logs, health, and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PullOutcome {
    pub fetched: usize,
    pub inserted: u64,
}
/// Complete retained Event context before any row becomes publicly visible.
/// Local archive ancestry is queried in sets; one HTTP request covers every
/// remaining live child in the batch.
pub async fn resolve_event_contexts(
    repositories: &WriterRepositoryBundle,
    client: &EventsPullClient,
    tenant: Uuid,
    events: Vec<EventProjectionInput>,
) -> Result<Vec<ResolvedEventProjection>, EventsPullError> {
    let mut projections = events
        .into_iter()
        .map(|event| {
            let context = EventContext::from_event(&event);
            ResolvedEventProjection { event, context }
        })
        .collect::<Vec<_>>();
    let workflow_instance_ids = projections
        .iter()
        .filter_map(|projection| projection.context.workflow_instance_id)
        .collect::<BTreeSet<_>>();
    let task_instance_ids = projections
        .iter()
        .filter_map(|projection| projection.context.task_instance_id)
        .collect::<BTreeSet<_>>();
    let local = repositories
        .event_entity_contexts(
            &workflow_instance_ids.iter().copied().collect::<Vec<_>>(),
            &task_instance_ids.iter().copied().collect::<Vec<_>>(),
        )
        .await
        .map_err(EventsPullError::Projection)?;
    let mut workflows = local
        .workflow_instances
        .into_iter()
        .map(|row| (row.workflow_instance_id, row))
        .collect::<BTreeMap<_, _>>();
    let mut tasks = local
        .task_instances
        .into_iter()
        .map(|row| (row.task_instance_id, row))
        .collect::<BTreeMap<_, _>>();

    let unresolved_workflows = workflow_instance_ids
        .iter()
        .filter(|id| !workflows.contains_key(id))
        .copied()
        .collect::<Vec<_>>();
    let unresolved_tasks = task_instance_ids
        .iter()
        .filter(|id| !tasks.contains_key(id))
        .copied()
        .collect::<Vec<_>>();
    if !unresolved_workflows.is_empty() || !unresolved_tasks.is_empty() {
        let remote = fetch_entity_contexts(
            client,
            tenant,
            EventEntityContextsRequest {
                workflow_instance_ids: unresolved_workflows.clone(),
                task_instance_ids: unresolved_tasks.clone(),
            },
        )
        .await?;
        let requested_workflows = unresolved_workflows.into_iter().collect::<BTreeSet<_>>();
        let requested_tasks = unresolved_tasks.into_iter().collect::<BTreeSet<_>>();
        for row in remote.workflow_instances {
            if !requested_workflows.contains(&row.workflow_instance_id)
                || workflows
                    .insert(
                        row.workflow_instance_id,
                        WorkflowInstanceEventContext {
                            workflow_instance_id: row.workflow_instance_id,
                            workflow_id: row.workflow_id,
                        },
                    )
                    .is_some()
            {
                return Err(EventsPullError::InvalidContext);
            }
        }
        for row in remote.task_instances {
            if !requested_tasks.contains(&row.task_instance_id)
                || tasks
                    .insert(
                        row.task_instance_id,
                        TaskInstanceEventContext {
                            task_instance_id: row.task_instance_id,
                            workflow_instance_id: row.workflow_instance_id,
                            workflow_id: row.workflow_id,
                        },
                    )
                    .is_some()
            {
                return Err(EventsPullError::InvalidContext);
            }
        }
    }

    for projection in &mut projections {
        if let Some(task_instance_id) = projection.context.task_instance_id {
            let ancestry = tasks
                .get(&task_instance_id)
                .ok_or(EventsPullError::InvalidContext)?;
            if projection
                .context
                .workflow_instance_id
                .is_some_and(|id| id != ancestry.workflow_instance_id)
                || projection
                    .context
                    .workflow_id
                    .is_some_and(|id| id != ancestry.workflow_id)
            {
                return Err(EventsPullError::InvalidContext);
            }
            projection.context.workflow_instance_id = Some(ancestry.workflow_instance_id);
            projection.context.workflow_id = Some(ancestry.workflow_id);
        }
        if let Some(workflow_instance_id) = projection.context.workflow_instance_id {
            if projection.context.workflow_id.is_none() {
                projection.context.workflow_id = Some(
                    workflows
                        .get(&workflow_instance_id)
                        .ok_or(EventsPullError::InvalidContext)?
                        .workflow_id,
                );
            } else if let Some(ancestry) = workflows.get(&workflow_instance_id) {
                if projection.context.workflow_id != Some(ancestry.workflow_id) {
                    return Err(EventsPullError::InvalidContext);
                }
            }
        }
    }
    Ok(projections)
}

/// Resume the durable retained-history backfill to completion. The caller runs
/// this before starting Event Pull or admitting writer readiness.
pub async fn backfill_event_contexts(
    repositories: &WriterRepositoryBundle,
    client: &EventsPullClient,
    tenant: Uuid,
) -> Result<(), EventsPullError> {
    while let Some(page) = repositories
        .event_context_backfill_page()
        .await
        .map_err(EventsPullError::Projection)?
    {
        let resolved =
            resolve_event_contexts(repositories, client, tenant, page.events.clone()).await?;
        repositories
            .commit_event_context_backfill_page(&page, &resolved)
            .await
            .map_err(EventsPullError::Projection)?;
    }
    Ok(())
}

/// Run the pull cycle until shutdown. Spawned once per conductor replica;
/// replica timers are unsynchronized, which may produce a denser-than-5s
/// effective cadence across the fleet — harmless (smaller batches).
pub async fn run_events_pull(
    repositories: Arc<WriterRepositoryBundle>,
    client: EventsPullClient,
    tenant: Uuid,
    health: watch::Sender<EventsPullHealth>,
    shutdown: CancellationToken,
) {
    let mut interval = tokio::time::interval(PULL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                println!("events pull: shutdown signal received, stopping.");
                return;
            }
            _ = interval.tick() => {
                let result = pull_once(&repositories, &client, tenant).await;
                record_pull_health(&health, &result);
                match result {
                    Ok(PullOutcome { fetched, inserted }) => {
                        if fetched > 0 {
                            tracing::debug!(
                                "events pull: fetched {} row(s), {} new",
                                fetched,
                                inserted
                            );
                        }
                    }
                    // A failed fetch writes nothing; a failed insertion rolls
                    // back the complete page. The next tick re-derives its
                    // position from committed rows.
                    Err(error) => eprintln!("events pull cycle error: {error}"),
                }
            }
        }
    }
}

fn record_pull_health(
    health: &watch::Sender<EventsPullHealth>,
    result: &Result<PullOutcome, EventsPullError>,
) {
    let observation = match result {
        Ok(outcome) => EventsPullHealth::Healthy(*outcome),
        Err(error) => EventsPullHealth::Failed(error.failure_class()),
    };
    health.send_replace(observation);
}

/// One Pull cycle. Cursor derivation and the control-plane fetch happen before
/// the repository opens its insertion transaction.
pub async fn pull_once(
    repositories: &WriterRepositoryBundle,
    client: &EventsPullClient,
    tenant: Uuid,
) -> Result<PullOutcome, EventsPullError> {
    let cursor = repositories
        .event_archive_cursor()
        .await
        .map_err(EventsPullError::Projection)?
        .map(|cursor| (cursor.archived_at, cursor.id));
    let batch = fetch_batch(client, tenant, cursor).await?;
    let fetched = batch.len();
    let page = batch
        .into_iter()
        .map(|event| EventProjectionInput {
            id: event.id,
            ts: event.ts,
            event_type: event.event_type,
            payload: event.payload,
            archived_at: event.archived_at,
        })
        .collect::<Vec<_>>();
    let page = resolve_event_contexts(repositories, client, tenant, page).await?;
    let inserted = repositories
        .insert_event_page(&page)
        .await
        .map_err(EventsPullError::Projection)?;
    Ok(PullOutcome { fetched, inserted })
}

/// `GET {control_plane_http_url}/api/internal/events` with the keyset cursor (absent
/// on first pull / after a rebuild). Non-2xx is an error, never an empty
/// batch — "no new events" and "serve path down" must stay distinguishable.
async fn fetch_batch(
    client: &EventsPullClient,
    tenant: Uuid,
    cursor: Option<(DateTime<Utc>, Uuid)>,
) -> Result<Vec<PulledEvent>, EventsPullError> {
    // Scope the pull to this conductor's own tenant — the archive is a shared
    // multi-tenant table, so the projection must receive only its tenant's slice.
    let mut request = client
        .http
        .get("/api/internal/events")
        .timeout(CONTROL_PLANE_TIMEOUT)
        .query(&[
            ("tenant", tenant.to_string()),
            ("limit", PULL_BATCH_LIMIT.to_string()),
        ]);
    if let Some((archived_at, id)) = cursor {
        request = request.query(&[
            ("after_archived_at", archived_at.to_rfc3339()),
            ("after_id", id.to_string()),
        ]);
    }
    let response = request.send().await.map_err(|error| {
        if error.is_timeout() {
            EventsPullError::Timeout
        } else {
            EventsPullError::Unavailable
        }
    })?;
    match response.status() {
        StatusCode::UNAUTHORIZED => return Err(EventsPullError::Unauthenticated),
        StatusCode::FORBIDDEN => return Err(EventsPullError::Forbidden),
        status if !status.is_success() => return Err(EventsPullError::UnexpectedStatus(status)),
        _ => {}
    }
    response
        .json::<Vec<PulledEvent>>()
        .await
        .map_err(|_| EventsPullError::InvalidResponse)
}
async fn fetch_entity_contexts(
    client: &EventsPullClient,
    tenant: Uuid,
    request: EventEntityContextsRequest,
) -> Result<EventEntityContextsResponse, EventsPullError> {
    let response = client
        .http
        .post("/api/internal/event-entity-contexts")
        .timeout(CONTROL_PLANE_TIMEOUT)
        .query(&[("tenant", tenant.to_string())])
        .json(&request)
        .send()
        .await
        .map_err(|error| {
            if error.is_timeout() {
                EventsPullError::Timeout
            } else {
                EventsPullError::Unavailable
            }
        })?;
    match response.status() {
        StatusCode::UNAUTHORIZED => return Err(EventsPullError::Unauthenticated),
        StatusCode::FORBIDDEN => return Err(EventsPullError::Forbidden),
        StatusCode::GATEWAY_TIMEOUT => return Err(EventsPullError::Timeout),
        StatusCode::SERVICE_UNAVAILABLE => return Err(EventsPullError::Unavailable),
        status if !status.is_success() => return Err(EventsPullError::UnexpectedStatus(status)),
        _ => {}
    }
    response
        .json()
        .await
        .map_err(|_| EventsPullError::InvalidResponse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::{ServerConfig, ServerConnection, StreamOwned};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};

    const TEST_BEARER_TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const TEST_AUTHORIZATION: &str = "Bearer AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const TEST_CA_PEM: &str = include_str!("testdata/control-plane-test-ca.pem");
    const TEST_SERVER_CERT_PEM: &str = include_str!("testdata/control-plane-test-server.pem");
    const TEST_SERVER_KEY_PEM: &str = include_str!("testdata/control-plane-test-server-key.pem");

    #[test]
    fn pull_health_records_typed_failures_and_recovers_on_zero_row_success() {
        let (health, observation) = events_pull_health_channel();
        assert_eq!(*observation.borrow(), EventsPullHealth::Pending);

        for (error, expected) in [
            (
                EventsPullError::Unauthenticated,
                EventsPullFailureClass::Auth,
            ),
            (
                EventsPullError::Unavailable,
                EventsPullFailureClass::Archive,
            ),
            (EventsPullError::Timeout, EventsPullFailureClass::Timeout),
            (
                EventsPullError::InvalidContext,
                EventsPullFailureClass::Projection,
            ),
        ] {
            record_pull_health(&health, &Err(error));
            assert_eq!(*observation.borrow(), EventsPullHealth::Failed(expected));
        }

        let empty = PullOutcome {
            fetched: 0,
            inserted: 0,
        };
        record_pull_health(&health, &Ok(empty));
        assert_eq!(*observation.borrow(), EventsPullHealth::Healthy(empty));
    }
    #[test]
    fn event_entity_context_http_shape_is_frozen() {
        let workflow_instance_id = Uuid::from_u128(1);
        let task_instance_id = Uuid::from_u128(2);
        let workflow_id = Uuid::from_u128(3);
        assert_eq!(
            serde_json::to_value(EventEntityContextsRequest {
                workflow_instance_ids: vec![workflow_instance_id],
                task_instance_ids: vec![task_instance_id],
            })
            .unwrap(),
            serde_json::json!({
                "workflow_instance_ids": [workflow_instance_id],
                "task_instance_ids": [task_instance_id]
            })
        );
        let response: EventEntityContextsResponse = serde_json::from_value(serde_json::json!({
            "workflow_instances": [{
                "workflow_instance_id": workflow_instance_id,
                "workflow_id": workflow_id
            }],
            "task_instances": [{
                "task_instance_id": task_instance_id,
                "workflow_instance_id": workflow_instance_id,
                "workflow_id": workflow_id
            }]
        }))
        .unwrap();
        assert_eq!(response.workflow_instances[0].workflow_id, workflow_id);
        assert_eq!(
            response.task_instances[0].workflow_instance_id,
            workflow_instance_id
        );
    }

    #[test]
    fn connection_configuration_requires_a_secret_only_when_an_endpoint_exists() {
        assert!(EventsPullClient::from_values(None, None, None)
            .unwrap()
            .is_none());
        assert_eq!(
            EventsPullClient::from_values(Some("https://control-plane.example"), None, None)
                .unwrap_err(),
            EventsPullConfigError::MissingBearerToken
        );

        for malformed in [
            "",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            " AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA ",
        ] {
            assert_eq!(
                EventsPullClient::from_values(
                    Some("https://control-plane.example"),
                    Some(malformed),
                    None,
                )
                .unwrap_err(),
                EventsPullConfigError::InvalidBearerToken
            );
        }

        EventsPullClient::from_values(
            Some("https://control-plane.example"),
            Some(TEST_BEARER_TOKEN),
            None,
        )
        .unwrap();
        EventsPullClient::from_values(
            Some("http://127.0.0.1:8000"),
            Some(TEST_BEARER_TOKEN),
            Some("true"),
        )
        .unwrap();
        EventsPullClient::from_values(
            Some("http://[::1]:8000"),
            Some(TEST_BEARER_TOKEN),
            Some("true"),
        )
        .unwrap();
        assert_eq!(
            EventsPullClient::from_values(
                Some("http://127.0.0.1:8000"),
                Some(TEST_BEARER_TOKEN),
                None,
            )
            .unwrap_err(),
            EventsPullConfigError::InsecureEndpoint
        );
        assert_eq!(
            EventsPullClient::from_values(
                Some("http://control-plane.example"),
                Some(TEST_BEARER_TOKEN),
                Some("true"),
            )
            .unwrap_err(),
            EventsPullConfigError::InsecureEndpoint
        );
    }

    #[test]
    fn client_diagnostics_redact_the_bearer_token() {
        let client =
            EventsPullClient::new("http://127.0.0.1:8000", TEST_BEARER_TOKEN, true).unwrap();
        let rendered = format!("{client:?}");
        assert!(!rendered.contains(TEST_BEARER_TOKEN));
        assert!(rendered.contains("[REDACTED]"));
        assert!(client.http.authorization_is_sensitive());
    }

    #[tokio::test]
    async fn verified_tls_proxy_authenticates_and_rejects_bad_trust_or_hostname() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let tenant = Uuid::new_v4();

        let (trusted_url, saw_authorization) = spawn_tls_server();
        let trusted_http = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(TEST_CA_PEM.as_bytes()).unwrap())
            .build()
            .unwrap();
        let trusted_client = test_client(&trusted_url, trusted_http);
        assert!(fetch_batch(&trusted_client, tenant, None)
            .await
            .unwrap()
            .is_empty());
        assert!(saw_authorization.load(Ordering::SeqCst));

        let (untrusted_url, _) = spawn_tls_server();
        let untrusted_client =
            EventsPullClient::new(&untrusted_url, TEST_BEARER_TOKEN, false).unwrap();
        assert!(matches!(
            fetch_batch(&untrusted_client, tenant, None).await,
            Err(EventsPullError::Unavailable)
        ));

        let (matching_url, _) = spawn_tls_server();
        let mismatched_url = matching_url.replace("localhost", "127.0.0.1");
        let trusted_http = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(TEST_CA_PEM.as_bytes()).unwrap())
            .build()
            .unwrap();
        let mismatched_client = test_client(&mismatched_url, trusted_http);
        assert!(matches!(
            fetch_batch(&mismatched_client, tenant, None).await,
            Err(EventsPullError::Unavailable)
        ));
    }

    fn test_client(endpoint: &str, client: reqwest::Client) -> EventsPullClient {
        EventsPullClient::with_client(client, endpoint, TEST_BEARER_TOKEN).unwrap()
    }

    fn spawn_tls_server() -> (String, Arc<AtomicBool>) {
        let certificates = vec![CertificateDer::from(pem_der(TEST_SERVER_CERT_PEM))];
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pem_der(TEST_SERVER_KEY_PEM)));
        let config = Arc::new(
            ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certificates, key)
                .unwrap(),
        );
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let saw_authorization = Arc::new(AtomicBool::new(false));
        let server_observation = Arc::clone(&saw_authorization);
        std::thread::spawn(move || {
            let Ok((stream, _)) = listener.accept() else {
                return;
            };
            let Ok(connection) = ServerConnection::new(config) else {
                return;
            };
            let mut stream = StreamOwned::new(connection, stream);
            let mut request = Vec::with_capacity(2048);
            let mut buffer = [0_u8; 1024];
            loop {
                let Ok(read) = stream.read(&mut buffer) else {
                    return;
                };
                if read == 0 {
                    return;
                }
                request.extend_from_slice(&buffer[..read]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request);
            server_observation.store(
                request.lines().any(|line| {
                    line.split_once(':').is_some_and(|(name, value)| {
                        name.eq_ignore_ascii_case("authorization")
                            && value.trim() == TEST_AUTHORIZATION
                    })
                }),
                Ordering::SeqCst,
            );
            let _ = stream.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]",
            );
            let _ = stream.flush();
        });
        (format!("https://localhost:{port}"), saw_authorization)
    }

    fn pem_der(pem: &str) -> Vec<u8> {
        let mut output = Vec::new();
        let mut accumulator = 0_u32;
        let mut bits = 0_u8;
        for byte in pem
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .flat_map(str::bytes)
        {
            if byte == b'=' {
                break;
            }
            let value = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'a'..=b'z' => byte - b'a' + 26,
                b'0'..=b'9' => byte - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                _ => continue,
            };
            accumulator = (accumulator << 6) | u32::from(value);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                output.push((accumulator >> bits) as u8);
                accumulator &= (1_u32 << bits) - 1;
            }
        }
        output
    }
}
