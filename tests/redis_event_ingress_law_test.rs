#![cfg(not(madsim))]

use std::{
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

use async_trait::async_trait;
use redis::{ConnectionInfo, TlsCertificates};
use sha2::{Digest, Sha256};
use sqlx::sqlite::SqlitePoolOptions;
use tickr::{
    redis_capability_monitor::RedisRoleCapabilityFailure,
    redis_durability::RedisDurabilityGuard,
    redis_event_ingress::{
        RedisEventIngress, RedisEventIngressAcceptance, RedisEventIngressCapability,
        RedisEventIngressConfig, RedisEventIngressError, RedisEventIngressQuotaState,
    },
    redis_ingress_idempotency::{
        RedisIngressIdempotencyCapability, RedisIngressIdempotencyConfig,
        RedisIngressIdempotencyError, RedisIngressIdempotencyQuotaState,
        RedisIngressIdempotencyStore, RedisIngressReservationOutcome,
    },
    redis_scope_store::{
        RedisScopeStore, RedisScopeStoreCapability, RedisScopeStoreConfig, RedisScopeStoreError,
        RedisScopeStoreQuotaState,
    },
};
use tickr_conductor::{
    ingress_idempotency::{IngressCoordinator, IngressOperation, IngressRejectionReason},
    nats_ingress::{
        run_event_consumer, RelaySendOutcome, RelaySender, ScopeStoreIngressWorkingSet,
    },
};
use tickr_migrations::backend::{
    ReadOnlyRepositoryBundle, RepositoryFactory, WriterRepositoryBundle,
};
use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
use tickr_proto::{config::DataPlaneSql, signal as sp, workflow as wf};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const REDIS_IMAGE: &str = "redis:7.4.2";
const EVENT_PASSWORD: &str = "redis-event-ingress-secret";
const IDEMPOTENCY_PASSWORD: &str = "redis-ingress-idempotency-secret";
const ADMIN_PASSWORD: &str = "redis-ingress-admin";
static NEXT_REDIS: AtomicU64 = AtomicU64::new(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct OpenEventCapability {
    open: AtomicBool,
    failures: Mutex<Vec<RedisRoleCapabilityFailure>>,
    quotas: Mutex<Vec<RedisEventIngressQuotaState>>,
}

impl Default for OpenEventCapability {
    fn default() -> Self {
        Self {
            open: AtomicBool::new(true),
            failures: Mutex::new(Vec::new()),
            quotas: Mutex::new(Vec::new()),
        }
    }
}

impl RedisEventIngressCapability for OpenEventCapability {
    fn guard_admission(&self) -> Result<u64, RedisEventIngressError> {
        if self.open.load(Ordering::SeqCst) {
            Ok(1)
        } else {
            Err(RedisEventIngressError::Unavailable)
        }
    }
    fn guard_acknowledgement(&self, generation: u64) -> Result<(), RedisEventIngressError> {
        if self.open.load(Ordering::SeqCst) && generation == 1 {
            Ok(())
        } else {
            Err(RedisEventIngressError::Unavailable)
        }
    }

    fn report_failure(&self, failure: RedisRoleCapabilityFailure) {
        lock(&self.failures).push(failure);
    }

    fn report_quota(&self, state: RedisEventIngressQuotaState) {
        lock(&self.quotas).push(state);
    }
}

#[derive(Default)]
struct OpenIdempotencyCapability {
    failures: Mutex<Vec<RedisRoleCapabilityFailure>>,
    quotas: Mutex<Vec<RedisIngressIdempotencyQuotaState>>,
}

impl RedisIngressIdempotencyCapability for OpenIdempotencyCapability {
    fn guard_admission(&self) -> Result<u64, RedisIngressIdempotencyError> {
        Ok(1)
    }

    fn guard_acknowledgement(&self, generation: u64) -> Result<(), RedisIngressIdempotencyError> {
        if generation == 1 {
            Ok(())
        } else {
            Err(RedisIngressIdempotencyError::Unavailable)
        }
    }

    fn report_failure(&self, failure: RedisRoleCapabilityFailure) {
        lock(&self.failures).push(failure);
    }

    fn report_quota(&self, state: RedisIngressIdempotencyQuotaState) {
        lock(&self.quotas).push(state);
    }
}

#[derive(Default)]
struct OpenScopeCapability;

impl RedisScopeStoreCapability for OpenScopeCapability {
    fn guard_admission(&self) -> Result<u64, RedisScopeStoreError> {
        Ok(1)
    }

    fn guard_acknowledgement(&self, generation: u64) -> Result<(), RedisScopeStoreError> {
        if generation == 1 {
            Ok(())
        } else {
            Err(RedisScopeStoreError::Unavailable)
        }
    }

    fn report_failure(&self, _failure: RedisRoleCapabilityFailure) {}

    fn report_quota(&self, _state: RedisScopeStoreQuotaState) {}
}

struct RedisFixture {
    _directory: tempfile::TempDir,
    name: String,
    port: u16,
    trust_roots: String,
}

impl RedisFixture {
    async fn start(namespace: &str) -> Self {
        let directory = tempfile::Builder::new()
            .prefix("redis-event-ingress-")
            .tempdir_in(std::env::current_dir().expect("current directory"))
            .expect("create Redis fixture directory");
        let path = directory.path().to_path_buf();
        let trust_roots = generate_tls(&path);
        let sequence = NEXT_REDIS.fetch_add(1, Ordering::Relaxed);
        let name = format!(
            "tickr-redis-event-ingress-{}-{sequence}",
            std::process::id()
        );
        fs::write(
            path.join("redis.conf"),
            format!(
                "port 0\n\
                 tls-port 6379\n\
                 tls-cert-file /tls/server.crt\n\
                 tls-key-file /tls/server.key\n\
                 tls-ca-cert-file /tls/ca.crt\n\
                 tls-auth-clients no\n\
                 protected-mode no\n\
                 appendonly yes\n\
                 appendfsync always\n\
                 maxmemory 1000000000\n\
                 maxmemory-policy noeviction\n\
                 user default off\n\
                 user event-ingress on >{EVENT_PASSWORD} ~tickr:{{{namespace}}}:event-ingress:* -@all \
                 +eval +hdel +hget +hincrby +hmget +hset +waitaof +xack +xadd +xautoclaim \
                 +xdel +xgroup|create +xrange +xreadgroup\n\
                 user ingress-idempotency on >{IDEMPOTENCY_PASSWORD} ~tickr:{{{namespace}}}:ingress-idempotency-store:* -@all \
                 +del +eval +hget +hincrby +hmget +hset +time +waitaof\n\
                 user ingress-admin on >{ADMIN_PASSWORD} ~* &* +@all\n"
            ),
        )
        .expect("write Redis fixture configuration");
        let mount = format!("{}:/tls:ro", path.display());
        run(
            Command::new("docker").args([
                "run",
                "--detach",
                "--rm",
                "--name",
                &name,
                "--publish",
                "127.0.0.1::6379",
                "--volume",
                &mount,
                REDIS_IMAGE,
                "redis-server",
                "/tls/redis.conf",
            ]),
            "start Redis Event ingress fixture",
        );
        let output = Command::new("docker")
            .args(["port", &name, "6379/tcp"])
            .output()
            .expect("query Redis port");
        assert!(output.status.success(), "query Redis port failed");
        let port = String::from_utf8(output.stdout)
            .expect("Docker port is UTF-8")
            .trim()
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse().ok())
            .expect("Docker returned Redis port");
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return Self {
                    _directory: directory,
                    name,
                    port,
                    trust_roots,
                };
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("Redis Event ingress fixture did not become ready");
    }

    fn event_client(&self) -> redis::Client {
        tls_client(
            self.port,
            "event-ingress",
            EVENT_PASSWORD,
            &self.trust_roots,
        )
    }

    fn idempotency_client(&self) -> redis::Client {
        tls_client(
            self.port,
            "ingress-idempotency",
            IDEMPOTENCY_PASSWORD,
            &self.trust_roots,
        )
    }

    fn admin_client(&self) -> redis::Client {
        tls_client(
            self.port,
            "ingress-admin",
            ADMIN_PASSWORD,
            &self.trust_roots,
        )
    }
}

impl Drop for RedisFixture {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "--force", &self.name])
            .output();
    }
}

fn tls_client(port: u16, user: &str, password: &str, roots: &str) -> redis::Client {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let connection = format!("rediss://{user}:{password}@localhost:{port}/")
        .parse::<ConnectionInfo>()
        .expect("Redis role connection");
    redis::Client::build_with_tls(
        connection,
        TlsCertificates {
            client_tls: None,
            root_cert: Some(roots.as_bytes().to_vec()),
        },
    )
    .expect("Redis role client")
}

fn event_config(namespace: &str, consumer: &str) -> RedisEventIngressConfig {
    let mut config = RedisEventIngressConfig::new(namespace, consumer);
    config.reclaim_idle = Duration::from_millis(20);
    config.poll_interval = Duration::from_millis(5);
    config.max_payload_bytes = NonZeroUsize::new(256).unwrap();
    config.max_producer_key_bytes = NonZeroUsize::new(64).unwrap();
    config.max_deliveries = NonZeroUsize::new(8).unwrap();
    config.soft_limit_bytes = 300;
    config.hard_limit_bytes = 1000;
    config
}

fn idempotency_config(namespace: &str) -> RedisIngressIdempotencyConfig {
    let mut config = RedisIngressIdempotencyConfig::new(namespace);
    config.claim_lease = Duration::from_millis(20);
    config.terminal_retention = Duration::from_millis(20);
    config.max_producer_records = NonZeroUsize::new(8).unwrap();
    config.max_effect_bytes = NonZeroUsize::new(256).unwrap();
    config.max_result_bytes = NonZeroUsize::new(256).unwrap();
    config.max_intent_bytes = NonZeroUsize::new(1024).unwrap();
    config.soft_limit_bytes = 700;
    config.hard_limit_bytes = 4096;
    config
}

async fn event_adapter(
    fixture: &RedisFixture,
    namespace: &str,
    consumer: &str,
    capability: Arc<OpenEventCapability>,
) -> RedisEventIngress {
    RedisEventIngress::connect(
        fixture.event_client(),
        event_config(namespace, consumer),
        RedisDurabilityGuard::default(),
        capability,
    )
    .await
    .unwrap()
}

async fn idempotency_adapter(
    fixture: &RedisFixture,
    namespace: &str,
    capability: Arc<OpenIdempotencyCapability>,
) -> RedisIngressIdempotencyStore {
    RedisIngressIdempotencyStore::connect(
        fixture.idempotency_client(),
        idempotency_config(namespace),
        RedisDurabilityGuard::default(),
        capability,
    )
    .await
    .unwrap()
}

fn payload_hash(payload: &[u8]) -> [u8; 32] {
    Sha256::digest(payload).into()
}

#[derive(Default)]
struct RecordingIngressRelay {
    sent: AtomicU64,
    wakeup_signals: AtomicU64,
    gate_outcomes: AtomicU64,
    signal_ids: Mutex<Vec<Uuid>>,
    signals: Mutex<Vec<sp::Signal>>,
    wakeup_signal_ids: Mutex<Vec<Uuid>>,
}

#[async_trait]
impl RelaySender for RecordingIngressRelay {
    async fn try_send(&self, signal: &sp::Signal) -> RelaySendOutcome {
        self.sent.fetch_add(1, Ordering::SeqCst);
        lock(&self.signals).push(signal.clone());
        lock(&self.signal_ids).push(Uuid::parse_str(&signal.signal_id).unwrap());
        RelaySendOutcome::Sent
    }

    async fn try_send_wakeup_signal(&self, signal: &sp::Signal) -> RelaySendOutcome {
        self.wakeup_signals.fetch_add(1, Ordering::SeqCst);
        lock(&self.wakeup_signal_ids).push(Uuid::parse_str(&signal.signal_id).unwrap());
        RelaySendOutcome::Sent
    }

    async fn try_send_gate_outcome(&self, _outcome: &sp::GateOutcome) -> RelaySendOutcome {
        self.gate_outcomes.fetch_add(1, Ordering::SeqCst);
        RelaySendOutcome::Sent
    }
}

async fn open_test_repositories(
    workflows: &[wf::WorkflowDefinition],
) -> (
    tempfile::TempDir,
    Arc<WriterRepositoryBundle>,
    ReadOnlyRepositoryBundle,
) {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}",
        directory.path().join("event-ingress.db").display()
    );
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(sqlite_writer_options(&url, true).unwrap())
        .await
        .unwrap();
    apply_sqlite(MigrationTarget::Conductor, &pool)
        .await
        .unwrap();
    for workflow in workflows {
        let definition =
            tickr_proto::codec::definition::definition_proto_to_json(workflow).unwrap();
        sqlx::query(
            "INSERT INTO workflows \
             (id, version, namespace, slug, name, status, content_hash, cosmetic_hash, definition, nickel_source) \
             VALUES (?1, ?2, 'default', ?3, ?4, 'Ready', 'handler-law', 'handler-law', ?5, '')",
        )
        .bind(&workflow.id)
        .bind(workflow.version)
        .bind(&workflow.slug)
        .bind(&workflow.name)
        .bind(tickr_migrations::encoding::encode_json(&definition))
        .execute(&pool)
        .await
        .unwrap();
    }
    pool.close().await;
    let selection = DataPlaneSql::Sqlite { url };
    let writer = RepositoryFactory::new(selection.clone())
        .open_writer()
        .await
        .unwrap();
    let reader = RepositoryFactory::new(selection)
        .open_read_only()
        .await
        .unwrap();
    (directory, Arc::new(writer), reader)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and OpenSSL"]
async fn real_redis_delivery_crosses_the_production_consumer_once() {
    let namespace = format!(
        "event-ingress-production-{}",
        NEXT_REDIS.load(Ordering::Relaxed)
    );
    let fixture = RedisFixture::start(&namespace).await;
    let event_ingress = Arc::new(
        event_adapter(
            &fixture,
            &namespace,
            "production-consumer",
            Arc::new(OpenEventCapability::default()),
        )
        .await,
    );
    let mut producer_config = idempotency_config(&namespace);
    producer_config.max_effect_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    producer_config.max_result_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    producer_config.max_intent_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    producer_config.hard_limit_bytes = 512 * 1024;
    let producer_store = Arc::new(
        RedisIngressIdempotencyStore::connect(
            fixture.idempotency_client(),
            producer_config,
            RedisDurabilityGuard::default(),
            Arc::new(OpenIdempotencyCapability::default()),
        )
        .await
        .unwrap(),
    );
    let ingress_coordinator = IngressCoordinator::new(producer_store.clone());
    let producer_key = "producer:production";
    let workflow_id = Uuid::new_v4();
    let workflow = wf::WorkflowDefinition {
        id: workflow_id.to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("redis-handler-law").to_string(),
        namespace: "default".to_owned(),
        slug: "redis-handler-law".to_owned(),
        name: "redis-handler-law".to_owned(),
        version: 1,
        ..Default::default()
    };
    let payload = serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": producer_key,
        "workflow_id": workflow_id,
    }))
    .unwrap();
    event_ingress
        .append("transport:production", producer_key, payload.clone())
        .await
        .unwrap();

    let (_directory, repositories, reader) = open_test_repositories(&[workflow]).await;
    let scope_store = RedisScopeStore::connect(
        fixture.admin_client(),
        RedisScopeStoreConfig::new(namespace.clone()),
        RedisDurabilityGuard::default(),
        Arc::new(OpenScopeCapability),
    )
    .await
    .unwrap();
    let working_set = Arc::new(ScopeStoreIngressWorkingSet::new(Arc::new(scope_store)));
    let relay = Arc::new(RecordingIngressRelay::default());
    let shutdown = CancellationToken::new();
    let consumer = tokio::spawn(run_event_consumer(
        event_ingress.clone(),
        ingress_coordinator,
        repositories,
        working_set,
        relay.clone(),
        shutdown.clone(),
    ));

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if event_ingress
                .quota_state()
                .await
                .is_ok_and(|quota| quota.pending_deliveries == 0 && quota.accepted_deliveries == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("production consumer did not complete the Redis delivery");
    shutdown.cancel();
    consumer.await.unwrap().unwrap();

    assert_eq!(relay.sent.load(Ordering::SeqCst), 1);
    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 1);
    assert_eq!(events.items[0].transport, "Redis");
    assert_eq!(events.items[0].state, "Settled");
    assert_eq!(events.items[0].result.as_deref(), Some("Translated"));
    let signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(signals.matching_count, 1);
    assert_eq!(signals.items[0].event_id, Some(events.items[0].event_id));
    assert_eq!(signals.items[0].variant, "Trigger");
    assert_eq!(signals.items[0].source_kind, "ExternalEvent");
    assert_eq!(signals.items[0].state, "Dispatching");
    assert_eq!(signals.items[0].result, None);
    assert_eq!(signals.items[0].expected_effect_count, Some(1));
    assert_eq!(
        reader
            .activity_effects(signals.items[0].signal_id)
            .await
            .unwrap()
            .len(),
        1
    );
    let canonical_payload: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    let hash = tickr_conductor::canonical_json::hash(Some(&canonical_payload));
    assert!(matches!(
        producer_store.reserve(producer_key, &hash).await.unwrap(),
        RedisIngressReservationOutcome::Complete(proof)
            if proof.outcome() == tickr::redis_ingress_idempotency::RedisIngressTerminalOutcome::Accepted
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and OpenSSL"]
async fn real_redis_noncanonical_json_delivery_acks_without_reminting_activity() {
    let namespace = format!(
        "event-ingress-noncanonical-{}",
        NEXT_REDIS.load(Ordering::Relaxed)
    );
    let fixture = RedisFixture::start(&namespace).await;
    let event_ingress = Arc::new(
        event_adapter(
            &fixture,
            &namespace,
            "noncanonical-consumer",
            Arc::new(OpenEventCapability::default()),
        )
        .await,
    );
    let mut producer_config = idempotency_config(&namespace);
    producer_config.max_effect_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    producer_config.max_result_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    producer_config.max_intent_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    producer_config.hard_limit_bytes = 512 * 1024;
    let producer_store = Arc::new(
        RedisIngressIdempotencyStore::connect(
            fixture.idempotency_client(),
            producer_config,
            RedisDurabilityGuard::default(),
            Arc::new(OpenIdempotencyCapability::default()),
        )
        .await
        .unwrap(),
    );
    let ingress_coordinator = IngressCoordinator::new(producer_store.clone());
    let producer_key = "producer:noncanonical";
    let workflow_id = Uuid::new_v4();
    let workflow = wf::WorkflowDefinition {
        id: workflow_id.to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("redis-noncanonical-law").to_string(),
        namespace: "default".to_owned(),
        slug: "redis-noncanonical-law".to_owned(),
        name: "redis-noncanonical-law".to_owned(),
        version: 1,
        ..Default::default()
    };
    let payload = format!(
        r#"{{
  "workflow_id" : "{workflow_id}",
  "idempotency_key" : "{producer_key}",
  "variant" : "Trigger",
  "version" : 1
}}
"#
    )
    .into_bytes();
    let canonical_payload: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    let canonical_hash = tickr_conductor::canonical_json::hash(Some(&canonical_payload));
    assert_ne!(
        payload_hash(&payload),
        canonical_hash,
        "fixture must exercise distinct raw-byte and canonical JSON digests"
    );
    event_ingress
        .append("transport:noncanonical", producer_key, payload.clone())
        .await
        .unwrap();

    let (_directory, repositories, reader) = open_test_repositories(&[workflow]).await;
    let scope_store = RedisScopeStore::connect(
        fixture.admin_client(),
        RedisScopeStoreConfig::new(namespace.clone()),
        RedisDurabilityGuard::default(),
        Arc::new(OpenScopeCapability),
    )
    .await
    .unwrap();
    let working_set = Arc::new(ScopeStoreIngressWorkingSet::new(Arc::new(scope_store)));
    let relay = Arc::new(RecordingIngressRelay::default());
    let shutdown = CancellationToken::new();
    let consumer = tokio::spawn(run_event_consumer(
        event_ingress.clone(),
        ingress_coordinator,
        repositories,
        working_set,
        relay.clone(),
        shutdown.clone(),
    ));

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if event_ingress
                .quota_state()
                .await
                .is_ok_and(|quota| quota.pending_deliveries == 0 && quota.accepted_deliveries == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("production consumer did not acknowledge the noncanonical Redis delivery");
    shutdown.cancel();
    consumer.await.unwrap().unwrap();

    let quota = event_ingress.quota_state().await.unwrap();
    assert_eq!(quota.pending_deliveries, 0);
    assert_eq!(quota.accepted_deliveries, 1);

    assert_eq!(relay.sent.load(Ordering::SeqCst), 1);
    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    let signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 1);
    assert_eq!(signals.matching_count, 1);
    assert_eq!(signals.items[0].event_id, Some(events.items[0].event_id));
    match producer_store
        .reserve(producer_key, &canonical_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Complete(proof) => {
            assert_eq!(
                proof.outcome(),
                tickr::redis_ingress_idempotency::RedisIngressTerminalOutcome::Accepted
            );
            assert_eq!(proof.event_id(), Some(events.items[0].event_id));
            assert_eq!(proof.signal_id(), signals.items[0].signal_id);
        }
        _ => panic!("noncanonical delivery did not retain its terminal Activity identity"),
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and OpenSSL"]
async fn real_redis_trigger_permanent_rejection_settles_once_without_signal_remint() {
    let namespace = format!(
        "event-ingress-rejected-trigger-{}",
        NEXT_REDIS.load(Ordering::Relaxed)
    );
    let fixture = RedisFixture::start(&namespace).await;
    let event_ingress = Arc::new(
        event_adapter(
            &fixture,
            &namespace,
            "rejected-trigger-consumer",
            Arc::new(OpenEventCapability::default()),
        )
        .await,
    );
    let mut producer_config = idempotency_config(&namespace);
    producer_config.terminal_retention = Duration::from_secs(60);
    producer_config.max_effect_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    producer_config.max_result_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    producer_config.max_intent_bytes = NonZeroUsize::new(32 * 1024).unwrap();
    producer_config.soft_limit_bytes = 32 * 1024;
    producer_config.hard_limit_bytes = 64 * 1024;
    let producer_store = Arc::new(
        RedisIngressIdempotencyStore::connect(
            fixture.idempotency_client(),
            producer_config,
            RedisDurabilityGuard::default(),
            Arc::new(OpenIdempotencyCapability::default()),
        )
        .await
        .unwrap(),
    );
    let producer_key = "producer:rejected-trigger";
    let missing_workflow_id = Uuid::new_v4();
    let envelope = serde_json::json!({
        "version": 1,
        "variant": "Trigger",
        "idempotency_key": producer_key,
        "workflow_id": missing_workflow_id,
    });
    let payload = serde_json::to_vec(&envelope).unwrap();
    let hash = tickr_conductor::canonical_json::hash(Some(&envelope));
    let (acceptance, first_stream_id) = event_ingress
        .append(
            "transport:rejected-trigger:first",
            producer_key,
            payload.clone(),
        )
        .await
        .unwrap();
    assert_eq!(acceptance, RedisEventIngressAcceptance::Appended);

    let (_directory, repositories, reader) = open_test_repositories(&[]).await;
    let scope_store = RedisScopeStore::connect(
        fixture.admin_client(),
        RedisScopeStoreConfig::new(namespace.clone()),
        RedisDurabilityGuard::default(),
        Arc::new(OpenScopeCapability),
    )
    .await
    .unwrap();
    let working_set = Arc::new(ScopeStoreIngressWorkingSet::new(Arc::new(scope_store)));
    let relay = Arc::new(RecordingIngressRelay::default());
    let shutdown = CancellationToken::new();
    let consumer = tokio::spawn(run_event_consumer(
        event_ingress.clone(),
        IngressCoordinator::new(producer_store.clone()),
        repositories.clone(),
        working_set.clone(),
        relay.clone(),
        shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if event_ingress
                .quota_state()
                .await
                .is_ok_and(|quota| quota.pending_deliveries == 0 && quota.rejected_deliveries == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("production consumer did not complete the rejected Trigger delivery");
    shutdown.cancel();
    consumer.await.unwrap().unwrap();

    assert_eq!(relay.sent.load(Ordering::SeqCst), 0);
    assert!(lock(&relay.signals).is_empty());
    let first_events = reader.activity_events_page(None, None, 10).await.unwrap();
    assert_eq!(first_events.matching_count, 1);
    let rejected_event = &first_events.items[0];
    assert_eq!(rejected_event.transport, "Redis");
    assert_eq!(rejected_event.workflow_id, Some(missing_workflow_id));
    assert_eq!(
        rejected_event.idempotency_key.as_deref(),
        Some(producer_key)
    );
    assert_eq!(rejected_event.state, "Settled");
    assert_eq!(rejected_event.result.as_deref(), Some("Rejected"));
    assert_eq!(
        rejected_event.rejection_reason.as_deref(),
        Some(IngressRejectionReason::WorkflowNotFound.as_str())
    );
    let rejected_event_id = rejected_event.event_id;
    let rejected_proof = match producer_store.reserve(producer_key, &hash).await.unwrap() {
        RedisIngressReservationOutcome::Rejected(proof) => proof,
        _ => panic!("post-acquisition Trigger rejection did not retain terminal proof"),
    };
    assert_eq!(rejected_proof.event_id(), Some(rejected_event_id));
    assert_eq!(
        rejected_proof.rejection_reason(),
        Some(IngressRejectionReason::WorkflowNotFound)
    );
    let rejected_signal_id = rejected_proof.signal_id();
    assert_eq!(
        reader
            .activity_signals_for_event(rejected_event_id)
            .await
            .unwrap(),
        Vec::new()
    );
    assert!(reader
        .activity_effects(rejected_signal_id)
        .await
        .unwrap()
        .is_empty());
    let idempotency_quota = producer_store.quota_state().await.unwrap();
    assert_eq!(idempotency_quota.rejection_records, 1);
    assert_eq!(idempotency_quota.effect_records, 0);

    let (redelivery_acceptance, redelivery_stream_id) = event_ingress
        .append(
            "transport:rejected-trigger:redelivery",
            producer_key,
            payload,
        )
        .await
        .unwrap();
    assert_eq!(redelivery_acceptance, RedisEventIngressAcceptance::Appended);
    assert_ne!(redelivery_stream_id, first_stream_id);
    let redelivery_shutdown = CancellationToken::new();
    let redelivery_consumer = tokio::spawn(run_event_consumer(
        event_ingress.clone(),
        IngressCoordinator::new(producer_store.clone()),
        repositories,
        working_set,
        relay.clone(),
        redelivery_shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if event_ingress
                .quota_state()
                .await
                .is_ok_and(|quota| quota.pending_deliveries == 0 && quota.rejected_deliveries == 2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("production consumer did not acknowledge terminal Trigger redelivery");
    redelivery_shutdown.cancel();
    redelivery_consumer.await.unwrap().unwrap();

    let quota = event_ingress.quota_state().await.unwrap();
    assert_eq!(quota.pending_deliveries, 0);
    assert_eq!(quota.rejected_deliveries, 2);
    assert_eq!(relay.sent.load(Ordering::SeqCst), 0);
    assert!(lock(&relay.signals).is_empty());
    let redelivered_events = reader.activity_events_page(None, None, 10).await.unwrap();
    assert_eq!(redelivered_events.matching_count, 1);
    assert_eq!(redelivered_events.items[0].event_id, rejected_event_id);
    assert_eq!(redelivered_events.items[0].transport, "Redis");
    assert_eq!(redelivered_events.items[0].state, "Settled");
    assert_eq!(
        redelivered_events.items[0].result.as_deref(),
        Some("Rejected")
    );
    assert_eq!(
        redelivered_events.items[0].rejection_reason.as_deref(),
        Some(IngressRejectionReason::WorkflowNotFound.as_str())
    );
    assert_eq!(
        reader
            .activity_signals_page(None, None, 10)
            .await
            .unwrap()
            .matching_count,
        0
    );
    assert!(reader
        .activity_effects(rejected_signal_id)
        .await
        .unwrap()
        .is_empty());
    let redelivered_idempotency_quota = producer_store.quota_state().await.unwrap();
    assert_eq!(redelivered_idempotency_quota.rejection_records, 1);
    assert_eq!(redelivered_idempotency_quota.effect_records, 0);
    match producer_store.reserve(producer_key, &hash).await.unwrap() {
        RedisIngressReservationOutcome::Rejected(proof) => {
            assert_eq!(proof.event_id(), Some(rejected_event_id));
            assert_eq!(proof.signal_id(), rejected_signal_id);
            assert_eq!(
                proof.rejection_reason(),
                Some(IngressRejectionReason::WorkflowNotFound)
            );
        }
        _ => panic!("terminal Trigger redelivery reminted its rejection proof"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and OpenSSL"]
async fn real_redis_handler_records_wakeup_zero_one_many_edge_and_cancel_effects() {
    use std::collections::{HashMap, HashSet};
    use tickr_conductor::gate_index_lifecycle::gate_index;
    use tickr_conductor::waits_on_signal_lifecycle::{
        apply_workflow_state, signal_subscription_index,
    };

    let namespace = format!(
        "event-ingress-matrix-{}",
        NEXT_REDIS.load(Ordering::Relaxed)
    );
    let fixture = RedisFixture::start(&namespace).await;
    let mut matrix_event_config = event_config(&namespace, "matrix-consumer");
    matrix_event_config.soft_limit_bytes = 8 * 1024;
    matrix_event_config.hard_limit_bytes = 16 * 1024;
    let event_ingress = Arc::new(
        RedisEventIngress::connect(
            fixture.event_client(),
            matrix_event_config,
            RedisDurabilityGuard::default(),
            Arc::new(OpenEventCapability::default()),
        )
        .await
        .unwrap(),
    );
    let mut matrix_idempotency_config = idempotency_config(&namespace);
    matrix_idempotency_config.terminal_retention = Duration::from_secs(60);
    matrix_idempotency_config.max_effect_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    matrix_idempotency_config.max_result_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    matrix_idempotency_config.max_intent_bytes = NonZeroUsize::new(32 * 1024).unwrap();
    matrix_idempotency_config.soft_limit_bytes = 32 * 1024;
    matrix_idempotency_config.hard_limit_bytes = 64 * 1024;
    let producer_store = Arc::new(
        RedisIngressIdempotencyStore::connect(
            fixture.idempotency_client(),
            matrix_idempotency_config,
            RedisDurabilityGuard::default(),
            Arc::new(OpenIdempotencyCapability::default()),
        )
        .await
        .unwrap(),
    );
    let one_name = format!("redis-one-{}", Uuid::new_v4());
    let many_name = format!("redis-many-{}", Uuid::new_v4());
    let subscriber = |slug: &str, signal_name: &str| wf::WorkflowDefinition {
        id: Uuid::new_v4().to_string(),
        tenant_id: tickr_proto::TenantId::from_slug("redis-handler-law").to_string(),
        namespace: "default".to_owned(),
        slug: slug.to_owned(),
        name: slug.to_owned(),
        version: 1,
        trigger: Some(wf::Trigger {
            kind: Some(wf::trigger::Kind::WaitsOnSignal(wf::WaitsOnSignalConfig {
                signal_name: signal_name.to_owned(),
                predicate: None,
                captures: Vec::new(),
            })),
        }),
        ..Default::default()
    };
    let one = subscriber("redis-one", &one_name);
    let many_first = subscriber("redis-many-first", &many_name);
    let many_second = subscriber("redis-many-second", &many_name);
    for workflow in [&one, &many_first, &many_second] {
        apply_workflow_state(workflow).unwrap();
    }
    let workflow_ids =
        [&one, &many_first, &many_second].map(|workflow| Uuid::parse_str(&workflow.id).unwrap());
    let gate_workflow_instance_id = Uuid::new_v4();
    let gate_edge_id = Uuid::new_v4();
    gate_index()
        .register(
            gate_workflow_instance_id,
            gate_edge_id,
            &many_name,
            None,
            Vec::new(),
        )
        .unwrap();

    let (_directory, repositories, reader) =
        open_test_repositories(&[one, many_first, many_second]).await;
    let scope_store = RedisScopeStore::connect(
        fixture.admin_client(),
        RedisScopeStoreConfig::new(namespace.clone()),
        RedisDurabilityGuard::default(),
        Arc::new(OpenScopeCapability),
    )
    .await
    .unwrap();
    let working_set = Arc::new(ScopeStoreIngressWorkingSet::new(Arc::new(scope_store)));
    let relay = Arc::new(RecordingIngressRelay::default());

    let zero_name = format!("redis-zero-{}", Uuid::new_v4());
    let cancel_target_id = Uuid::new_v4();
    let envelopes = [
        (
            "producer:wakeup-zero",
            serde_json::json!({
                "version": 1,
                "variant": "Wakeup",
                "idempotency_key": "producer:wakeup-zero",
                "name": zero_name,
                "target": null,
                "payload": {},
            }),
        ),
        (
            "producer:wakeup-one",
            serde_json::json!({
                "version": 1,
                "variant": "Wakeup",
                "idempotency_key": "producer:wakeup-one",
                "name": one_name,
                "target": null,
                "payload": {},
            }),
        ),
        (
            "producer:wakeup-many",
            serde_json::json!({
                "version": 1,
                "variant": "Wakeup",
                "idempotency_key": "producer:wakeup-many",
                "name": many_name,
                "target": null,
                "payload": {},
            }),
        ),
        (
            "producer:cancel",
            serde_json::json!({
                "version": 1,
                "variant": "Cancel",
                "idempotency_key": "producer:cancel",
                "target": {
                    "Instance": {
                        "workflow_instance_id": cancel_target_id,
                        "node_id": null,
                    }
                },
                "reason": { "UserRequested": { "actor": "matrix" } },
                "note": "matrix cancel",
            }),
        ),
        (
            "producer:cancel-by-tag-zero",
            serde_json::json!({
                "version": 1,
                "variant": "Cancel",
                "idempotency_key": "producer:cancel-by-tag-zero",
                "target": {
                    "ByTag": {
                        "filter": {
                            "environment": "staging",
                            "region": "us-east",
                        }
                    }
                },
                "reason": { "External": { "source": "matrix" } },
                "note": "matrix zero-match ByTag cancel",
            }),
        ),
        (
            "producer:cancel-by-tag-positive",
            serde_json::json!({
                "version": 1,
                "variant": "Cancel",
                "idempotency_key": "producer:cancel-by-tag-positive",
                "target": {
                    "ByTag": {
                        "filter": {
                            "environment": "production",
                            "region": "eu-west",
                        }
                    }
                },
                "reason": { "External": { "source": "matrix" } },
                "note": "matrix positive-match ByTag cancel",
            }),
        ),
    ];
    let mut hashes = HashMap::new();
    for (index, (producer_key, envelope)) in envelopes.iter().enumerate() {
        let payload = serde_json::to_vec(envelope).unwrap();
        hashes.insert(
            *producer_key,
            tickr_conductor::canonical_json::hash(Some(envelope)),
        );
        event_ingress
            .append(&format!("matrix:{index}"), producer_key, payload)
            .await
            .unwrap();
    }

    let shutdown = CancellationToken::new();
    let consumer = tokio::spawn(run_event_consumer(
        event_ingress.clone(),
        IngressCoordinator::new(producer_store.clone()),
        repositories.clone(),
        working_set.clone(),
        relay.clone(),
        shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if event_ingress
                .quota_state()
                .await
                .is_ok_and(|quota| quota.pending_deliveries == 0 && quota.accepted_deliveries == 6)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("real Redis matrix did not settle");
    shutdown.cancel();
    consumer.await.unwrap().unwrap();

    assert_eq!(relay.sent.load(Ordering::SeqCst), 3);
    assert_eq!(relay.wakeup_signals.load(Ordering::SeqCst), 3);
    assert_eq!(relay.gate_outcomes.load(Ordering::SeqCst), 1);
    let events = reader.activity_events_page(None, None, 10).await.unwrap();
    let signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(events.matching_count, 6);
    assert_eq!(signals.matching_count, 6);
    assert!(events.items.iter().all(|event| {
        event.transport == "Redis"
            && event.state == "Settled"
            && event.result.as_deref() == Some("Translated")
    }));

    let mut expected_counts = HashMap::new();
    expected_counts.insert("producer:wakeup-zero", ("Wakeup", 0));
    expected_counts.insert("producer:wakeup-one", ("Wakeup", 1));
    expected_counts.insert("producer:wakeup-many", ("Wakeup", 3));
    expected_counts.insert("producer:cancel", ("Cancel", 1));
    expected_counts.insert("producer:cancel-by-tag-zero", ("Cancel", 1));
    expected_counts.insert("producer:cancel-by-tag-positive", ("Cancel", 1));
    let mut root_signal_ids = HashMap::new();
    for event in &events.items {
        let producer_key = event.idempotency_key.as_deref().unwrap();
        let children = reader
            .activity_signals_for_event(event.event_id)
            .await
            .unwrap();
        assert_eq!(children.len(), 1);
        let (variant, expected_count) = expected_counts[producer_key];
        root_signal_ids.insert(producer_key, children[0].signal_id);
        assert_eq!(children[0].variant, variant);
        assert_eq!(children[0].source_kind, "ExternalEvent");
        assert_eq!(children[0].expected_effect_count, Some(expected_count));
        if expected_count == 0 {
            assert_eq!(children[0].state, "Settled");
            assert_eq!(children[0].result.as_deref(), Some("NoEffect"));
        } else {
            assert_eq!(children[0].state, "Dispatching");
            assert_eq!(children[0].result, None);
        }
        match producer_store
            .reserve(producer_key, &hashes[producer_key])
            .await
            .unwrap()
        {
            RedisIngressReservationOutcome::Complete(proof) => {
                assert_eq!(proof.event_id(), Some(event.event_id));
                assert_eq!(proof.signal_id(), children[0].signal_id);
            }
            _ => panic!("terminal Redis reservation was not stable"),
        }
    }
    let cancel_signal_ids = lock(&relay.signal_ids).clone();
    assert_eq!(
        cancel_signal_ids,
        vec![
            root_signal_ids["producer:cancel"],
            root_signal_ids["producer:cancel-by-tag-zero"],
            root_signal_ids["producer:cancel-by-tag-positive"],
        ],
        "each Cancel delivery must relay exactly its persisted root Activity Signal UUID"
    );
    let wakeup_signal_ids = lock(&relay.wakeup_signal_ids).clone();
    for (producer_key, expected) in [
        ("producer:wakeup-zero", 0),
        ("producer:wakeup-one", 1),
        ("producer:wakeup-many", 2),
    ] {
        assert_eq!(
            wakeup_signal_ids
                .iter()
                .filter(|signal_id| **signal_id == root_signal_ids[producer_key])
                .count(),
            expected,
            "{producer_key} synthesized the wrong number of stable-identity Trigger Signals"
        );
    }

    let many_event = events
        .items
        .iter()
        .find(|event| event.idempotency_key.as_deref() == Some("producer:wakeup-many"))
        .unwrap();
    let many_signal = reader
        .activity_signals_for_event(many_event.event_id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let many_effects = reader
        .activity_effects(many_signal.signal_id)
        .await
        .unwrap();
    assert_eq!(many_effects.len(), 3);
    assert_eq!(
        many_effects
            .iter()
            .filter(|effect| effect.kind == "Trigger")
            .filter_map(|effect| effect.workflow_id)
            .collect::<HashSet<_>>(),
        HashSet::from([workflow_ids[1], workflow_ids[2]])
    );
    let edge_effect = many_effects
        .iter()
        .find(|effect| effect.kind == "GateOutcome")
        .unwrap();
    assert_eq!(edge_effect.target_kind.as_deref(), Some("Edge"));
    assert_eq!(
        edge_effect.workflow_instance_id,
        Some(gate_workflow_instance_id)
    );
    assert_eq!(edge_effect.edge_id, Some(gate_edge_id));
    let by_tag_cases = [
        (
            "producer:cancel-by-tag-zero",
            4,
            0_u32,
            HashMap::from([
                ("environment".to_owned(), "staging".to_owned()),
                ("region".to_owned(), "us-east".to_owned()),
            ]),
        ),
        (
            "producer:cancel-by-tag-positive",
            5,
            7_u32,
            HashMap::from([
                ("environment".to_owned(), "production".to_owned()),
                ("region".to_owned(), "eu-west".to_owned()),
            ]),
        ),
    ];
    let mut by_tag_event_ids = HashMap::new();
    let mut initial_by_tag_effects = HashMap::new();
    for (producer_key, _, _, expected_filter) in &by_tag_cases {
        let by_tag_event = events
            .items
            .iter()
            .find(|event| event.idempotency_key.as_deref() == Some(*producer_key))
            .unwrap();
        let by_tag_event_id = by_tag_event.event_id;
        let by_tag_signal_id = root_signal_ids[*producer_key];
        by_tag_event_ids.insert(*producer_key, by_tag_event_id);
        let by_tag_children = reader
            .activity_signals_for_event(by_tag_event_id)
            .await
            .unwrap();
        assert_eq!(by_tag_children.len(), 1);
        assert_eq!(by_tag_children[0].signal_id, by_tag_signal_id);
        assert_eq!(by_tag_children[0].variant, "Cancel");
        assert_eq!(by_tag_children[0].source_kind, "ExternalEvent");
        assert_eq!(by_tag_children[0].state, "Dispatching");
        assert_eq!(by_tag_children[0].result, None);
        assert_eq!(by_tag_children[0].expected_effect_count, Some(1));
        assert_eq!(by_tag_children[0].applied_effect_count, 0);
        let effects = reader.activity_effects(by_tag_signal_id).await.unwrap();
        assert_eq!(effects.len(), 1);
        let effect = &effects[0];
        assert_eq!(effect.signal_id, by_tag_signal_id);
        assert_eq!(effect.kind, "Cancel");
        assert_eq!(effect.target_kind.as_deref(), Some("ByTag"));
        assert_eq!(effect.target_id, None);
        assert_eq!(effect.workflow_instance_id, None);
        assert_eq!(effect.workflow_id, None);
        assert_eq!(effect.edge_id, None);
        assert_eq!(effect.server_event_id, None);
        assert_eq!(effect.server_event_occurred_at, None);
        assert_eq!(effect.authoritative_evidence_count, None);
        initial_by_tag_effects.insert(*producer_key, effects);

        let relayed_by_tag_signal = lock(&relay.signals)
            .iter()
            .find(|signal| signal.signal_id == by_tag_signal_id.to_string())
            .cloned()
            .expect("ByTag root Signal was not relayed");
        assert_eq!(
            relayed_by_tag_signal.idempotency_key.as_deref(),
            Some(*producer_key)
        );
        let by_tag_filter = match relayed_by_tag_signal.variant {
            Some(sp::signal::Variant::Cancel(cancel)) => {
                match cancel.target.and_then(|target| target.addressing) {
                    Some(sp::target::Addressing::ByTag(by_tag)) => by_tag.filter,
                    _ => panic!("ByTag Cancel relay lost its closed target"),
                }
            }
            _ => panic!("ByTag Cancel relay reminted a non-Cancel Signal"),
        };
        assert_eq!(&by_tag_filter, expected_filter);
    }

    let relay_cardinality = relay.sent.load(Ordering::SeqCst);
    let signal_cardinality = signals.matching_count;
    let mut effect_cardinality = 0;
    for signal in &signals.items {
        effect_cardinality += reader
            .activity_effects(signal.signal_id)
            .await
            .unwrap()
            .len();
    }
    assert_eq!(effect_cardinality, 7);

    let mut settled_by_tag_signals = HashMap::new();
    let mut settled_by_tag_effects = HashMap::new();
    for (producer_key, _, matched_count, _) in &by_tag_cases {
        let signal_id = root_signal_ids[*producer_key];
        let applied = sp::SignalApplied {
            signal_id: signal_id.to_string(),
            matched_count: *matched_count,
            workflow_instance_id: None,
            instance_admission_rejection: None,
        };
        for _ in 0..2 {
            assert_eq!(
                tickr_conductor::relay::persist_signal_applied_evidence(
                    repositories.as_ref(),
                    &applied,
                )
                .await
                .unwrap(),
                signal_id
            );
        }

        let settled_signal = reader.activity_signal(signal_id).await.unwrap().unwrap();
        assert_eq!(settled_signal.signal_id, signal_id);
        assert_eq!(
            settled_signal.event_id,
            Some(by_tag_event_ids[*producer_key])
        );
        assert_eq!(settled_signal.state, "Settled");
        assert_eq!(
            settled_signal.result.as_deref(),
            Some(if *matched_count == 0 {
                "NoEffect"
            } else {
                "Applied"
            })
        );
        assert_eq!(settled_signal.expected_effect_count, Some(1));
        assert_eq!(
            settled_signal.applied_effect_count,
            if *matched_count == 0 { 0 } else { 1 }
        );

        let settled_effects = reader.activity_effects(signal_id).await.unwrap();
        let mut expected_effects = initial_by_tag_effects[*producer_key].clone();
        expected_effects[0].authoritative_evidence_count = Some(i64::from(*matched_count));
        assert_eq!(settled_effects, expected_effects);
        settled_by_tag_signals.insert(*producer_key, settled_signal);
        settled_by_tag_effects.insert(*producer_key, settled_effects);
    }
    assert_eq!(relay.sent.load(Ordering::SeqCst), relay_cardinality);
    assert_eq!(lock(&relay.signal_ids).len(), 3);
    let evidenced_signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(evidenced_signals.matching_count, signal_cardinality);
    let mut evidenced_effect_cardinality = 0;
    for signal in &evidenced_signals.items {
        evidenced_effect_cardinality += reader
            .activity_effects(signal.signal_id)
            .await
            .unwrap()
            .len();
    }
    assert_eq!(evidenced_effect_cardinality, effect_cardinality);

    for (producer_key, envelope_index, _, _) in &by_tag_cases {
        let payload = serde_json::to_vec(&envelopes[*envelope_index].1).unwrap();
        let (acceptance, _) = event_ingress
            .append(
                &format!("matrix:{producer_key}:redelivery"),
                producer_key,
                payload,
            )
            .await
            .unwrap();
        assert_eq!(acceptance, RedisEventIngressAcceptance::Appended);
    }
    let redelivery_shutdown = CancellationToken::new();
    let redelivery_consumer = tokio::spawn(run_event_consumer(
        event_ingress.clone(),
        IngressCoordinator::new(producer_store.clone()),
        repositories,
        working_set,
        relay.clone(),
        redelivery_shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if event_ingress
                .quota_state()
                .await
                .is_ok_and(|quota| quota.pending_deliveries == 0 && quota.accepted_deliveries == 8)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("production consumer did not acknowledge terminal ByTag redeliveries");
    redelivery_shutdown.cancel();
    redelivery_consumer.await.unwrap().unwrap();

    let redelivery_quota = event_ingress.quota_state().await.unwrap();
    assert_eq!(redelivery_quota.pending_deliveries, 0);
    assert_eq!(redelivery_quota.accepted_deliveries, 8);
    assert_eq!(relay.sent.load(Ordering::SeqCst), relay_cardinality);
    assert_eq!(lock(&relay.signal_ids).len(), 3);
    let redelivered_events = reader.activity_events_page(None, None, 10).await.unwrap();
    let redelivered_signals = reader.activity_signals_page(None, None, 10).await.unwrap();
    assert_eq!(redelivered_events.matching_count, 6);
    assert_eq!(redelivered_signals.matching_count, signal_cardinality);
    let mut redelivered_effect_cardinality = 0;
    for signal in &redelivered_signals.items {
        redelivered_effect_cardinality += reader
            .activity_effects(signal.signal_id)
            .await
            .unwrap()
            .len();
    }
    assert_eq!(redelivered_effect_cardinality, effect_cardinality);
    for (producer_key, _, _, _) in &by_tag_cases {
        let event_id = by_tag_event_ids[*producer_key];
        let signal_id = root_signal_ids[*producer_key];
        let redelivered_event = redelivered_events
            .items
            .iter()
            .find(|event| event.idempotency_key.as_deref() == Some(*producer_key))
            .unwrap();
        assert_eq!(redelivered_event.event_id, event_id);
        let redelivered_children = reader.activity_signals_for_event(event_id).await.unwrap();
        assert_eq!(redelivered_children.len(), 1);
        assert_eq!(
            redelivered_children[0],
            settled_by_tag_signals[*producer_key]
        );
        assert_eq!(
            reader.activity_effects(signal_id).await.unwrap(),
            settled_by_tag_effects[*producer_key]
        );
        match producer_store
            .reserve(producer_key, &hashes[*producer_key])
            .await
            .unwrap()
        {
            RedisIngressReservationOutcome::Complete(proof) => {
                assert_eq!(proof.event_id(), Some(event_id));
                assert_eq!(proof.signal_id(), signal_id);
            }
            _ => panic!("terminal ByTag redelivery reminted its Activity identity"),
        }
    }

    for workflow_id in workflow_ids {
        signal_subscription_index().unregister(workflow_id);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and OpenSSL"]
async fn real_redis_event_ingress_laws_cover_replay_reclaim_pressure_rejection_and_ack() {
    let namespace = format!("event-ingress-law-{}", NEXT_REDIS.load(Ordering::Relaxed));
    let fixture = RedisFixture::start(&namespace).await;
    let event_capability = Arc::new(OpenEventCapability::default());
    let idempotency_capability = Arc::new(OpenIdempotencyCapability::default());
    let first_event = event_adapter(
        &fixture,
        &namespace,
        "conductor-a",
        Arc::clone(&event_capability),
    )
    .await;
    let mut first_store_config = idempotency_config(&namespace);
    first_store_config.claim_lease = Duration::from_secs(1);
    first_store_config.terminal_retention = Duration::from_secs(5);
    let first_store = RedisIngressIdempotencyStore::connect(
        fixture.idempotency_client(),
        first_store_config,
        RedisDurabilityGuard::default(),
        Arc::clone(&idempotency_capability) as Arc<dyn RedisIngressIdempotencyCapability>,
    )
    .await
    .unwrap();

    let payload = br#"{"v":1,"variant":"trigger"}"#.to_vec();
    let hash = payload_hash(&payload);
    let (accepted, stream_id) = first_event
        .append("transport:1", "producer:1", payload.clone())
        .await
        .unwrap();
    assert_eq!(accepted, RedisEventIngressAcceptance::Appended);
    let (replayed, replayed_stream_id) = first_event
        .append("transport:1", "producer:1", payload.clone())
        .await
        .unwrap();
    assert_eq!(replayed, RedisEventIngressAcceptance::ReplayedPending);
    assert_eq!(replayed_stream_id, stream_id);

    let delivery = first_event.next_delivery().await.unwrap().unwrap();
    assert_eq!(delivery.stream_id, stream_id);
    assert_eq!(delivery.producer_key, "producer:1");
    assert_eq!(delivery.payload, payload);
    let mut reservation = match first_store.reserve("producer:1", &hash).await.unwrap() {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("first producer claim was not acquired"),
    };
    let signal_id = reservation.signal_id();
    let event_id = reservation
        .event_id()
        .expect("new Redis reservation Event UUID");
    match first_store.reserve("producer:1", &hash).await.unwrap() {
        RedisIngressReservationOutcome::Pending => {}
        RedisIngressReservationOutcome::Acquired(reclaimed) => {
            assert_eq!(reclaimed.signal_id(), signal_id);
            assert_eq!(reclaimed.event_id(), Some(event_id));
            reservation = reclaimed;
        }
        _ => panic!("duplicate producer claim did not remain pending or reclaim"),
    }
    let effects = reservation
        .persist_effects(
            b"stable-signal-effect".to_vec(),
            b"event-variable-and-capture-result".to_vec(),
            vec![b"relay-intent-1".to_vec(), b"relay-intent-2".to_vec()],
        )
        .await
        .unwrap();
    assert_eq!(effects.relay_intents.len(), 2);

    let before_ack = first_event.quota_state().await.unwrap();
    assert_eq!(before_ack.delivery_records, 1);
    assert_eq!(before_ack.pending_deliveries, 1);
    drop(first_event);
    drop(first_store);

    tokio::time::sleep(Duration::from_millis(30)).await;
    let recovered_event = event_adapter(
        &fixture,
        &namespace,
        "conductor-b",
        Arc::clone(&event_capability),
    )
    .await;
    let mut recovered_store_config = idempotency_config(&namespace);
    recovered_store_config.claim_lease = Duration::from_secs(1);
    recovered_store_config.terminal_retention = Duration::from_secs(5);
    let recovered_store = RedisIngressIdempotencyStore::connect(
        fixture.idempotency_client(),
        recovered_store_config,
        RedisDurabilityGuard::default(),
        Arc::clone(&idempotency_capability) as Arc<dyn RedisIngressIdempotencyCapability>,
    )
    .await
    .unwrap();
    let recovered_delivery = recovered_event.next_delivery().await.unwrap().unwrap();
    assert_eq!(recovered_delivery.stream_id, stream_id);
    let (operation, recovered_effects) =
        match recovered_store.reserve("producer:1", &hash).await.unwrap() {
            RedisIngressReservationOutcome::Ready(operation, effects) => (operation, effects),
            _ => panic!("durable effects were not recovered"),
        };
    assert_eq!(recovered_effects, effects);
    assert_eq!(
        operation.activity_identity().await.unwrap(),
        Some((event_id, signal_id))
    );
    assert_eq!(
        recovered_store.quota_state().await.unwrap().effect_records,
        1,
        "recovery must not emit a second Signal effect"
    );
    let proof = operation.mark_relayed().await.unwrap();
    assert!(!recovered_store
        .cleanup_terminal("producer:1", &hash)
        .await
        .unwrap());
    event_capability.open.store(false, Ordering::SeqCst);
    assert_eq!(
        recovered_event.complete(&recovered_delivery, &proof).await,
        Err(RedisEventIngressError::Unavailable)
    );
    let capability_loss = recovered_event.quota_state().await.unwrap();
    assert_eq!(capability_loss.delivery_records, 1);
    assert_eq!(capability_loss.pending_deliveries, 1);
    event_capability.open.store(true, Ordering::SeqCst);
    recovered_event
        .complete(&recovered_delivery, &proof)
        .await
        .unwrap();
    let after_ack = recovered_event.quota_state().await.unwrap();
    assert_eq!(after_ack.delivery_records, 0);
    assert_eq!(after_ack.pending_deliveries, 0);
    assert_eq!(after_ack.accepted_deliveries, 1);
    assert!(matches!(
        recovered_store.reserve("producer:1", &hash).await.unwrap(),
        RedisIngressReservationOutcome::Complete(_)
    ));

    let conflicting_payload = br#"{"v":1,"variant":"cancel"}"#.to_vec();
    let conflicting_hash = payload_hash(&conflicting_payload);
    recovered_event
        .append("transport:2", "producer:1", conflicting_payload)
        .await
        .unwrap();
    let conflicting_delivery = recovered_event.next_delivery().await.unwrap().unwrap();
    let conflict = match recovered_store
        .reserve("producer:1", &conflicting_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Conflict(conflict) => conflict,
        _ => panic!("different payload hash did not conflict"),
    };
    let common = IngressCoordinator::new(Arc::new(recovered_store.clone()));
    match common
        .reserve("producer:1", &conflicting_hash)
        .await
        .unwrap()
    {
        tickr_conductor::ingress_idempotency::ReservationOutcome::Conflict { proof, .. } => {
            assert_eq!(proof.activity_identity(), Some((event_id, signal_id)))
        }
        _ => panic!("conflict lost its original Activity identity"),
    }
    assert_eq!(conflict.original_signal_id, signal_id);
    recovered_event
        .complete(&conflicting_delivery, &conflict.proof)
        .await
        .unwrap();
    assert_eq!(
        recovered_event
            .quota_state()
            .await
            .unwrap()
            .rejected_deliveries,
        1
    );

    let rejected_payload = br#"{"v":999}"#.to_vec();
    let rejected_hash = payload_hash(&rejected_payload);
    recovered_event
        .append("transport:3", "producer:3", rejected_payload)
        .await
        .unwrap();
    let rejected_delivery = recovered_event.next_delivery().await.unwrap().unwrap();
    let rejected_reservation = match recovered_store
        .reserve("producer:3", &rejected_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("permanent-rejection reservation was not acquired"),
    };
    let rejection_proof = rejected_reservation
        .reject(
            "unsupported envelope version",
            IngressRejectionReason::InputValidation,
        )
        .await
        .unwrap();
    assert_eq!(
        rejection_proof.rejection_reason(),
        Some(IngressRejectionReason::InputValidation)
    );
    recovered_event
        .complete(&rejected_delivery, &rejection_proof)
        .await
        .unwrap();
    assert_eq!(
        recovered_store
            .quota_state()
            .await
            .unwrap()
            .rejection_records,
        1
    );
    let rejected_event_id = rejected_reservation
        .event_id()
        .expect("new rejected reservation Event UUID");
    let rejected_signal_id = rejected_reservation.signal_id();
    let common = IngressCoordinator::new(Arc::new(recovered_store.clone()));
    match common.reserve("producer:3", &rejected_hash).await.unwrap() {
        tickr_conductor::ingress_idempotency::ReservationOutcome::Rejected(proof) => {
            assert_eq!(
                proof.activity_identity(),
                Some((rejected_event_id, rejected_signal_id))
            );
            assert_eq!(
                proof.rejection_reason(),
                Some(IngressRejectionReason::InputValidation)
            );
        }
        _ => panic!("rejected reclaim lost typed durable proof"),
    }

    let malformed_payload = b"not-json".to_vec();
    recovered_event
        .append("transport:4", "producer:4", malformed_payload)
        .await
        .unwrap();
    let malformed_delivery = recovered_event.next_delivery().await.unwrap().unwrap();
    recovered_event
        .complete_permanent_rejection(&malformed_delivery, "malformed Event envelope")
        .await
        .unwrap();
    assert_eq!(
        recovered_event
            .quota_state()
            .await
            .unwrap()
            .rejected_deliveries,
        3
    );

    let reclaim_payload = payload_hash(b"reclaim");
    let first_reclaim = match recovered_store
        .reserve("producer:reclaim", &reclaim_payload)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("reclaim reservation was not acquired"),
    };
    let reclaim_signal = first_reclaim.signal_id();
    first_reclaim.abandon().await.unwrap();
    let reclaimed = match recovered_store
        .reserve("producer:reclaim", &reclaim_payload)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("abandoned reservation was not reclaimed"),
    };
    assert_eq!(reclaimed.signal_id(), reclaim_signal);

    let pressure_payload = vec![7_u8; 200];
    assert!(recovered_event
        .append("pressure:1", "pressure-key", pressure_payload.clone())
        .await
        .is_ok());
    assert!(recovered_event
        .append("pressure:2", "pressure-key", pressure_payload.clone())
        .await
        .is_ok());
    assert_eq!(
        recovered_event
            .append("pressure:3", "pressure-key", pressure_payload)
            .await,
        Err(RedisEventIngressError::CapacityFenced)
    );
    let pressure = recovered_event.quota_state().await.unwrap();
    assert_eq!(pressure.delivery_records, 2);
    assert!(pressure.used_bytes >= pressure.soft_limit_bytes);

    let producer_digest = Sha256::digest(b"producer:1")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let mut cleanup_admin = fixture
        .admin_client()
        .get_multiplexed_tokio_connection()
        .await
        .unwrap();
    let _: i64 = redis::cmd("HSET")
        .arg(format!(
            "tickr:{{{namespace}}}:ingress-idempotency-store:producer:{producer_digest}"
        ))
        .arg("retention_until")
        .arg("0")
        .query_async(&mut cleanup_admin)
        .await
        .unwrap();
    assert!(recovered_store
        .cleanup_terminal("producer:1", &hash)
        .await
        .unwrap());
    assert!(lock(&event_capability.failures).is_empty());
    assert!(lock(&idempotency_capability.failures).is_empty());
    let mut legacy_config = idempotency_config(&namespace);
    legacy_config.claim_lease = Duration::from_secs(5);
    let recovered_store = RedisIngressIdempotencyStore::connect(
        fixture.idempotency_client(),
        legacy_config,
        RedisDurabilityGuard::default(),
        Arc::clone(&idempotency_capability) as Arc<dyn RedisIngressIdempotencyCapability>,
    )
    .await
    .unwrap();
    // A pre-feature producer record without event_id remains forward-only absent
    // through reclaim, Ready, and Complete; reserve never backfills history.
    let legacy_producer = "producer:pre-feature";
    let legacy_hash = payload_hash(b"pre-feature");
    let legacy_reservation = match recovered_store
        .reserve(legacy_producer, &legacy_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("pre-feature reservation was not acquired"),
    };
    let legacy_signal_id = legacy_reservation.signal_id();
    let producer_digest = Sha256::digest(legacy_producer.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let legacy_key =
        format!("tickr:{{{namespace}}}:ingress-idempotency-store:producer:{producer_digest}");
    let mut admin = fixture
        .admin_client()
        .get_multiplexed_tokio_connection()
        .await
        .unwrap();
    let removed: i64 = redis::cmd("HDEL")
        .arg(&legacy_key)
        .arg("event_id")
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(removed, 1);
    assert!(matches!(
        recovered_store
            .reserve(legacy_producer, &legacy_hash)
            .await
            .unwrap(),
        RedisIngressReservationOutcome::Pending
    ));
    let legacy_conflict_hash = payload_hash(b"pre-feature-conflict");
    match recovered_store
        .reserve(legacy_producer, &legacy_conflict_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Conflict(conflict) => {
            assert_eq!(conflict.original_signal_id, legacy_signal_id);
            assert_eq!(conflict.proof.event_id(), None);
        }
        _ => panic!("pre-feature conflict did not preserve absence"),
    }
    let _: i64 = redis::cmd("HSET")
        .arg(&legacy_key)
        .arg("lease_until")
        .arg("0")
        .query_async(&mut admin)
        .await
        .unwrap();
    let legacy_reclaimed = match recovered_store
        .reserve(legacy_producer, &legacy_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("pre-feature reservation was not reclaimed"),
    };
    assert_eq!(legacy_reclaimed.signal_id(), legacy_signal_id);
    assert_eq!(legacy_reclaimed.event_id(), None);
    legacy_reclaimed
        .persist_effects(
            b"legacy-effect".to_vec(),
            b"legacy-results".to_vec(),
            Vec::new(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let legacy_operation = match recovered_store
        .reserve(legacy_producer, &legacy_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Ready(operation, _) => operation,
        _ => panic!("pre-feature Ready record was not recovered"),
    };
    assert_eq!(legacy_operation.activity_identity().await.unwrap(), None);
    legacy_operation.mark_relayed().await.unwrap();
    let common = IngressCoordinator::new(Arc::new(recovered_store.clone()));
    match common.reserve(legacy_producer, &legacy_hash).await.unwrap() {
        tickr_conductor::ingress_idempotency::ReservationOutcome::Complete(proof) => {
            assert_eq!(proof.activity_identity(), None);
        }
        _ => panic!("pre-feature Complete proof was not recovered"),
    }
    let legacy_rejected_producer = "producer:pre-feature-rejected";
    let legacy_rejected_hash = payload_hash(b"pre-feature-rejected");
    let legacy_rejected = match recovered_store
        .reserve(legacy_rejected_producer, &legacy_rejected_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation,
        _ => panic!("pre-feature rejected reservation was not acquired"),
    };
    let legacy_rejected_signal_id = legacy_rejected.signal_id();
    legacy_rejected
        .reject("legacy rejected", IngressRejectionReason::InputValidation)
        .await
        .unwrap();
    let rejected_digest = Sha256::digest(legacy_rejected_producer.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let removed: i64 = redis::cmd("HDEL")
        .arg(format!(
            "tickr:{{{namespace}}}:ingress-idempotency-store:producer:{rejected_digest}"
        ))
        .arg("event_id")
        .arg("rejection_reason")
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(removed, 2);
    match recovered_store
        .reserve(legacy_rejected_producer, &legacy_rejected_hash)
        .await
        .unwrap()
    {
        RedisIngressReservationOutcome::Rejected(proof) => {
            assert_eq!(proof.signal_id(), legacy_rejected_signal_id);
            assert_eq!(proof.event_id(), None);
            assert_eq!(proof.rejection_reason(), None);
        }
        _ => panic!("pre-feature Rejected proof was not preserved"),
    }

    let mut event_connection = fixture
        .event_client()
        .get_multiplexed_tokio_connection()
        .await
        .unwrap();
    let cross_role: redis::RedisResult<Option<String>> = redis::cmd("HGET")
        .arg(format!(
            "tickr:{{{namespace}}}:ingress-idempotency-store:quota"
        ))
        .arg("used_bytes")
        .query_async(&mut event_connection)
        .await;
    assert!(
        cross_role.is_err(),
        "EventIngress credential crossed its role namespace"
    );

    let mut idempotency_connection = fixture
        .idempotency_client()
        .get_multiplexed_tokio_connection()
        .await
        .unwrap();
    let cross_role: redis::RedisResult<Option<String>> = redis::cmd("HGET")
        .arg(format!("tickr:{{{namespace}}}:event-ingress:quota"))
        .arg("used_bytes")
        .query_async(&mut idempotency_connection)
        .await;
    assert!(
        cross_role.is_err(),
        "IngressIdempotencyStore credential crossed its role namespace"
    );

    let _ = fixture.admin_client();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and OpenSSL"]
async fn real_redis_ingress_idempotency_hard_limit_preserves_accepted_reservation() {
    let namespace = format!(
        "event-ingress-pressure-{}",
        NEXT_REDIS.load(Ordering::Relaxed)
    );
    let fixture = RedisFixture::start(&namespace).await;
    let capability = Arc::new(OpenIdempotencyCapability::default());
    let mut config = idempotency_config(&namespace);
    config.max_producer_records = NonZeroUsize::new(1).unwrap();
    config.soft_limit_bytes = 400;
    config.hard_limit_bytes = 700;
    let store = RedisIngressIdempotencyStore::connect(
        fixture.idempotency_client(),
        config,
        RedisDurabilityGuard::default(),
        Arc::clone(&capability) as Arc<dyn RedisIngressIdempotencyCapability>,
    )
    .await
    .unwrap();
    let first_hash = payload_hash(b"first");
    let first_signal = match store.reserve("first", &first_hash).await.unwrap() {
        RedisIngressReservationOutcome::Acquired(reservation) => reservation.signal_id(),
        _ => panic!("first reservation was not acquired"),
    };
    assert!(matches!(
        store.reserve("second", &payload_hash(b"second")).await,
        Err(RedisIngressIdempotencyError::CapacityFenced)
    ));
    let replay = store.reserve("first", &first_hash).await.unwrap();
    match replay {
        RedisIngressReservationOutcome::Pending => {}
        RedisIngressReservationOutcome::Acquired(reservation) => {
            assert_eq!(reservation.signal_id(), first_signal)
        }
        _ => panic!("accepted reservation was lost under pressure"),
    }
    assert_eq!(store.quota_state().await.unwrap().producer_records, 1);
    assert!(lock(&capability.failures).is_empty());
}

#[test]
#[ignore = "spawned by real_process_redis_ingress_crash_boundaries_converge"]
fn redis_ingress_process_child() {
    if std::env::var_os("TICKR_REDIS_INGRESS_CHILD").is_none() {
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let port = std::env::var("TICKR_REDIS_INGRESS_PORT")
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let roots = std::env::var("TICKR_REDIS_INGRESS_ROOTS").unwrap();
        let namespace = std::env::var("TICKR_REDIS_INGRESS_NAMESPACE").unwrap();
        let boundary = std::env::var("TICKR_REDIS_INGRESS_BOUNDARY").unwrap();
        let marker = PathBuf::from(std::env::var("TICKR_REDIS_INGRESS_MARKER").unwrap());
        let event_capability = Arc::new(OpenEventCapability::default());
        let idempotency_capability = Arc::new(OpenIdempotencyCapability::default());
        let event = RedisEventIngress::connect(
            tls_client(port, "event-ingress", EVENT_PASSWORD, &roots),
            event_config(&namespace, "crashing-conductor"),
            RedisDurabilityGuard::default(),
            event_capability,
        )
        .await
        .unwrap();
        let store = RedisIngressIdempotencyStore::connect(
            tls_client(port, "ingress-idempotency", IDEMPOTENCY_PASSWORD, &roots),
            idempotency_config(&namespace),
            RedisDurabilityGuard::default(),
            idempotency_capability,
        )
        .await
        .unwrap();
        let payload = b"crash-boundary-event".to_vec();
        let hash = payload_hash(&payload);
        if boundary == "reservation" {
            event
                .append("crash:reservation", "crash-producer", payload)
                .await
                .unwrap();
            let _ = event.next_delivery().await.unwrap().unwrap();
            let _ = store.reserve("crash-producer", &hash).await.unwrap();
        } else if boundary == "effects-and-intent" {
            let reservation = match store.reserve("crash-producer", &hash).await.unwrap() {
                RedisIngressReservationOutcome::Acquired(reservation) => reservation,
                _ => panic!("crash effects reservation unavailable"),
            };
            reservation
                .persist_effects(
                    b"one-signal-effect".to_vec(),
                    b"one-capture-result".to_vec(),
                    vec![b"one-relay-intent".to_vec()],
                )
                .await
                .unwrap();
        } else if boundary == "permanent-rejection" {
            event
                .append("crash:rejection", "rejected-producer", payload)
                .await
                .unwrap();
            let _ = event.next_delivery().await.unwrap().unwrap();
            let reservation = match store.reserve("rejected-producer", &hash).await.unwrap() {
                RedisIngressReservationOutcome::Acquired(reservation) => reservation,
                _ => panic!("crash rejection reservation unavailable"),
            };
            let _ = reservation
                .reject("permanent", IngressRejectionReason::InputValidation)
                .await
                .unwrap();
        } else if boundary == "delivery-ack" {
            event
                .append("crash:ack", "acked-producer", payload)
                .await
                .unwrap();
            let delivery = event.next_delivery().await.unwrap().unwrap();
            let reservation = match store.reserve("acked-producer", &hash).await.unwrap() {
                RedisIngressReservationOutcome::Acquired(reservation) => reservation,
                _ => panic!("crash ACK reservation unavailable"),
            };
            reservation
                .persist_effects(
                    b"one-signal-effect".to_vec(),
                    b"one-capture-result".to_vec(),
                    vec![b"one-relay-intent".to_vec()],
                )
                .await
                .unwrap();
            let proof = reservation.operation().mark_relayed().await.unwrap();
            event.complete(&delivery, &proof).await.unwrap();
        }
        fs::write(&marker, boundary).unwrap();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker, OpenSSL, and subprocess execution"]
async fn real_process_redis_ingress_crash_boundaries_converge() {
    for boundary in [
        "reservation",
        "effects-and-intent",
        "permanent-rejection",
        "delivery-ack",
    ] {
        let namespace = format!(
            "event-ingress-crash-{boundary}-{}",
            NEXT_REDIS.load(Ordering::Relaxed)
        );
        let fixture = RedisFixture::start(&namespace).await;
        let marker_dir = tempfile::tempdir().unwrap();
        let marker = marker_dir.path().join("boundary");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "redis_ingress_process_child",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("TICKR_REDIS_INGRESS_CHILD", "1")
            .env("TICKR_REDIS_INGRESS_PORT", fixture.port.to_string())
            .env("TICKR_REDIS_INGRESS_ROOTS", &fixture.trust_roots)
            .env("TICKR_REDIS_INGRESS_NAMESPACE", &namespace)
            .env("TICKR_REDIS_INGRESS_BOUNDARY", boundary)
            .env("TICKR_REDIS_INGRESS_MARKER", &marker)
            .spawn()
            .unwrap();
        await_marker(&mut child, &marker, boundary).await;
        child.kill().unwrap();
        let _ = child.wait().unwrap();

        let event_capability = Arc::new(OpenEventCapability::default());
        let idempotency_capability = Arc::new(OpenIdempotencyCapability::default());
        let event =
            event_adapter(&fixture, &namespace, "recovery-conductor", event_capability).await;
        let mut recovery_config = idempotency_config(&namespace);
        recovery_config.claim_lease = Duration::from_secs(5);
        let store = RedisIngressIdempotencyStore::connect(
            fixture.idempotency_client(),
            recovery_config,
            RedisDurabilityGuard::default(),
            idempotency_capability,
        )
        .await
        .unwrap();
        let hash = payload_hash(b"crash-boundary-event");
        match boundary {
            "reservation" => {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let delivery = event.next_delivery().await.unwrap().unwrap();
                let reservation = match store.reserve("crash-producer", &hash).await.unwrap() {
                    RedisIngressReservationOutcome::Acquired(reservation) => reservation,
                    _ => panic!("reservation did not reclaim after process crash"),
                };
                assert!(reservation.event_id().is_some());
                reservation
                    .persist_effects(
                        b"one-signal-effect".to_vec(),
                        b"one-capture-result".to_vec(),
                        vec![b"one-relay-intent".to_vec()],
                    )
                    .await
                    .unwrap();
                let proof = reservation.operation().mark_relayed().await.unwrap();
                event.complete(&delivery, &proof).await.unwrap();
            }
            "effects-and-intent" => {
                let (operation, effects) =
                    match store.reserve("crash-producer", &hash).await.unwrap() {
                        RedisIngressReservationOutcome::Ready(operation, effects) => {
                            (operation, effects)
                        }
                        _ => panic!("effects and relay intent did not recover"),
                    };
                assert!(operation.event_id().is_some());
                assert_eq!(effects.signal_effect, b"one-signal-effect");
                assert_eq!(effects.relay_intents, vec![b"one-relay-intent".to_vec()]);
                let _ = operation.mark_relayed().await.unwrap();
                assert_eq!(store.quota_state().await.unwrap().effect_records, 1);
            }
            "permanent-rejection" => {
                let first_proof = match store.reserve("rejected-producer", &hash).await.unwrap() {
                    RedisIngressReservationOutcome::Rejected(proof) => proof,
                    _ => panic!("permanent rejection did not recover"),
                };
                assert!(first_proof.event_id().is_some());
                assert_eq!(
                    first_proof.rejection_reason(),
                    Some(IngressRejectionReason::InputValidation)
                );
                tokio::time::sleep(Duration::from_millis(30)).await;
                let delivery = event.next_delivery().await.unwrap().unwrap();
                let proof = match store.reserve("rejected-producer", &hash).await.unwrap() {
                    RedisIngressReservationOutcome::Rejected(proof) => proof,
                    _ => panic!("permanent rejection did not recover"),
                };
                assert_eq!(proof.event_id(), first_proof.event_id());
                assert_eq!(proof.rejection_reason(), first_proof.rejection_reason());
                event.complete(&delivery, &proof).await.unwrap();
            }
            "delivery-ack" => {
                let (acceptance, _) = event
                    .append(
                        "crash:ack",
                        "acked-producer",
                        b"crash-boundary-event".to_vec(),
                    )
                    .await
                    .unwrap();
                assert_eq!(acceptance, RedisEventIngressAcceptance::ReplayedCompleted);
                assert!(event.next_delivery().await.unwrap().is_none());
                assert_eq!(event.quota_state().await.unwrap().accepted_deliveries, 1);
                match store.reserve("acked-producer", &hash).await.unwrap() {
                    RedisIngressReservationOutcome::Complete(proof) => {
                        assert!(proof.event_id().is_some());
                    }
                    _ => panic!("completed delivery lost its Activity identity"),
                }
            }
            _ => unreachable!(),
        }
    }
}

async fn await_marker(child: &mut std::process::Child, marker: &Path, expected: &str) {
    for _ in 0..400 {
        if fs::read_to_string(marker).is_ok_and(|value| value == expected) {
            return;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("Redis ingress child exited before {expected}: {status}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("Redis ingress child did not reach {expected}");
}

fn generate_tls(path: &Path) -> String {
    run(
        Command::new("openssl").args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            path.join("ca.key").to_str().unwrap(),
            "-out",
            path.join("ca.crt").to_str().unwrap(),
            "-subj",
            "/CN=tickr-test-ca",
            "-days",
            "1",
        ]),
        "generate Redis ingress CA",
    );
    run(
        Command::new("openssl").args([
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            path.join("server.key").to_str().unwrap(),
            "-out",
            path.join("server.csr").to_str().unwrap(),
            "-subj",
            "/CN=localhost",
        ]),
        "generate Redis ingress server CSR",
    );
    fs::write(
        path.join("server.ext"),
        "subjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    run(
        Command::new("openssl").args([
            "x509",
            "-req",
            "-in",
            path.join("server.csr").to_str().unwrap(),
            "-CA",
            path.join("ca.crt").to_str().unwrap(),
            "-CAkey",
            path.join("ca.key").to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            path.join("server.crt").to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            path.join("server.ext").to_str().unwrap(),
        ]),
        "sign Redis ingress server certificate",
    );
    fs::read_to_string(path.join("ca.crt")).unwrap()
}

fn run(command: &mut Command, description: &str) {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{description}: {error}"));
    assert!(
        output.status.success(),
        "{description} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
