use anyhow::{anyhow, Context, Result};
use async_nats::jetstream::kv;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

use crate::idempotency;

pub const CLAIM_LEASE: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct NatsIngressIdempotencyStore {
    bucket: kv::Store,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum RelayIntent {
    Signal(Vec<u8>),
    WakeupSignal(Vec<u8>),
    GateOutcome(Vec<u8>),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum ProducerPhase {
    Reserved,
    Ready,
    Relayed,
    Rejected { reason: String },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum IngressRejectionReason {
    WorkflowNotFound,
    InputValidation,
    CaptureExtraction,
}

impl IngressRejectionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowNotFound => "WorkflowNotFound",
            Self::InputValidation => "InputValidation",
            Self::CaptureExtraction => "CaptureExtraction",
        }
    }

    pub fn from_code(value: &str) -> Option<Self> {
        match value {
            "WorkflowNotFound" => Some(Self::WorkflowNotFound),
            "InputValidation" => Some(Self::InputValidation),
            "CaptureExtraction" => Some(Self::CaptureExtraction),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ProducerRecord {
    version: u8,
    producer_key_sha256: String,
    payload_sha256: String,
    signal_id: Uuid,
    #[serde(default)]
    event_id: Option<Uuid>,
    #[serde(default)]
    rejection_reason: Option<IngressRejectionReason>,
    lease_owner: Uuid,
    lease_expires_at: DateTime<Utc>,
    phase: ProducerPhase,
    #[serde(default)]
    signal_effect: Vec<u8>,
    #[serde(default)]
    event_results: Vec<u8>,
    intents: Vec<RelayIntent>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum DeliveryOutcome {
    Accepted,
    Rejected { reason: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct DeliveryRecord {
    version: u8,
    producer_key_sha256: Option<String>,
    payload_sha256: String,
    outcome: DeliveryOutcome,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IngressEffects {
    pub signal_effect: Vec<u8>,
    pub event_results: Vec<u8>,
    pub relay_intents: Vec<RelayIntent>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IngressTerminalOutcome {
    Accepted,
    Rejected,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IngressOutcomeProof {
    producer_digest: String,
    payload_digest: String,
    signal_id: Option<Uuid>,
    event_id: Option<Uuid>,
    rejection_reason: Option<IngressRejectionReason>,
    outcome: IngressTerminalOutcome,
}

impl IngressOutcomeProof {
    pub fn new(
        producer_digest: impl Into<String>,
        payload_digest: impl Into<String>,
        outcome: IngressTerminalOutcome,
    ) -> Self {
        Self {
            producer_digest: producer_digest.into(),
            payload_digest: payload_digest.into(),
            signal_id: None,
            event_id: None,
            rejection_reason: None,
            outcome,
        }
    }
    pub fn with_activity_identity(mut self, event_id: Option<Uuid>, signal_id: Uuid) -> Self {
        self.event_id = event_id;
        self.signal_id = Some(signal_id);
        self
    }
    pub fn with_rejection_reason(mut self, reason: Option<IngressRejectionReason>) -> Self {
        self.rejection_reason = reason;
        self
    }

    pub fn producer_digest(&self) -> &str {
        &self.producer_digest
    }

    pub fn payload_digest(&self) -> &str {
        &self.payload_digest
    }

    pub fn outcome(&self) -> IngressTerminalOutcome {
        self.outcome
    }

    pub fn rejection_reason(&self) -> Option<IngressRejectionReason> {
        self.rejection_reason
    }
    pub fn activity_identity(&self) -> Option<(Uuid, Uuid)> {
        Some((self.event_id?, self.signal_id?))
    }
}

pub enum ReservationOutcome {
    Acquired(Arc<dyn IngressReservation>),
    Pending,
    Ready(Arc<dyn IngressOperation>, IngressEffects),
    Complete(IngressOutcomeProof),
    Rejected(IngressOutcomeProof),
    Conflict {
        original_signal_id: Uuid,
        original_hash: String,
        proof: IngressOutcomeProof,
    },
}

#[async_trait]
pub trait IngressIdempotencyStore: Send + Sync {
    async fn reserve(
        &self,
        producer_key: &str,
        payload_sha256: &[u8; 32],
    ) -> Result<ReservationOutcome>;
}

#[derive(Clone)]
pub struct IngressCoordinator {
    store: Arc<dyn IngressIdempotencyStore>,
}

impl IngressCoordinator {
    pub fn new(store: Arc<dyn IngressIdempotencyStore>) -> Self {
        Self { store }
    }

    pub async fn reserve(
        &self,
        producer_key: &str,
        payload_sha256: &[u8; 32],
    ) -> Result<ReservationOutcome> {
        self.store.reserve(producer_key, payload_sha256).await
    }
}

#[async_trait]
pub trait IngressOperation: Send + Sync {
    async fn activity_identity(&self) -> Result<Option<(Uuid, Uuid)>>;
    async fn mark_relayed(&self) -> Result<IngressOutcomeProof>;
}

#[async_trait]
pub trait IngressReservation: Send + Sync {
    fn signal_id(&self) -> Uuid;
    fn event_id(&self) -> Option<Uuid>;
    fn operation(&self) -> Arc<dyn IngressOperation>;
    async fn persist_effects(&self, effects: IngressEffects) -> Result<IngressEffects>;
    async fn reject(
        &self,
        reason: String,
        rejection_reason: IngressRejectionReason,
    ) -> Result<IngressOutcomeProof>;
    async fn abandon(&self) -> Result<()>;
}

#[derive(Clone)]
struct NatsIngressOperation {
    store: NatsIngressIdempotencyStore,
    key: String,
}

struct NatsIngressReservation {
    operation: NatsIngressOperation,
    owner: Uuid,
    signal_id: Uuid,
    event_id: Option<Uuid>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IngressBoundary {
    AfterReservation,
    AfterEffects,
    AfterCapturePersistence,
    AfterRelayIntentPersistence,
    AfterPermanentRejection,
    BeforeDeliveryAck,
}

impl IngressBoundary {
    fn name(self) -> &'static str {
        match self {
            Self::AfterReservation => "after-reservation",
            Self::AfterEffects => "after-effects",
            Self::AfterCapturePersistence => "after-capture-persistence",
            Self::AfterRelayIntentPersistence => "after-relay-intent-persistence",
            Self::AfterPermanentRejection => "after-permanent-rejection",
            Self::BeforeDeliveryAck => "before-delivery-ack",
        }
    }
}

#[inline]
pub fn observe_ingress_boundary(boundary: IngressBoundary) {
    #[cfg(debug_assertions)]
    if std::env::var("TICKR_TEST_INGRESS_CRASH_BOUNDARY").as_deref() == Ok(boundary.name()) {
        std::process::exit(86);
    }
}

impl NatsIngressIdempotencyStore {
    pub async fn open(nats: &async_nats::Client) -> Result<Self> {
        Ok(Self {
            bucket: idempotency::open_bucket(nats).await?,
        })
    }

    pub async fn record_delivery(
        &self,
        delivery_sequence: u64,
        producer_key: Option<&str>,
        payload_sha256: &[u8; 32],
        outcome: DeliveryOutcome,
    ) -> Result<()> {
        let key = format!("delivery.{delivery_sequence}");
        let record = DeliveryRecord {
            version: 1,
            producer_key_sha256: producer_key.map(|value| sha256_hex(value.as_bytes())),
            payload_sha256: hex::encode(payload_sha256),
            outcome,
        };
        let bytes = serde_json::to_vec(&record).context("encode ingress delivery record")?;
        match self.bucket.create(&key, bytes.into()).await {
            Ok(_) => Ok(()),
            Err(_) => {
                let Some(existing) = self
                    .bucket
                    .get(&key)
                    .await
                    .with_context(|| format!("read ingress delivery record `{key}`"))?
                else {
                    return Err(anyhow!("ingress delivery record `{key}` disappeared"));
                };
                let existing: DeliveryRecord = serde_json::from_slice(&existing)
                    .with_context(|| format!("decode ingress delivery record `{key}`"))?;
                if existing == record {
                    Ok(())
                } else {
                    Err(anyhow!("conflicting ingress delivery record `{key}`"))
                }
            }
        }
    }
}

#[async_trait]
impl IngressIdempotencyStore for NatsIngressIdempotencyStore {
    async fn reserve(
        &self,
        producer_key: &str,
        payload_sha256: &[u8; 32],
    ) -> Result<ReservationOutcome> {
        let producer_key_sha256 = sha256_hex(producer_key.as_bytes());
        let key = format!("producer.{producer_key_sha256}");
        let payload_sha256 = hex::encode(payload_sha256);
        let owner = Uuid::new_v4();

        for _ in 0..16 {
            let Some(entry) = self
                .bucket
                .entry(&key)
                .await
                .with_context(|| format!("read ingress producer claim `{key}`"))?
            else {
                let signal_id = Uuid::new_v4();
                let event_id = Uuid::new_v4();
                let record = ProducerRecord {
                    version: 2,
                    producer_key_sha256: producer_key_sha256.clone(),
                    payload_sha256: payload_sha256.clone(),
                    signal_id,
                    event_id: Some(event_id),
                    rejection_reason: None,
                    lease_owner: owner,
                    lease_expires_at: lease_deadline(),
                    phase: ProducerPhase::Reserved,
                    signal_effect: Vec::new(),
                    event_results: Vec::new(),
                    intents: Vec::new(),
                };
                let bytes = serde_json::to_vec(&record).context("encode ingress producer claim")?;
                if self.bucket.create(&key, bytes.into()).await.is_ok() {
                    return Ok(ReservationOutcome::Acquired(Arc::new(
                        NatsIngressReservation {
                            operation: NatsIngressOperation {
                                store: self.clone(),
                                key,
                            },
                            owner,
                            signal_id,
                            event_id: Some(event_id),
                        },
                    )));
                }
                continue;
            };

            let mut record: ProducerRecord = serde_json::from_slice(&entry.value)
                .with_context(|| format!("decode ingress producer claim `{key}`"))?;
            if !matches!(record.version, 1 | 2)
                || record.producer_key_sha256 != producer_key_sha256
                || (record.version == 2 && record.event_id.is_none())
                || (record.version == 2
                    && matches!(&record.phase, ProducerPhase::Rejected { .. })
                    && record.rejection_reason.is_none())
            {
                return Err(anyhow!("invalid ingress producer claim `{key}`"));
            }
            if record.payload_sha256 != payload_sha256 {
                return Ok(ReservationOutcome::Conflict {
                    original_signal_id: record.signal_id,
                    original_hash: record.payload_sha256,
                    proof: IngressOutcomeProof::new(
                        producer_key_sha256,
                        payload_sha256,
                        IngressTerminalOutcome::Rejected,
                    ),
                });
            }

            let operation = NatsIngressOperation {
                store: self.clone(),
                key: key.clone(),
            };
            match &record.phase {
                ProducerPhase::Ready => {
                    return Ok(ReservationOutcome::Ready(
                        Arc::new(operation),
                        record.effects(),
                    ));
                }
                ProducerPhase::Relayed => {
                    return Ok(ReservationOutcome::Complete(
                        record.proof(IngressTerminalOutcome::Accepted),
                    ));
                }
                ProducerPhase::Rejected { .. } => {
                    return Ok(ReservationOutcome::Rejected(
                        record.proof(IngressTerminalOutcome::Rejected),
                    ));
                }
                ProducerPhase::Reserved if record.lease_expires_at > Utc::now() => {
                    return Ok(ReservationOutcome::Pending);
                }
                ProducerPhase::Reserved => {
                    record.lease_owner = owner;
                    record.lease_expires_at = lease_deadline();
                    let bytes = serde_json::to_vec(&record)
                        .context("encode reclaimed ingress producer claim")?;
                    if self
                        .bucket
                        .update(&key, bytes.into(), entry.revision)
                        .await
                        .is_ok()
                    {
                        return Ok(ReservationOutcome::Acquired(Arc::new(
                            NatsIngressReservation {
                                operation,
                                owner,
                                signal_id: record.signal_id,
                                event_id: record.event_id,
                            },
                        )));
                    }
                }
            }
        }

        Err(anyhow!("ingress producer claim changed too frequently"))
    }
}

#[async_trait]
impl IngressOperation for NatsIngressOperation {
    async fn activity_identity(&self) -> Result<Option<(Uuid, Uuid)>> {
        let record = self.load().await?;
        Ok(record.event_id.map(|event_id| (event_id, record.signal_id)))
    }
    async fn mark_relayed(&self) -> Result<IngressOutcomeProof> {
        self.update(None, |record| match record.phase {
            ProducerPhase::Ready => {
                record.phase = ProducerPhase::Relayed;
                Ok(())
            }
            ProducerPhase::Relayed => Ok(()),
            _ => Err(anyhow!("ingress relay completion requires ready intent")),
        })
        .await?;
        Ok(self.load().await?.proof(IngressTerminalOutcome::Accepted))
    }
}

#[async_trait]
impl IngressReservation for NatsIngressReservation {
    fn signal_id(&self) -> Uuid {
        self.signal_id
    }
    fn event_id(&self) -> Option<Uuid> {
        self.event_id
    }

    fn operation(&self) -> Arc<dyn IngressOperation> {
        Arc::new(self.operation.clone())
    }

    async fn persist_effects(&self, effects: IngressEffects) -> Result<IngressEffects> {
        self.operation
            .update(Some(self.owner), |record| {
                if record.phase != ProducerPhase::Reserved {
                    return Err(anyhow!("ingress effects require an active reservation"));
                }
                record.signal_effect = effects.signal_effect.clone();
                record.event_results = effects.event_results.clone();
                record.intents = effects.relay_intents.clone();
                record.phase = ProducerPhase::Ready;
                Ok(())
            })
            .await?;
        Ok(self.operation.load().await?.effects())
    }

    async fn reject(
        &self,
        reason: String,
        rejection_reason: IngressRejectionReason,
    ) -> Result<IngressOutcomeProof> {
        self.operation
            .update(Some(self.owner), |record| {
                if record.phase != ProducerPhase::Reserved {
                    return Err(anyhow!("ingress rejection requires a reservation"));
                }
                record.phase = ProducerPhase::Rejected {
                    reason: reason.clone(),
                };
                record.rejection_reason = Some(rejection_reason);
                Ok(())
            })
            .await?;
        Ok(self
            .operation
            .load()
            .await?
            .proof(IngressTerminalOutcome::Rejected))
    }

    async fn abandon(&self) -> Result<()> {
        self.operation
            .update(Some(self.owner), |record| {
                if record.phase == ProducerPhase::Reserved {
                    record.lease_expires_at = Utc::now();
                }
                Ok(())
            })
            .await
    }
}

impl NatsIngressOperation {
    async fn load(&self) -> Result<ProducerRecord> {
        let Some(entry) = self
            .store
            .bucket
            .entry(&self.key)
            .await
            .with_context(|| format!("read ingress producer claim `{}`", self.key))?
        else {
            return Err(anyhow!("ingress producer claim `{}` disappeared", self.key));
        };
        serde_json::from_slice(&entry.value)
            .with_context(|| format!("decode ingress producer claim `{}`", self.key))
    }

    async fn update(
        &self,
        expected_owner: Option<Uuid>,
        mutate: impl Fn(&mut ProducerRecord) -> Result<()>,
    ) -> Result<()> {
        for _ in 0..16 {
            let Some(entry) = self
                .store
                .bucket
                .entry(&self.key)
                .await
                .with_context(|| format!("read ingress producer claim `{}`", self.key))?
            else {
                return Err(anyhow!("ingress producer claim `{}` disappeared", self.key));
            };
            let mut record: ProducerRecord = serde_json::from_slice(&entry.value)
                .with_context(|| format!("decode ingress producer claim `{}`", self.key))?;
            if expected_owner.is_some_and(|owner| record.lease_owner != owner) {
                return Err(anyhow!("ingress producer claim lease changed owner"));
            }
            mutate(&mut record)?;
            let bytes = serde_json::to_vec(&record).context("encode ingress producer claim")?;
            if self
                .store
                .bucket
                .update(&self.key, bytes.into(), entry.revision)
                .await
                .is_ok()
            {
                return Ok(());
            }
        }
        Err(anyhow!("ingress producer claim changed too frequently"))
    }
}

impl ProducerRecord {
    fn effects(&self) -> IngressEffects {
        IngressEffects {
            signal_effect: self.signal_effect.clone(),
            event_results: self.event_results.clone(),
            relay_intents: self.intents.clone(),
        }
    }

    fn proof(&self, outcome: IngressTerminalOutcome) -> IngressOutcomeProof {
        IngressOutcomeProof {
            producer_digest: self.producer_key_sha256.clone(),
            payload_digest: self.payload_sha256.clone(),
            signal_id: Some(self.signal_id),
            event_id: self.event_id,
            rejection_reason: self.rejection_reason,
            outcome,
        }
    }
}

fn lease_deadline() -> DateTime<Utc> {
    let mut lease = CLAIM_LEASE;
    #[cfg(debug_assertions)]
    if let Ok(value) = std::env::var("TICKR_TEST_INGRESS_CLAIM_LEASE_MS") {
        if let Ok(milliseconds) = value.parse::<u64>() {
            lease = Duration::from_millis(milliseconds);
        }
    }
    Utc::now()
        + chrono::Duration::from_std(lease).expect("ingress claim lease fits chrono duration")
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producer_and_transport_keys_use_disjoint_namespaces() {
        let producer = format!("producer.{}", sha256_hex(b"42"));
        let delivery = "delivery.42";
        assert_ne!(producer, delivery);
        assert!(producer.starts_with("producer."));
        assert!(delivery.starts_with("delivery."));
    }

    #[test]
    fn relay_intents_round_trip_without_changing_envelope_bytes() {
        let intents = vec![
            RelayIntent::Signal(vec![1, 2, 3]),
            RelayIntent::WakeupSignal(vec![7, 8, 9]),
            RelayIntent::GateOutcome(vec![4, 5, 6]),
        ];
        let bytes = serde_json::to_vec(&intents).unwrap();
        let decoded: Vec<RelayIntent> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, intents);
    }

    fn legacy_record(phase: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "version": 1,
            "producer_key_sha256": "producer",
            "payload_sha256": "payload",
            "signal_id": Uuid::from_u128(1),
            "lease_owner": Uuid::from_u128(2),
            "lease_expires_at": "2026-08-24T00:00:00Z",
            "phase": phase,
            "signal_effect": [1, 2, 3],
            "event_results": [4, 5],
            "intents": [{"Signal": [6, 7]}]
        })
    }

    #[test]
    fn version_one_producer_phases_preserve_evidence_without_activity_identity() {
        let phases = [
            serde_json::json!("Reserved"),
            serde_json::json!("Ready"),
            serde_json::json!("Relayed"),
            serde_json::json!({"Rejected": {"reason": "permanent"}}),
        ];
        for phase in phases {
            let record: ProducerRecord = serde_json::from_value(legacy_record(phase)).unwrap();
            assert_eq!(record.version, 1);
            assert_eq!(record.signal_id, Uuid::from_u128(1));
            assert_eq!(record.event_id, None);
            assert_eq!(record.signal_effect, vec![1, 2, 3]);
            assert_eq!(record.event_results, vec![4, 5]);
            assert_eq!(record.intents, vec![RelayIntent::Signal(vec![6, 7])]);
            assert_eq!(record.rejection_reason, None);
        }
    }

    #[test]
    fn version_two_producer_record_round_trips_one_event_identity() {
        let event_id = Uuid::from_u128(3);
        let record = ProducerRecord {
            version: 2,
            producer_key_sha256: "producer".to_string(),
            payload_sha256: "payload".to_string(),
            signal_id: Uuid::from_u128(1),
            event_id: Some(event_id),
            rejection_reason: None,
            lease_owner: Uuid::from_u128(2),
            lease_expires_at: Utc::now(),
            phase: ProducerPhase::Ready,
            signal_effect: vec![1],
            event_results: vec![2],
            intents: vec![RelayIntent::Signal(vec![3])],
        };
        let decoded: ProducerRecord =
            serde_json::from_slice(&serde_json::to_vec(&record).unwrap()).unwrap();
        assert_eq!(decoded.version, 2);
        assert_eq!(decoded.event_id, Some(event_id));
        assert_eq!(decoded.signal_id, record.signal_id);
        assert_eq!(decoded.effects(), record.effects());
        assert_eq!(decoded.rejection_reason, None);
    }

    #[test]
    fn version_two_rejection_round_trips_closed_reason_in_terminal_proof() {
        let event_id = Uuid::from_u128(3);
        let record = ProducerRecord {
            version: 2,
            producer_key_sha256: "producer".to_string(),
            payload_sha256: "payload".to_string(),
            signal_id: Uuid::from_u128(1),
            event_id: Some(event_id),
            rejection_reason: Some(IngressRejectionReason::CaptureExtraction),
            lease_owner: Uuid::from_u128(2),
            lease_expires_at: Utc::now(),
            phase: ProducerPhase::Rejected {
                reason: "capture `payload` failed".to_string(),
            },
            signal_effect: vec![1],
            event_results: vec![2],
            intents: vec![RelayIntent::Signal(vec![3])],
        };
        let decoded: ProducerRecord =
            serde_json::from_slice(&serde_json::to_vec(&record).unwrap()).unwrap();
        let proof = decoded.proof(IngressTerminalOutcome::Rejected);
        assert_eq!(
            proof.activity_identity(),
            Some((event_id, record.signal_id))
        );
        assert_eq!(
            proof.rejection_reason(),
            Some(IngressRejectionReason::CaptureExtraction)
        );
    }
}
