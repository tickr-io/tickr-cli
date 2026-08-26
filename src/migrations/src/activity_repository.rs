//! Forward-only Activity Event and Signal ledger.
//!
//! HTTP Trigger writers commit Activity lineage with the existing capture archive
//! in one selected-backend transaction. Read APIs derive display codes outside
//! this repository; UUIDs remain the only stored identities and lookup keys.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row, SqlitePool};
use uuid::Uuid;

use crate::backend::{
    repository_sqlx_error, BackendPool, ReadOnlyRepositoryBundle, RepositoryError,
    RepositoryErrorKind, WriterRepositoryBundle,
};
use crate::encoding::{
    decode_json, decode_timestamp, decode_uuid, encode_json, encode_timestamp, encode_uuid,
};

#[derive(Debug, Clone)]
pub struct HttpActivityAcceptedInput {
    pub event_id: Uuid,
    pub signal_id: Uuid,
    pub received_at: DateTime<Utc>,
    pub workflow_id: Uuid,
    pub workflow_version: Option<i64>,
    pub trigger_name: Option<String>,
    pub idempotency_key: Option<String>,
    pub captures: Value,
}

#[derive(Debug, Clone)]
pub struct HttpActivityRejectedInput {
    pub event_id: Uuid,
    pub received_at: DateTime<Utc>,
    pub workflow_id: Uuid,
    pub trigger_name: Option<String>,
    pub idempotency_key: Option<String>,
    pub reason: &'static str,
}
#[derive(Debug, Clone)]
pub struct IngressActivityInput {
    pub event_id: Uuid,
    pub signal_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub transport: &'static str,
    pub variant: &'static str,
    pub workflow_id: Option<Uuid>,
    pub name: Option<String>,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone)]
pub struct StandaloneActivitySignalInput {
    pub signal_id: Uuid,
    pub minted_at: DateTime<Utc>,
    pub variant: &'static str,
    pub source_kind: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityEffectKind {
    Trigger,
    GateOutcome,
    Cancel,
    ReplayTrigger,
    ReplayResume,
}

impl ActivityEffectKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Trigger => "Trigger",
            Self::GateOutcome => "GateOutcome",
            Self::Cancel => "Cancel",
            Self::ReplayTrigger => "ReplayTrigger",
            Self::ReplayResume => "ReplayResume",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityEffectTargetKind {
    Workflow,
    WorkflowInstance,
    Edge,
    ByTag,
    ReplayRun,
}

impl ActivityEffectTargetKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "Workflow",
            Self::WorkflowInstance => "WorkflowInstance",
            Self::Edge => "Edge",
            Self::ByTag => "ByTag",
            Self::ReplayRun => "ReplayRun",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedActivityEffectInput {
    pub signal_id: Uuid,
    pub kind: ActivityEffectKind,
    pub target_kind: Option<ActivityEffectTargetKind>,
    pub target_id: Option<Uuid>,
    pub workflow_id: Option<Uuid>,
    pub workflow_instance_id: Option<Uuid>,
    pub edge_id: Option<Uuid>,
}

impl PlannedActivityEffectInput {
    fn effect_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.kind.as_str(),
            self.target_kind
                .map(ActivityEffectTargetKind::as_str)
                .unwrap_or(""),
            self.target_id.map(|id| id.to_string()).unwrap_or_default(),
            self.workflow_id
                .map(|id| id.to_string())
                .unwrap_or_default(),
            self.workflow_instance_id
                .map(|id| id.to_string())
                .unwrap_or_default(),
            self.edge_id.map(|id| id.to_string()).unwrap_or_default(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceAdmissionRejectionRecord {
    pub code: String,
    pub lease_deadline: Option<String>,
    pub tenant_lifecycle: Option<String>,
    pub workflow_version: Option<i64>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceAdmissionResult {
    Admitted { workflow_instance_id: Uuid },
    Rejected(InstanceAdmissionRejectionRecord),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityEventRecord {
    pub seq: i64,
    pub event_id: Uuid,
    pub received_at: DateTime<Utc>,
    pub transport: String,
    pub workflow_id: Option<Uuid>,
    pub trigger_name: Option<String>,
    pub idempotency_key: Option<String>,
    pub state: String,
    pub result: Option<String>,
    pub rejection_reason: Option<String>,
    pub payload_availability: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivitySignalRecord {
    pub seq: i64,
    pub signal_id: Uuid,
    pub event_id: Option<Uuid>,
    pub minted_at: DateTime<Utc>,
    pub variant: String,
    pub source_kind: String,
    pub state: String,
    pub result: Option<String>,
    pub expected_effect_count: Option<i64>,
    pub applied_effect_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityEffectRecord {
    pub signal_id: Uuid,
    pub kind: String,
    pub target_kind: Option<String>,
    pub target_id: Option<Uuid>,
    pub workflow_instance_id: Option<Uuid>,
    pub workflow_id: Option<Uuid>,
    pub edge_id: Option<Uuid>,
    pub server_event_id: Option<Uuid>,
    pub server_event_occurred_at: Option<DateTime<Utc>>,
    pub authoritative_evidence_count: Option<i64>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityPage<T> {
    pub items: Vec<T>,
    pub matching_count: i64,
    pub high_water: Option<i64>,
    pub history_started_at: DateTime<Utc>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActivityEventFilter {
    pub occurred_after: Option<DateTime<Utc>>,
    pub occurred_before: Option<DateTime<Utc>>,
    pub states: Vec<String>,
    pub results: Vec<String>,
    pub transports: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActivitySignalFilter {
    pub occurred_after: Option<DateTime<Utc>>,
    pub occurred_before: Option<DateTime<Utc>>,
    pub states: Vec<String>,
    pub results: Vec<String>,
    pub variants: Vec<String>,
    pub source_kinds: Vec<String>,
}

impl WriterRepositoryBundle {
    pub async fn record_http_activity_accepted(
        &self,
        input: &HttpActivityAcceptedInput,
    ) -> Result<(), RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => record_accepted_postgres(pool, input).await,
            BackendPool::Sqlite(pool) => record_accepted_sqlite(pool, input).await,
        }
    }

    pub async fn record_http_activity_rejected(
        &self,
        input: &HttpActivityRejectedInput,
    ) -> Result<(), RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => record_rejected_postgres(pool, input).await,
            BackendPool::Sqlite(pool) => record_rejected_sqlite(pool, input).await,
        }
    }
    pub async fn record_ingress_activity_received(
        &self,
        input: &IngressActivityInput,
    ) -> Result<(), RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => sqlx::query(
                "INSERT INTO activity_events \
                 (event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability) \
                 VALUES ($1, $2, $3, $4, $5, $6, 'Received', NULL, NULL, 'Unavailable') \
                 ON CONFLICT (event_id) DO NOTHING",
            )
            .bind(input.event_id)
            .bind(input.occurred_at)
            .bind(input.transport)
            .bind(input.workflow_id)
            .bind(&input.name)
            .bind(&input.idempotency_key)
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
            BackendPool::Sqlite(pool) => sqlx::query(
                "INSERT INTO activity_events \
                 (event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'Received', NULL, NULL, 'Unavailable') \
                 ON CONFLICT(event_id) DO NOTHING",
            )
            .bind(encode_uuid(input.event_id))
            .bind(encode_timestamp(input.occurred_at))
            .bind(input.transport)
            .bind(input.workflow_id.map(encode_uuid))
            .bind(&input.name)
            .bind(&input.idempotency_key)
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
        }
    }

    pub async fn mark_ingress_activity_translating(
        &self,
        event_id: Uuid,
    ) -> Result<(), RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => sqlx::query(
                "UPDATE activity_events SET state = 'Translating' \
                 WHERE event_id = $1 AND state = 'Received'",
            )
            .bind(event_id)
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
            BackendPool::Sqlite(pool) => sqlx::query(
                "UPDATE activity_events SET state = 'Translating' \
                 WHERE event_id = ?1 AND state = 'Received'",
            )
            .bind(encode_uuid(event_id))
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
        }
    }

    pub async fn settle_ingress_activity_translated(
        &self,
        input: &IngressActivityInput,
        planned_effects: &[PlannedActivityEffectInput],
    ) -> Result<(), RepositoryError> {
        validate_planned_effects(input.signal_id, planned_effects)?;
        match &self.pool {
            BackendPool::Postgres(pool) => {
                settle_ingress_translated_postgres(pool, input, planned_effects).await
            }
            BackendPool::Sqlite(pool) => {
                settle_ingress_translated_sqlite(pool, input, planned_effects).await
            }
        }
    }

    pub async fn settle_ingress_activity_rejected(
        &self,
        event_id: Uuid,
        reason: &str,
    ) -> Result<(), RepositoryError> {
        validate_rejection_reason(reason)?;
        match &self.pool {
            BackendPool::Postgres(pool) => sqlx::query(
                "UPDATE activity_events SET state = 'Settled', result = 'Rejected', \
                 rejection_reason = $2 WHERE event_id = $1 AND state <> 'Settled'",
            )
            .bind(event_id)
            .bind(reason)
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
            BackendPool::Sqlite(pool) => sqlx::query(
                "UPDATE activity_events SET state = 'Settled', result = 'Rejected', \
                 rejection_reason = ?2 WHERE event_id = ?1 AND state <> 'Settled'",
            )
            .bind(encode_uuid(event_id))
            .bind(reason)
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
        }
    }

    pub async fn record_standalone_activity_signal(
        &self,
        input: &StandaloneActivitySignalInput,
        planned_effects: &[PlannedActivityEffectInput],
    ) -> Result<(), RepositoryError> {
        validate_planned_effects(input.signal_id, planned_effects)?;
        match &self.pool {
            BackendPool::Postgres(pool) => {
                record_standalone_postgres(pool, input, planned_effects).await
            }
            BackendPool::Sqlite(pool) => {
                record_standalone_sqlite(pool, input, planned_effects).await
            }
        }
    }

    pub async fn settle_activity_signal_from_authoritative_count(
        &self,
        signal_id: Uuid,
        matched_count: i64,
    ) -> Result<bool, RepositoryError> {
        if matched_count < 0 {
            return Err(invalid_activity_input(
                "authoritative matched count cannot be negative",
            ));
        }
        match &self.pool {
            BackendPool::Postgres(pool) => {
                settle_authoritative_count_postgres(pool, signal_id, matched_count).await
            }
            BackendPool::Sqlite(pool) => {
                settle_authoritative_count_sqlite(pool, signal_id, matched_count).await
            }
        }
    }

    pub async fn settle_instance_admission(
        &self,
        signal_id: Uuid,
        result: &InstanceAdmissionResult,
    ) -> Result<bool, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                settle_instance_admission_postgres(pool, signal_id, result).await
            }
            BackendPool::Sqlite(pool) => {
                settle_instance_admission_sqlite(pool, signal_id, result).await
            }
        }
    }

    pub async fn instance_admission_result(
        &self,
        signal_id: Uuid,
    ) -> Result<Option<InstanceAdmissionResult>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                instance_admission_result_postgres(pool, signal_id).await
            }
            BackendPool::Sqlite(pool) => instance_admission_result_sqlite(pool, signal_id).await,
        }
    }
    pub async fn activity_event_for_signal(
        &self,
        signal_id: Uuid,
    ) -> Result<Option<Uuid>, RepositoryError> {
        activity_event_for_signal(&self.pool, signal_id).await
    }

    pub async fn mark_activity_signal_dispatching(
        &self,
        signal_id: Uuid,
    ) -> Result<bool, RepositoryError> {
        let rows = match &self.pool {
            BackendPool::Postgres(pool) => sqlx::query(
                "UPDATE activity_signals SET state = 'Dispatching' \
                 WHERE signal_id = $1 AND state = 'Minted'",
            )
            .bind(signal_id)
            .execute(pool)
            .await
            .map_err(repository_sqlx_error)?
            .rows_affected(),
            BackendPool::Sqlite(pool) => sqlx::query(
                "UPDATE activity_signals SET state = 'Dispatching' \
                 WHERE signal_id = ?1 AND state = 'Minted'",
            )
            .bind(encode_uuid(signal_id))
            .execute(pool)
            .await
            .map_err(repository_sqlx_error)?
            .rows_affected(),
        };
        Ok(rows == 1)
    }

    pub async fn record_activity_workflow_effect(
        &self,
        signal_id: Uuid,
        workflow_instance_id: Uuid,
        server_event_id: Option<Uuid>,
    ) -> Result<bool, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                correlate_activity_workflow_effect_postgres(
                    pool,
                    signal_id,
                    workflow_instance_id,
                    server_event_id,
                )
                .await
            }
            BackendPool::Sqlite(pool) => {
                correlate_activity_workflow_effect_sqlite(
                    pool,
                    signal_id,
                    workflow_instance_id,
                    server_event_id,
                )
                .await
            }
        }
    }
}

async fn settle_ingress_translated_postgres(
    pool: &PgPool,
    input: &IngressActivityInput,
    planned_effects: &[PlannedActivityEffectInput],
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query(
        "UPDATE activity_events SET state = 'Settled', result = 'Translated', rejection_reason = NULL \
         WHERE event_id = $1 AND state <> 'Settled'",
    )
    .bind(input.event_id)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let expected = i64::try_from(planned_effects.len())
        .map_err(|_| invalid_activity_input("planned effect count exceeds i64"))?;
    let inserted = sqlx::query(
        "INSERT INTO activity_signals \
         (signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count) \
         SELECT $1, $2, $3, $4, 'ExternalEvent', \
           CASE WHEN $5 = 0 THEN 'Settled' ELSE 'Minted' END, \
           CASE WHEN $5 = 0 THEN 'NoEffect' ELSE NULL END, $5, 0 \
         WHERE EXISTS (SELECT 1 FROM activity_events WHERE event_id = $2 AND result = 'Translated') \
         ON CONFLICT (signal_id) DO NOTHING",
    )
    .bind(input.signal_id)
    .bind(input.event_id)
    .bind(input.occurred_at)
    .bind(input.variant)
    .bind(expected)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected()
        == 1;
    if inserted {
        for effect in planned_effects {
            insert_planned_effect_postgres(&mut tx, effect, input.occurred_at).await?;
        }
        for effect in planned_effects {
            correlate_existing_event_postgres(&mut tx, effect).await?;
        }
        refresh_expected_effect_count_postgres(&mut tx, input.signal_id).await?;
    }
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn settle_ingress_translated_sqlite(
    pool: &SqlitePool,
    input: &IngressActivityInput,
    planned_effects: &[PlannedActivityEffectInput],
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query(
        "UPDATE activity_events SET state = 'Settled', result = 'Translated', rejection_reason = NULL \
         WHERE event_id = ?1 AND state <> 'Settled'",
    )
    .bind(encode_uuid(input.event_id))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let expected = i64::try_from(planned_effects.len())
        .map_err(|_| invalid_activity_input("planned effect count exceeds i64"))?;
    let inserted = sqlx::query(
        "INSERT INTO activity_signals \
         (signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count) \
         SELECT ?1, ?2, ?3, ?4, 'ExternalEvent', \
           CASE WHEN ?5 = 0 THEN 'Settled' ELSE 'Minted' END, \
           CASE WHEN ?5 = 0 THEN 'NoEffect' ELSE NULL END, ?5, 0 \
         WHERE EXISTS (SELECT 1 FROM activity_events WHERE event_id = ?2 AND result = 'Translated') \
         ON CONFLICT(signal_id) DO NOTHING",
    )
    .bind(encode_uuid(input.signal_id))
    .bind(encode_uuid(input.event_id))
    .bind(encode_timestamp(input.occurred_at))
    .bind(input.variant)
    .bind(expected)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected()
        == 1;
    if inserted {
        for effect in planned_effects {
            insert_planned_effect_sqlite(&mut tx, effect, input.occurred_at).await?;
        }
        for effect in planned_effects {
            correlate_existing_event_sqlite(&mut tx, effect).await?;
        }
        refresh_expected_effect_count_sqlite(&mut tx, input.signal_id).await?;
    }
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn record_standalone_postgres(
    pool: &PgPool,
    input: &StandaloneActivitySignalInput,
    planned_effects: &[PlannedActivityEffectInput],
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let expected = i64::try_from(planned_effects.len())
        .map_err(|_| invalid_activity_input("planned effect count exceeds i64"))?;
    let inserted = sqlx::query(
        "INSERT INTO activity_signals \
         (signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count) \
         VALUES ($1, NULL, $2, $3, $4, \
           CASE WHEN $5 = 0 THEN 'Settled' ELSE 'Minted' END, \
           CASE WHEN $5 = 0 THEN 'NoEffect' ELSE NULL END, $5, 0) \
         ON CONFLICT (signal_id) DO NOTHING",
    )
    .bind(input.signal_id)
    .bind(input.minted_at)
    .bind(input.variant)
    .bind(input.source_kind)
    .bind(expected)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected()
        == 1;
    if inserted {
        for effect in planned_effects {
            insert_planned_effect_postgres(&mut tx, effect, input.minted_at).await?;
        }
        for effect in planned_effects {
            correlate_existing_event_postgres(&mut tx, effect).await?;
        }
        refresh_expected_effect_count_postgres(&mut tx, input.signal_id).await?;
    }
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn record_standalone_sqlite(
    pool: &SqlitePool,
    input: &StandaloneActivitySignalInput,
    planned_effects: &[PlannedActivityEffectInput],
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let expected = i64::try_from(planned_effects.len())
        .map_err(|_| invalid_activity_input("planned effect count exceeds i64"))?;
    let inserted = sqlx::query(
        "INSERT INTO activity_signals \
         (signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count) \
         VALUES (?1, NULL, ?2, ?3, ?4, \
           CASE WHEN ?5 = 0 THEN 'Settled' ELSE 'Minted' END, \
           CASE WHEN ?5 = 0 THEN 'NoEffect' ELSE NULL END, ?5, 0) \
         ON CONFLICT(signal_id) DO NOTHING",
    )
    .bind(encode_uuid(input.signal_id))
    .bind(encode_timestamp(input.minted_at))
    .bind(input.variant)
    .bind(input.source_kind)
    .bind(expected)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected()
        == 1;
    if inserted {
        for effect in planned_effects {
            insert_planned_effect_sqlite(&mut tx, effect, input.minted_at).await?;
        }
        for effect in planned_effects {
            correlate_existing_event_sqlite(&mut tx, effect).await?;
        }
        refresh_expected_effect_count_sqlite(&mut tx, input.signal_id).await?;
    }
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn insert_planned_effect_postgres(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    effect: &PlannedActivityEffectInput,
    observed_at: DateTime<Utc>,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO activity_signal_effects \
         (signal_id, effect_key, kind, target_kind, target_id, workflow_id, workflow_instance_id, edge_id, \
          server_event_id, server_event_occurred_at, authoritative_evidence_count, observed_at) \
         SELECT $1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, NULL, $9 \
         WHERE EXISTS (SELECT 1 FROM activity_signals WHERE signal_id = $1) \
         ON CONFLICT (signal_id, effect_key) DO NOTHING",
    )
    .bind(effect.signal_id)
    .bind(effect.effect_key())
    .bind(effect.kind.as_str())
    .bind(effect.target_kind.map(ActivityEffectTargetKind::as_str))
    .bind(effect.target_id)
    .bind(effect.workflow_id)
    .bind(effect.workflow_instance_id)
    .bind(effect.edge_id)
    .bind(observed_at)
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn insert_planned_effect_sqlite(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    effect: &PlannedActivityEffectInput,
    observed_at: DateTime<Utc>,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO activity_signal_effects \
         (signal_id, effect_key, kind, target_kind, target_id, workflow_id, workflow_instance_id, edge_id, \
          server_event_id, server_event_occurred_at, authoritative_evidence_count, observed_at) \
         SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, NULL, NULL, ?9 \
         WHERE EXISTS (SELECT 1 FROM activity_signals WHERE signal_id = ?1) \
         ON CONFLICT(signal_id, effect_key) DO NOTHING",
    )
    .bind(encode_uuid(effect.signal_id))
    .bind(effect.effect_key())
    .bind(effect.kind.as_str())
    .bind(effect.target_kind.map(ActivityEffectTargetKind::as_str))
    .bind(effect.target_id.map(encode_uuid))
    .bind(effect.workflow_id.map(encode_uuid))
    .bind(effect.workflow_instance_id.map(encode_uuid))
    .bind(effect.edge_id.map(encode_uuid))
    .bind(encode_timestamp(observed_at))
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn correlate_existing_event_postgres(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    effect: &PlannedActivityEffectInput,
) -> Result<(), RepositoryError> {
    let event = match effect.kind {
        ActivityEffectKind::Trigger | ActivityEffectKind::ReplayTrigger => {
            sqlx::query(
                "SELECT id, ts, payload->'WorkflowInstanceCreated'->>'workflow_instance_id' AS workflow_instance_id \
                 FROM events WHERE event_type = 'WorkflowInstanceCreated' \
                   AND payload->'WorkflowInstanceCreated'->>'originating_signal_id' = $1::text \
                   AND (\
                     ($2::uuid IS NOT NULL AND payload->'WorkflowInstanceCreated'->>'workflow_instance_id' = $2::text) \
                     OR ($2::uuid IS NULL AND (\
                       $3::uuid IS NULL \
                       OR EXISTS (SELECT 1 FROM workflow_instances wi \
                                  WHERE wi.id::text = payload->'WorkflowInstanceCreated'->>'workflow_instance_id' \
                                    AND wi.workflow_id = $3) \
                       OR (SELECT COUNT(*) FROM activity_signal_effects e \
                           WHERE e.signal_id = $1 AND e.kind IN ('Trigger', 'ReplayTrigger')) = 1\
                     ))\
                   ) \
                   AND NOT EXISTS (SELECT 1 FROM activity_signal_effects e WHERE e.server_event_id = events.id) \
                 ORDER BY seq LIMIT 1",
            )
            .bind(effect.signal_id)
            .bind(effect.workflow_instance_id)
            .bind(effect.workflow_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(repository_sqlx_error)?
        }
        ActivityEffectKind::GateOutcome => {
            let (Some(workflow_instance_id), Some(edge_id)) =
                (effect.workflow_instance_id, effect.edge_id)
            else {
                return Ok(());
            };
            sqlx::query(
                "SELECT id, ts, payload->'GateOutcome'->>'workflow_instance_id' AS workflow_instance_id \
                 FROM events WHERE event_type = 'GateOutcome' \
                   AND payload->'GateOutcome'->>'signal_id' = $1::text \
                   AND payload->'GateOutcome'->>'workflow_instance_id' = $2::text \
                   AND payload->'GateOutcome'->>'edge_id' = $3::text \
                   AND NOT EXISTS (SELECT 1 FROM activity_signal_effects e WHERE e.server_event_id = events.id) \
                 ORDER BY seq LIMIT 1",
            )
            .bind(effect.signal_id)
            .bind(workflow_instance_id)
            .bind(edge_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(repository_sqlx_error)?
        }
        ActivityEffectKind::Cancel
        | ActivityEffectKind::ReplayResume => return Ok(()),
    };
    let Some(event) = event else {
        return Ok(());
    };
    let workflow_instance_id = event
        .try_get::<String, _>("workflow_instance_id")
        .ok()
        .and_then(|value| Uuid::parse_str(&value).ok());
    let Some(workflow_instance_id) = workflow_instance_id else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE activity_signal_effects SET workflow_instance_id = COALESCE(workflow_instance_id, $3), \
         server_event_id = $4, server_event_occurred_at = $5, authoritative_evidence_count = 1 \
         WHERE signal_id = $1 AND effect_key = $2 AND server_event_id IS NULL",
    )
    .bind(effect.signal_id)
    .bind(effect.effect_key())
    .bind(workflow_instance_id)
    .bind(event.try_get::<Uuid, _>("id").map_err(repository_sqlx_error)?)
    .bind(
        event
            .try_get::<DateTime<Utc>, _>("ts")
            .map_err(repository_sqlx_error)?,
    )
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn correlate_existing_event_sqlite(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    effect: &PlannedActivityEffectInput,
) -> Result<(), RepositoryError> {
    let signal_id = encode_uuid(effect.signal_id);
    let event = match effect.kind {
        ActivityEffectKind::Trigger | ActivityEffectKind::ReplayTrigger => {
            sqlx::query(
                "SELECT id, ts, json_extract(payload, '$.WorkflowInstanceCreated.workflow_instance_id') AS workflow_instance_id \
                 FROM events WHERE event_type = 'WorkflowInstanceCreated' \
                   AND json_extract(payload, '$.WorkflowInstanceCreated.originating_signal_id') = ?1 \
                   AND (\
                     (?2 IS NOT NULL AND json_extract(payload, '$.WorkflowInstanceCreated.workflow_instance_id') = ?2) \
                     OR (?2 IS NULL AND (\
                       ?3 IS NULL \
                       OR EXISTS (SELECT 1 FROM workflow_instances wi \
                                  WHERE wi.id = json_extract(payload, '$.WorkflowInstanceCreated.workflow_instance_id') \
                                    AND wi.workflow_id = ?3) \
                       OR (SELECT COUNT(*) FROM activity_signal_effects e \
                           WHERE e.signal_id = ?1 AND e.kind IN ('Trigger', 'ReplayTrigger')) = 1\
                     ))\
                   ) \
                   AND NOT EXISTS (SELECT 1 FROM activity_signal_effects e WHERE e.server_event_id = events.id) \
                 ORDER BY seq LIMIT 1",
            )
            .bind(&signal_id)
            .bind(effect.workflow_instance_id.map(encode_uuid))
            .bind(effect.workflow_id.map(encode_uuid))
            .fetch_optional(&mut **tx)
            .await
            .map_err(repository_sqlx_error)?
        }
        ActivityEffectKind::GateOutcome => {
            let (Some(workflow_instance_id), Some(edge_id)) =
                (effect.workflow_instance_id, effect.edge_id)
            else {
                return Ok(());
            };
            sqlx::query(
                "SELECT id, ts, json_extract(payload, '$.GateOutcome.workflow_instance_id') AS workflow_instance_id \
                 FROM events WHERE event_type = 'GateOutcome' \
                   AND json_extract(payload, '$.GateOutcome.signal_id') = ?1 \
                   AND json_extract(payload, '$.GateOutcome.workflow_instance_id') = ?2 \
                   AND json_extract(payload, '$.GateOutcome.edge_id') = ?3 \
                   AND NOT EXISTS (SELECT 1 FROM activity_signal_effects e WHERE e.server_event_id = events.id) \
                 ORDER BY seq LIMIT 1",
            )
            .bind(&signal_id)
            .bind(encode_uuid(workflow_instance_id))
            .bind(encode_uuid(edge_id))
            .fetch_optional(&mut **tx)
            .await
            .map_err(repository_sqlx_error)?
        }
        ActivityEffectKind::Cancel
        | ActivityEffectKind::ReplayResume => return Ok(()),
    };
    let Some(event) = event else {
        return Ok(());
    };
    let workflow_instance_id = event
        .try_get::<String, _>("workflow_instance_id")
        .ok()
        .and_then(|value| Uuid::parse_str(&value).ok());
    let Some(workflow_instance_id) = workflow_instance_id else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE activity_signal_effects SET workflow_instance_id = COALESCE(workflow_instance_id, ?3), \
         server_event_id = ?4, server_event_occurred_at = ?5, authoritative_evidence_count = 1 \
         WHERE signal_id = ?1 AND effect_key = ?2 AND server_event_id IS NULL",
    )
    .bind(signal_id)
    .bind(effect.effect_key())
    .bind(encode_uuid(workflow_instance_id))
    .bind(event.try_get::<String, _>("id").map_err(repository_sqlx_error)?)
    .bind(event.try_get::<i64, _>("ts").map_err(repository_sqlx_error)?)
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn refresh_expected_effect_count_postgres(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    signal_id: Uuid,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "UPDATE activity_signals s SET \
         expected_effect_count = planned.count, \
         applied_effect_count = planned.applied, \
         state = CASE \
           WHEN planned.count = 0 THEN 'Settled' \
           WHEN planned.count = planned.applied THEN 'Settled' \
           ELSE s.state END, \
         result = CASE \
           WHEN planned.count = 0 THEN 'NoEffect' \
           WHEN planned.count = planned.applied THEN 'Applied' \
           ELSE s.result END \
         FROM (SELECT COUNT(*) AS count, \
                      COUNT(*) FILTER (WHERE server_event_id IS NOT NULL OR authoritative_evidence_count > 0) AS applied \
               FROM activity_signal_effects WHERE signal_id = $1) planned \
         WHERE s.signal_id = $1",
    )
    .bind(signal_id)
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn refresh_expected_effect_count_sqlite(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    signal_id: Uuid,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "UPDATE activity_signals SET \
         expected_effect_count = (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1), \
         applied_effect_count = (SELECT COUNT(*) FROM activity_signal_effects \
                                 WHERE signal_id = ?1 AND (server_event_id IS NOT NULL OR authoritative_evidence_count > 0)), \
         state = CASE \
           WHEN (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1) = 0 THEN 'Settled' \
           WHEN (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1) = \
                (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1 \
                 AND (server_event_id IS NOT NULL OR authoritative_evidence_count > 0)) THEN 'Settled' \
           ELSE state END, \
         result = CASE \
           WHEN (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1) = 0 THEN 'NoEffect' \
           WHEN (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1) = \
                (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1 \
                 AND (server_event_id IS NOT NULL OR authoritative_evidence_count > 0)) THEN 'Applied' \
           ELSE result END \
         WHERE signal_id = ?1",
    )
    .bind(encode_uuid(signal_id))
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn settle_authoritative_count_postgres(
    pool: &PgPool,
    signal_id: Uuid,
    matched_count: i64,
) -> Result<bool, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let evidence_rows = sqlx::query(
        "UPDATE activity_signal_effects SET authoritative_evidence_count = $2 \
         WHERE signal_id = $1 AND kind = 'Cancel' AND target_kind = 'ByTag' \
           AND authoritative_evidence_count IS NULL AND server_event_id IS NULL",
    )
    .bind(signal_id)
    .bind(matched_count)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if evidence_rows == 1 {
        sqlx::query(
            "UPDATE activity_signals SET state = 'Settled', \
             result = CASE WHEN $2 = 0 THEN 'NoEffect' ELSE 'Applied' END, \
             applied_effect_count = CASE WHEN $2 = 0 THEN 0 ELSE 1 END \
             WHERE signal_id = $1 AND expected_effect_count = 1",
        )
        .bind(signal_id)
        .bind(matched_count)
        .execute(&mut *tx)
        .await
        .map_err(repository_sqlx_error)?;
    }
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(evidence_rows == 1)
}

async fn settle_authoritative_count_sqlite(
    pool: &SqlitePool,
    signal_id: Uuid,
    matched_count: i64,
) -> Result<bool, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let evidence_rows = sqlx::query(
        "UPDATE activity_signal_effects SET authoritative_evidence_count = ?2 \
         WHERE signal_id = ?1 AND kind = 'Cancel' AND target_kind = 'ByTag' \
           AND authoritative_evidence_count IS NULL AND server_event_id IS NULL",
    )
    .bind(encode_uuid(signal_id))
    .bind(matched_count)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if evidence_rows == 1 {
        sqlx::query(
            "UPDATE activity_signals SET state = 'Settled', \
             result = CASE WHEN ?2 = 0 THEN 'NoEffect' ELSE 'Applied' END, \
             applied_effect_count = CASE WHEN ?2 = 0 THEN 0 ELSE 1 END \
             WHERE signal_id = ?1 AND expected_effect_count = 1",
        )
        .bind(encode_uuid(signal_id))
        .bind(matched_count)
        .execute(&mut *tx)
        .await
        .map_err(repository_sqlx_error)?;
    }
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(evidence_rows == 1)
}

fn encode_instance_admission_rejection(rejection: &InstanceAdmissionRejectionRecord) -> Value {
    serde_json::json!({
        "code": rejection.code,
        "lease_deadline": rejection.lease_deadline,
        "tenant_lifecycle": rejection.tenant_lifecycle,
        "workflow_version": rejection.workflow_version,
        "limit": rejection.limit,
    })
}

fn decode_instance_admission_rejection(
    value: &Value,
) -> Result<InstanceAdmissionRejectionRecord, RepositoryError> {
    let object = value
        .as_object()
        .ok_or_else(|| corrupt("instance admission rejection is not an object"))?;
    let optional_string = |key: &str| -> Result<Option<String>, RepositoryError> {
        match object.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err(corrupt(format!(
                "instance admission rejection `{key}` is not a string"
            ))),
        }
    };
    let workflow_version = match object.get("workflow_version") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_i64()
                .ok_or_else(|| corrupt("instance admission workflow_version is not an integer"))?,
        ),
    };
    let limit = match object.get("limit") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            u32::try_from(
                value
                    .as_u64()
                    .ok_or_else(|| corrupt("instance admission limit is not an integer"))?,
            )
            .map_err(corrupt)?,
        ),
    };
    Ok(InstanceAdmissionRejectionRecord {
        code: object
            .get("code")
            .and_then(Value::as_str)
            .ok_or_else(|| corrupt("instance admission rejection carries no code"))?
            .to_owned(),
        lease_deadline: optional_string("lease_deadline")?,
        tenant_lifecycle: optional_string("tenant_lifecycle")?,
        workflow_version,
        limit,
    })
}

fn instance_admission_columns(
    result: &InstanceAdmissionResult,
) -> Result<(Option<Uuid>, Option<Value>, i64, &'static str, i64), RepositoryError> {
    match result {
        InstanceAdmissionResult::Admitted {
            workflow_instance_id,
        } => Ok((Some(*workflow_instance_id), None, 1, "Applied", 1)),
        InstanceAdmissionResult::Rejected(rejection) => Ok((
            None,
            Some(encode_instance_admission_rejection(rejection)),
            0,
            "Failed",
            0,
        )),
    }
}

async fn settle_instance_admission_postgres(
    pool: &PgPool,
    signal_id: Uuid,
    result: &InstanceAdmissionResult,
) -> Result<bool, RepositoryError> {
    let (workflow_instance_id, rejection, evidence_count, signal_result, applied_count) =
        instance_admission_columns(result)?;
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let rows = sqlx::query(
        "WITH candidate AS (\
           SELECT effect_key FROM activity_signal_effects \
           WHERE signal_id = $1 AND kind IN ('Trigger', 'ReplayTrigger') \
             AND authoritative_evidence_count IS NULL \
           ORDER BY effect_key LIMIT 1\
         ) \
         UPDATE activity_signal_effects effect SET \
           workflow_instance_id = COALESCE(effect.workflow_instance_id, $2), \
           instance_admission_rejection = $3, \
           authoritative_evidence_count = $4 \
         FROM candidate \
         WHERE effect.signal_id = $1 AND effect.effect_key = candidate.effect_key \
           AND (effect.workflow_instance_id IS NULL OR effect.workflow_instance_id = $2)",
    )
    .bind(signal_id)
    .bind(workflow_instance_id)
    .bind(rejection)
    .bind(evidence_count)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if rows == 1 {
        sqlx::query(
            "UPDATE activity_signals SET state = 'Settled', result = $2, applied_effect_count = $3 \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .bind(signal_result)
        .bind(applied_count)
        .execute(&mut *tx)
        .await
        .map_err(repository_sqlx_error)?;
    }
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(rows == 1)
}

async fn settle_instance_admission_sqlite(
    pool: &SqlitePool,
    signal_id: Uuid,
    result: &InstanceAdmissionResult,
) -> Result<bool, RepositoryError> {
    let (workflow_instance_id, rejection, evidence_count, signal_result, applied_count) =
        instance_admission_columns(result)?;
    let encoded_signal = encode_uuid(signal_id);
    let encoded_instance = workflow_instance_id.map(encode_uuid);
    let encoded_rejection = rejection.map(|value| encode_json(&value));
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let rows = sqlx::query(
        "UPDATE activity_signal_effects SET \
           workflow_instance_id = COALESCE(workflow_instance_id, ?2), \
           instance_admission_rejection = ?3, \
           authoritative_evidence_count = ?4 \
         WHERE signal_id = ?1 \
           AND effect_key = (SELECT effect_key FROM activity_signal_effects \
             WHERE signal_id = ?1 AND kind IN ('Trigger', 'ReplayTrigger') \
               AND authoritative_evidence_count IS NULL \
             ORDER BY effect_key LIMIT 1) \
           AND (workflow_instance_id IS NULL OR workflow_instance_id = ?2)",
    )
    .bind(&encoded_signal)
    .bind(encoded_instance)
    .bind(encoded_rejection)
    .bind(evidence_count)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if rows == 1 {
        sqlx::query(
            "UPDATE activity_signals SET state = 'Settled', result = ?2, applied_effect_count = ?3 \
             WHERE signal_id = ?1",
        )
        .bind(&encoded_signal)
        .bind(signal_result)
        .bind(applied_count)
        .execute(&mut *tx)
        .await
        .map_err(repository_sqlx_error)?;
    }
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(rows == 1)
}

fn decode_instance_admission_result(
    workflow_instance_id: Option<Uuid>,
    rejection: Option<Value>,
) -> Result<InstanceAdmissionResult, RepositoryError> {
    match (workflow_instance_id, rejection) {
        (Some(workflow_instance_id), None) => Ok(InstanceAdmissionResult::Admitted {
            workflow_instance_id,
        }),
        (None, Some(rejection)) => {
            decode_instance_admission_rejection(&rejection).map(InstanceAdmissionResult::Rejected)
        }
        _ => Err(corrupt("instance admission result has conflicting fields")),
    }
}

async fn instance_admission_result_postgres(
    pool: &PgPool,
    signal_id: Uuid,
) -> Result<Option<InstanceAdmissionResult>, RepositoryError> {
    let row: Option<(Option<Uuid>, Option<Value>)> = sqlx::query_as(
        "SELECT workflow_instance_id, instance_admission_rejection \
         FROM activity_signal_effects \
         WHERE signal_id = $1 AND kind IN ('Trigger', 'ReplayTrigger') \
           AND authoritative_evidence_count IS NOT NULL \
         ORDER BY effect_key LIMIT 1",
    )
    .bind(signal_id)
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?;
    row.map(|(workflow_instance_id, rejection)| {
        decode_instance_admission_result(workflow_instance_id, rejection)
    })
    .transpose()
}

async fn instance_admission_result_sqlite(
    pool: &SqlitePool,
    signal_id: Uuid,
) -> Result<Option<InstanceAdmissionResult>, RepositoryError> {
    let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT workflow_instance_id, instance_admission_rejection \
         FROM activity_signal_effects \
         WHERE signal_id = ?1 AND kind IN ('Trigger', 'ReplayTrigger') \
           AND authoritative_evidence_count IS NOT NULL \
         ORDER BY effect_key LIMIT 1",
    )
    .bind(encode_uuid(signal_id))
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?;
    row.map(|(workflow_instance_id, rejection)| {
        let workflow_instance_id = workflow_instance_id
            .map(|value| decode_uuid(&value).map_err(corrupt))
            .transpose()?;
        let rejection = rejection
            .map(|value| decode_json(&value).map_err(corrupt))
            .transpose()?;
        decode_instance_admission_result(workflow_instance_id, rejection)
    })
    .transpose()
}

async fn correlate_activity_workflow_effect_postgres(
    pool: &PgPool,
    signal_id: Uuid,
    workflow_instance_id: Uuid,
    server_event_id: Option<Uuid>,
) -> Result<bool, RepositoryError> {
    let rows = sqlx::query(
        "WITH authoritative_event AS (\
           SELECT id, ts FROM events WHERE id = $3 \
             AND event_type = 'WorkflowInstanceCreated' \
             AND payload->'WorkflowInstanceCreated'->>'originating_signal_id' = $1::text \
             AND payload->'WorkflowInstanceCreated'->>'workflow_instance_id' = $2::text \
           UNION ALL SELECT NULL::uuid, NULL::timestamptz WHERE $3::uuid IS NULL\
         ), candidate AS (\
           SELECT effect_key FROM activity_signal_effects e \
           WHERE signal_id = $1 AND kind IN ('Trigger', 'ReplayTrigger') \
             AND (\
               workflow_instance_id = $2 \
               OR (workflow_instance_id IS NULL AND (\
                 workflow_id = (SELECT workflow_id FROM workflow_instances WHERE id = $2 LIMIT 1) \
                 OR ((SELECT workflow_id FROM workflow_instances WHERE id = $2 LIMIT 1) IS NULL \
                   AND (SELECT COUNT(*) FROM activity_signal_effects unresolved \
                        WHERE unresolved.signal_id = $1 \
                          AND unresolved.kind IN ('Trigger', 'ReplayTrigger') \
                          AND unresolved.server_event_id IS NULL) = 1)\
               ))\
             ) \
             AND server_event_id IS NULL \
           ORDER BY (workflow_instance_id = $2) DESC, \
                    (workflow_id = (SELECT workflow_id FROM workflow_instances WHERE id = $2 LIMIT 1)) DESC, \
                    effect_key LIMIT 1\
         ) \
         UPDATE activity_signal_effects e SET workflow_instance_id = $2, \
           server_event_id = authoritative_event.id, \
           server_event_occurred_at = authoritative_event.ts, \
           authoritative_evidence_count = CASE WHEN authoritative_event.id IS NULL THEN e.authoritative_evidence_count ELSE 1 END \
         FROM candidate, authoritative_event \
         WHERE e.signal_id = $1 AND e.effect_key = candidate.effect_key",
    )
    .bind(signal_id)
    .bind(workflow_instance_id)
    .bind(server_event_id)
    .execute(pool)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    Ok(rows == 1)
}

async fn correlate_activity_workflow_effect_sqlite(
    pool: &SqlitePool,
    signal_id: Uuid,
    workflow_instance_id: Uuid,
    server_event_id: Option<Uuid>,
) -> Result<bool, RepositoryError> {
    let signal = encode_uuid(signal_id);
    let instance = encode_uuid(workflow_instance_id);
    let event = server_event_id.map(encode_uuid);
    let rows = sqlx::query(
        "UPDATE activity_signal_effects SET workflow_instance_id = ?2, \
           server_event_id = CASE WHEN ?3 IS NULL THEN server_event_id ELSE ?3 END, \
           server_event_occurred_at = CASE WHEN ?3 IS NULL THEN server_event_occurred_at ELSE (\
             SELECT ts FROM events WHERE id = ?3 AND event_type = 'WorkflowInstanceCreated' \
               AND json_extract(payload, '$.WorkflowInstanceCreated.originating_signal_id') = ?1 \
               AND json_extract(payload, '$.WorkflowInstanceCreated.workflow_instance_id') = ?2\
           ) END, \
           authoritative_evidence_count = CASE WHEN ?3 IS NULL THEN authoritative_evidence_count ELSE 1 END \
         WHERE signal_id = ?1 AND effect_key = (\
           SELECT effect_key FROM activity_signal_effects e \
           WHERE signal_id = ?1 AND kind IN ('Trigger', 'ReplayTrigger') \
             AND (\
               workflow_instance_id = ?2 \
               OR (workflow_instance_id IS NULL AND (\
                 workflow_id = (SELECT workflow_id FROM workflow_instances WHERE id = ?2 LIMIT 1) \
                 OR ((SELECT workflow_id FROM workflow_instances WHERE id = ?2 LIMIT 1) IS NULL \
                   AND (SELECT COUNT(*) FROM activity_signal_effects unresolved \
                        WHERE unresolved.signal_id = ?1 \
                          AND unresolved.kind IN ('Trigger', 'ReplayTrigger') \
                          AND unresolved.server_event_id IS NULL) = 1)\
               ))\
             ) \
             AND server_event_id IS NULL \
           ORDER BY (workflow_instance_id = ?2) DESC, \
                    (workflow_id = (SELECT workflow_id FROM workflow_instances WHERE id = ?2 LIMIT 1)) DESC, \
                    effect_key LIMIT 1\
         ) AND (?3 IS NULL OR EXISTS (\
           SELECT 1 FROM events WHERE id = ?3 AND event_type = 'WorkflowInstanceCreated' \
             AND json_extract(payload, '$.WorkflowInstanceCreated.originating_signal_id') = ?1 \
             AND json_extract(payload, '$.WorkflowInstanceCreated.workflow_instance_id') = ?2\
         ))",
    )
    .bind(signal)
    .bind(instance)
    .bind(event)
    .execute(pool)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    Ok(rows == 1)
}

fn validate_planned_effects(
    signal_id: Uuid,
    planned_effects: &[PlannedActivityEffectInput],
) -> Result<(), RepositoryError> {
    if planned_effects
        .iter()
        .any(|effect| effect.signal_id != signal_id)
    {
        return Err(invalid_activity_input(
            "planned effect signal id does not match Activity Signal",
        ));
    }
    Ok(())
}

fn validate_rejection_reason(reason: &str) -> Result<(), RepositoryError> {
    match reason {
        "WorkflowNotFound" | "InputValidation" | "CaptureExtraction" => Ok(()),
        _ => Err(invalid_activity_input("unknown ingress rejection reason")),
    }
}
impl ReadOnlyRepositoryBundle {
    pub async fn activity_history_started_at(&self) -> Result<DateTime<Utc>, RepositoryError> {
        history_started_at(&self.pool).await
    }

    pub async fn activity_event_for_signal(
        &self,
        signal_id: Uuid,
    ) -> Result<Option<Uuid>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                let value: Option<Option<Uuid>> = sqlx::query_scalar(
                    "SELECT event_id FROM activity_signals WHERE signal_id = $1",
                )
                .bind(signal_id)
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?;
                Ok(value.flatten())
            }
            BackendPool::Sqlite(pool) => {
                let value: Option<Option<String>> = sqlx::query_scalar(
                    "SELECT event_id FROM activity_signals WHERE signal_id = ?1",
                )
                .bind(encode_uuid(signal_id))
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?;
                value
                    .flatten()
                    .map(|id| decode_uuid(&id).map_err(corrupt))
                    .transpose()
            }
        }
    }

    pub async fn activity_event(
        &self,
        event_id: Uuid,
    ) -> Result<Option<ActivityEventRecord>, RepositoryError> {
        event_by_id(&self.pool, event_id).await
    }

    pub async fn activity_signal(
        &self,
        signal_id: Uuid,
    ) -> Result<Option<ActivitySignalRecord>, RepositoryError> {
        signal_by_id(&self.pool, signal_id).await
    }

    pub async fn activity_signals_for_event(
        &self,
        event_id: Uuid,
    ) -> Result<Vec<ActivitySignalRecord>, RepositoryError> {
        signals_for_event(&self.pool, event_id).await
    }

    pub async fn activity_effects(
        &self,
        signal_id: Uuid,
    ) -> Result<Vec<ActivityEffectRecord>, RepositoryError> {
        effects_for_signal(&self.pool, signal_id).await
    }

    pub async fn activity_events_page(
        &self,
        high_water: Option<i64>,
        before: Option<i64>,
        limit: i64,
    ) -> Result<ActivityPage<ActivityEventRecord>, RepositoryError> {
        self.activity_events_page_filtered(
            &ActivityEventFilter::default(),
            high_water,
            before,
            limit,
        )
        .await
    }

    pub async fn activity_events_page_filtered(
        &self,
        filter: &ActivityEventFilter,
        high_water: Option<i64>,
        before: Option<i64>,
        limit: i64,
    ) -> Result<ActivityPage<ActivityEventRecord>, RepositoryError> {
        events_page(&self.pool, filter, high_water, before, limit).await
    }

    pub async fn activity_signals_page(
        &self,
        high_water: Option<i64>,
        before: Option<i64>,
        limit: i64,
    ) -> Result<ActivityPage<ActivitySignalRecord>, RepositoryError> {
        self.activity_signals_page_filtered(
            &ActivitySignalFilter::default(),
            high_water,
            before,
            limit,
        )
        .await
    }

    pub async fn activity_signals_page_filtered(
        &self,
        filter: &ActivitySignalFilter,
        high_water: Option<i64>,
        before: Option<i64>,
        limit: i64,
    ) -> Result<ActivityPage<ActivitySignalRecord>, RepositoryError> {
        signals_page(&self.pool, filter, high_water, before, limit).await
    }

    pub async fn activity_external_events_for_server_events(
        &self,
        server_event_ids: &[Uuid],
    ) -> Result<Vec<(Uuid, Uuid)>, RepositoryError> {
        if server_event_ids.is_empty() {
            return Ok(Vec::new());
        }
        match &self.pool {
            BackendPool::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT e.server_event_id, s.event_id \
                     FROM activity_signal_effects e \
                     JOIN activity_signals s ON s.signal_id = e.signal_id \
                     WHERE e.server_event_id = ANY($1) AND s.event_id IS NOT NULL",
                )
                .bind(server_event_ids.to_vec())
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
                rows.into_iter()
                    .map(|row| {
                        Ok((
                            row.try_get("server_event_id")
                                .map_err(repository_sqlx_error)?,
                            row.try_get("event_id").map_err(repository_sqlx_error)?,
                        ))
                    })
                    .collect()
            }
            BackendPool::Sqlite(pool) => {
                let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                    "SELECT e.server_event_id, s.event_id \
                     FROM activity_signal_effects e \
                     JOIN activity_signals s ON s.signal_id = e.signal_id \
                     WHERE e.server_event_id IN (",
                );
                {
                    let mut separated = query.separated(", ");
                    for id in server_event_ids {
                        separated.push_bind(encode_uuid(*id));
                    }
                }
                query.push(") AND s.event_id IS NOT NULL");
                query
                    .build()
                    .fetch_all(pool)
                    .await
                    .map_err(repository_sqlx_error)?
                    .into_iter()
                    .map(|row| {
                        let server_event_id: String = row
                            .try_get("server_event_id")
                            .map_err(repository_sqlx_error)?;
                        let event_id: String =
                            row.try_get("event_id").map_err(repository_sqlx_error)?;
                        Ok((
                            decode_uuid(&server_event_id).map_err(corrupt)?,
                            decode_uuid(&event_id).map_err(corrupt)?,
                        ))
                    })
                    .collect()
            }
        }
    }
}

async fn record_accepted_postgres(
    pool: &PgPool,
    input: &HttpActivityAcceptedInput,
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query(
        "INSERT INTO activity_events \
         (event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability) \
         VALUES ($1, $2, 'Http', $3, $4, $5, 'Settled', 'Translated', NULL, 'Unavailable')",
    )
    .bind(input.event_id)
    .bind(input.received_at)
    .bind(input.workflow_id)
    .bind(&input.trigger_name)
    .bind(&input.idempotency_key)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    sqlx::query(
        "INSERT INTO activity_signals \
         (signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count) \
         VALUES ($1, $2, $3, 'Trigger', 'ExternalEvent', 'Minted', NULL, 1, 0)",
    )
    .bind(input.signal_id)
    .bind(input.event_id)
    .bind(input.received_at)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let planned_effect = PlannedActivityEffectInput {
        signal_id: input.signal_id,
        kind: ActivityEffectKind::Trigger,
        target_kind: Some(ActivityEffectTargetKind::Workflow),
        target_id: Some(input.workflow_id),
        workflow_id: Some(input.workflow_id),
        workflow_instance_id: None,
        edge_id: None,
    };
    insert_planned_effect_postgres(&mut tx, &planned_effect, input.received_at).await?;
    correlate_existing_event_postgres(&mut tx, &planned_effect).await?;
    refresh_expected_effect_count_postgres(&mut tx, input.signal_id).await?;
    sqlx::query(
        "INSERT INTO signal_captures \
         (signal_id, workflow_id, workflow_version, captures) VALUES ($1, $2, $3, $4)",
    )
    .bind(input.signal_id)
    .bind(input.workflow_id)
    .bind(input.workflow_version)
    .bind(&input.captures)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn record_accepted_sqlite(
    pool: &SqlitePool,
    input: &HttpActivityAcceptedInput,
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query(
        "INSERT INTO activity_events \
         (event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability) \
         VALUES (?1, ?2, 'Http', ?3, ?4, ?5, 'Settled', 'Translated', NULL, 'Unavailable')",
    )
    .bind(encode_uuid(input.event_id))
    .bind(encode_timestamp(input.received_at))
    .bind(encode_uuid(input.workflow_id))
    .bind(&input.trigger_name)
    .bind(&input.idempotency_key)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    sqlx::query(
        "INSERT INTO activity_signals \
         (signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count) \
         VALUES (?1, ?2, ?3, 'Trigger', 'ExternalEvent', 'Minted', NULL, 1, 0)",
    )
    .bind(encode_uuid(input.signal_id))
    .bind(encode_uuid(input.event_id))
    .bind(encode_timestamp(input.received_at))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let planned_effect = PlannedActivityEffectInput {
        signal_id: input.signal_id,
        kind: ActivityEffectKind::Trigger,
        target_kind: Some(ActivityEffectTargetKind::Workflow),
        target_id: Some(input.workflow_id),
        workflow_id: Some(input.workflow_id),
        workflow_instance_id: None,
        edge_id: None,
    };
    insert_planned_effect_sqlite(&mut tx, &planned_effect, input.received_at).await?;
    correlate_existing_event_sqlite(&mut tx, &planned_effect).await?;
    refresh_expected_effect_count_sqlite(&mut tx, input.signal_id).await?;
    sqlx::query(
        "INSERT INTO signal_captures \
         (signal_id, workflow_id, workflow_version, captures) VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(encode_uuid(input.signal_id))
    .bind(encode_uuid(input.workflow_id))
    .bind(input.workflow_version)
    .bind(encode_json(&input.captures))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn record_rejected_postgres(
    pool: &PgPool,
    input: &HttpActivityRejectedInput,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO activity_events \
         (event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability) \
         VALUES ($1, $2, 'Http', $3, $4, $5, 'Settled', 'Rejected', $6, 'Unavailable')",
    )
    .bind(input.event_id)
    .bind(input.received_at)
    .bind(input.workflow_id)
    .bind(&input.trigger_name)
    .bind(&input.idempotency_key)
    .bind(input.reason)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn record_rejected_sqlite(
    pool: &SqlitePool,
    input: &HttpActivityRejectedInput,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO activity_events \
         (event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability) \
         VALUES (?1, ?2, 'Http', ?3, ?4, ?5, 'Settled', 'Rejected', ?6, 'Unavailable')",
    )
    .bind(encode_uuid(input.event_id))
    .bind(encode_timestamp(input.received_at))
    .bind(encode_uuid(input.workflow_id))
    .bind(&input.trigger_name)
    .bind(&input.idempotency_key)
    .bind(input.reason)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn activity_event_for_signal(
    pool: &BackendPool,
    signal_id: Uuid,
) -> Result<Option<Uuid>, RepositoryError> {
    match pool {
        BackendPool::Postgres(pool) => {
            let value: Option<Option<Uuid>> =
                sqlx::query_scalar("SELECT event_id FROM activity_signals WHERE signal_id = $1")
                    .bind(signal_id)
                    .fetch_optional(pool)
                    .await
                    .map_err(repository_sqlx_error)?;
            Ok(value.flatten())
        }
        BackendPool::Sqlite(pool) => {
            let value: Option<Option<String>> =
                sqlx::query_scalar("SELECT event_id FROM activity_signals WHERE signal_id = ?1")
                    .bind(encode_uuid(signal_id))
                    .fetch_optional(pool)
                    .await
                    .map_err(repository_sqlx_error)?;
            value
                .flatten()
                .map(|id| decode_uuid(&id).map_err(corrupt))
                .transpose()
        }
    }
}

async fn history_started_at(pool: &BackendPool) -> Result<DateTime<Utc>, RepositoryError> {
    match pool {
        BackendPool::Postgres(pool) => sqlx::query_scalar(
            "SELECT started_at FROM activity_history_boundary WHERE singleton = 1",
        )
        .fetch_one(pool)
        .await
        .map_err(repository_sqlx_error),
        BackendPool::Sqlite(pool) => {
            let value: i64 = sqlx::query_scalar(
                "SELECT started_at FROM activity_history_boundary WHERE singleton = 1",
            )
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?;
            decode_timestamp(value).map_err(corrupt)
        }
    }
}

const EVENT_COLUMNS: &str = "seq, event_id, received_at, transport, workflow_id, trigger_name, idempotency_key, state, result, rejection_reason, payload_availability";
const SIGNAL_COLUMNS: &str = "seq, signal_id, event_id, minted_at, variant, source_kind, state, result, expected_effect_count, applied_effect_count";

async fn event_by_id(
    pool: &BackendPool,
    event_id: Uuid,
) -> Result<Option<ActivityEventRecord>, RepositoryError> {
    match pool {
        BackendPool::Postgres(pool) => {
            let sql = format!("SELECT {EVENT_COLUMNS} FROM activity_events WHERE event_id = $1");
            sqlx::query(&sql)
                .bind(event_id)
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?
                .map(decode_event_postgres)
                .transpose()
        }
        BackendPool::Sqlite(pool) => {
            let sql = format!("SELECT {EVENT_COLUMNS} FROM activity_events WHERE event_id = ?1");
            sqlx::query(&sql)
                .bind(encode_uuid(event_id))
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?
                .map(decode_event_sqlite)
                .transpose()
        }
    }
}

async fn signal_by_id(
    pool: &BackendPool,
    signal_id: Uuid,
) -> Result<Option<ActivitySignalRecord>, RepositoryError> {
    match pool {
        BackendPool::Postgres(pool) => {
            let sql = format!("SELECT {SIGNAL_COLUMNS} FROM activity_signals WHERE signal_id = $1");
            sqlx::query(&sql)
                .bind(signal_id)
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?
                .map(decode_signal_postgres)
                .transpose()
        }
        BackendPool::Sqlite(pool) => {
            let sql = format!("SELECT {SIGNAL_COLUMNS} FROM activity_signals WHERE signal_id = ?1");
            sqlx::query(&sql)
                .bind(encode_uuid(signal_id))
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?
                .map(decode_signal_sqlite)
                .transpose()
        }
    }
}

async fn signals_for_event(
    pool: &BackendPool,
    event_id: Uuid,
) -> Result<Vec<ActivitySignalRecord>, RepositoryError> {
    let rows = match pool {
        BackendPool::Postgres(pool) => {
            let sql = format!(
                "SELECT {SIGNAL_COLUMNS} FROM activity_signals WHERE event_id = $1 ORDER BY seq"
            );
            sqlx::query(&sql)
                .bind(event_id)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?
                .into_iter()
                .map(decode_signal_postgres)
                .collect::<Result<Vec<_>, _>>()?
        }
        BackendPool::Sqlite(pool) => {
            let sql = format!(
                "SELECT {SIGNAL_COLUMNS} FROM activity_signals WHERE event_id = ?1 ORDER BY seq"
            );
            sqlx::query(&sql)
                .bind(encode_uuid(event_id))
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?
                .into_iter()
                .map(decode_signal_sqlite)
                .collect::<Result<Vec<_>, _>>()?
        }
    };
    Ok(rows)
}

async fn effects_for_signal(
    pool: &BackendPool,
    signal_id: Uuid,
) -> Result<Vec<ActivityEffectRecord>, RepositoryError> {
    match pool {
        BackendPool::Postgres(pool) => sqlx::query(
            "SELECT signal_id, kind, target_kind, target_id, workflow_instance_id, workflow_id, edge_id, \
                    server_event_id, server_event_occurred_at, authoritative_evidence_count, observed_at \
             FROM activity_signal_effects WHERE signal_id = $1 ORDER BY effect_key",
        )
        .bind(signal_id)
        .fetch_all(pool)
        .await
        .map_err(repository_sqlx_error)?
        .into_iter()
        .map(|row| Ok(ActivityEffectRecord {
            signal_id: row.try_get("signal_id").map_err(repository_sqlx_error)?,
            kind: row.try_get("kind").map_err(repository_sqlx_error)?,
            target_kind: row.try_get("target_kind").map_err(repository_sqlx_error)?,
            target_id: row.try_get("target_id").map_err(repository_sqlx_error)?,
            workflow_instance_id: row.try_get("workflow_instance_id").map_err(repository_sqlx_error)?,
            workflow_id: row.try_get("workflow_id").map_err(repository_sqlx_error)?,
            edge_id: row.try_get("edge_id").map_err(repository_sqlx_error)?,
            server_event_id: row.try_get("server_event_id").map_err(repository_sqlx_error)?,
            server_event_occurred_at: row.try_get("server_event_occurred_at").map_err(repository_sqlx_error)?,
            authoritative_evidence_count: row.try_get("authoritative_evidence_count").map_err(repository_sqlx_error)?,
            observed_at: row.try_get("observed_at").map_err(repository_sqlx_error)?,
        }))
        .collect(),
        BackendPool::Sqlite(pool) => sqlx::query(
            "SELECT signal_id, kind, target_kind, target_id, workflow_instance_id, workflow_id, edge_id, \
                    server_event_id, server_event_occurred_at, authoritative_evidence_count, observed_at \
             FROM activity_signal_effects WHERE signal_id = ?1 ORDER BY effect_key",
        )
        .bind(encode_uuid(signal_id))
        .fetch_all(pool)
        .await
        .map_err(repository_sqlx_error)?
        .into_iter()
        .map(|row| Ok(ActivityEffectRecord {
            signal_id: decode_uuid(row.try_get::<String, _>("signal_id").map_err(repository_sqlx_error)?.as_str()).map_err(corrupt)?,
            kind: row.try_get("kind").map_err(repository_sqlx_error)?,
            target_kind: row.try_get("target_kind").map_err(repository_sqlx_error)?,
            target_id: row.try_get::<Option<String>, _>("target_id").map_err(repository_sqlx_error)?.map(|v| decode_uuid(&v).map_err(corrupt)).transpose()?,
            workflow_instance_id: row.try_get::<Option<String>, _>("workflow_instance_id").map_err(repository_sqlx_error)?.map(|v| decode_uuid(&v).map_err(corrupt)).transpose()?,
            workflow_id: row.try_get::<Option<String>, _>("workflow_id").map_err(repository_sqlx_error)?.map(|v| decode_uuid(&v).map_err(corrupt)).transpose()?,
            edge_id: row.try_get::<Option<String>, _>("edge_id").map_err(repository_sqlx_error)?.map(|v| decode_uuid(&v).map_err(corrupt)).transpose()?,
            server_event_id: row.try_get::<Option<String>, _>("server_event_id").map_err(repository_sqlx_error)?.map(|v| decode_uuid(&v).map_err(corrupt)).transpose()?,
            server_event_occurred_at: row.try_get::<Option<i64>, _>("server_event_occurred_at").map_err(repository_sqlx_error)?.map(|v| decode_timestamp(v).map_err(corrupt)).transpose()?,
            authoritative_evidence_count: row.try_get("authoritative_evidence_count").map_err(repository_sqlx_error)?,
            observed_at: decode_timestamp(row.try_get("observed_at").map_err(repository_sqlx_error)?).map_err(corrupt)?,
        }))
        .collect(),
    }
}

async fn events_page(
    pool: &BackendPool,
    filter: &ActivityEventFilter,
    high_water: Option<i64>,
    before: Option<i64>,
    limit: i64,
) -> Result<ActivityPage<ActivityEventRecord>, RepositoryError> {
    let history_started_at = history_started_at(pool).await?;
    let states = filter.states.clone();
    let results = filter.results.clone();
    let transports = filter.transports.clone();
    let sqlite_states = serde_json::to_string(&states).map_err(corrupt)?;
    let sqlite_results = serde_json::to_string(&results).map_err(corrupt)?;
    let sqlite_transports = serde_json::to_string(&transports).map_err(corrupt)?;
    let high_water = match high_water {
        Some(value) => Some(value),
        None => match pool {
            BackendPool::Postgres(pool) => sqlx::query_scalar(
                "SELECT MAX(seq) FROM activity_events WHERE \
                 ($1::timestamptz IS NULL OR received_at > $1) AND \
                 ($2::timestamptz IS NULL OR received_at < $2) AND \
                 (cardinality($3::text[]) = 0 OR state = ANY($3)) AND \
                 (cardinality($4::text[]) = 0 OR result = ANY($4)) AND \
                 (cardinality($5::text[]) = 0 OR transport = ANY($5))",
            )
            .bind(filter.occurred_after)
            .bind(filter.occurred_before)
            .bind(&states)
            .bind(&results)
            .bind(&transports)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?,
            BackendPool::Sqlite(pool) => sqlx::query_scalar(
                "SELECT MAX(seq) FROM activity_events WHERE \
                 (?1 IS NULL OR received_at > ?1) AND \
                 (?2 IS NULL OR received_at < ?2) AND \
                 (json_array_length(?3) = 0 OR state IN (SELECT value FROM json_each(?3))) AND \
                 (json_array_length(?4) = 0 OR result IN (SELECT value FROM json_each(?4))) AND \
                 (json_array_length(?5) = 0 OR transport IN (SELECT value FROM json_each(?5)))",
            )
            .bind(filter.occurred_after.map(encode_timestamp))
            .bind(filter.occurred_before.map(encode_timestamp))
            .bind(&sqlite_states)
            .bind(&sqlite_results)
            .bind(&sqlite_transports)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?,
        },
    };
    let Some(high_water_value) = high_water else {
        return Ok(ActivityPage {
            items: Vec::new(),
            matching_count: 0,
            high_water: None,
            history_started_at,
        });
    };
    let boundary = before.unwrap_or(i64::MAX);
    let (rows, matching_count) = match pool {
        BackendPool::Postgres(pool) => {
            let sql = format!(
                "SELECT {EVENT_COLUMNS} FROM activity_events WHERE \
                 ($1::timestamptz IS NULL OR received_at > $1) AND \
                 ($2::timestamptz IS NULL OR received_at < $2) AND \
                 (cardinality($3::text[]) = 0 OR state = ANY($3)) AND \
                 (cardinality($4::text[]) = 0 OR result = ANY($4)) AND \
                 (cardinality($5::text[]) = 0 OR transport = ANY($5)) AND \
                 seq <= $6 AND seq < $7 ORDER BY seq DESC LIMIT $8"
            );
            let rows = sqlx::query(&sql)
                .bind(filter.occurred_after)
                .bind(filter.occurred_before)
                .bind(&states)
                .bind(&results)
                .bind(&transports)
                .bind(high_water_value)
                .bind(boundary)
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
            let count = sqlx::query_scalar(
                "SELECT COUNT(*) FROM activity_events WHERE \
                 ($1::timestamptz IS NULL OR received_at > $1) AND \
                 ($2::timestamptz IS NULL OR received_at < $2) AND \
                 (cardinality($3::text[]) = 0 OR state = ANY($3)) AND \
                 (cardinality($4::text[]) = 0 OR result = ANY($4)) AND \
                 (cardinality($5::text[]) = 0 OR transport = ANY($5)) AND seq <= $6",
            )
            .bind(filter.occurred_after)
            .bind(filter.occurred_before)
            .bind(&states)
            .bind(&results)
            .bind(&transports)
            .bind(high_water_value)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?;
            (
                rows.into_iter()
                    .map(decode_event_postgres)
                    .collect::<Result<Vec<_>, _>>()?,
                count,
            )
        }
        BackendPool::Sqlite(pool) => {
            let sql = format!(
                "SELECT {EVENT_COLUMNS} FROM activity_events WHERE \
                 (?1 IS NULL OR received_at > ?1) AND \
                 (?2 IS NULL OR received_at < ?2) AND \
                 (json_array_length(?3) = 0 OR state IN (SELECT value FROM json_each(?3))) AND \
                 (json_array_length(?4) = 0 OR result IN (SELECT value FROM json_each(?4))) AND \
                 (json_array_length(?5) = 0 OR transport IN (SELECT value FROM json_each(?5))) AND \
                 seq <= ?6 AND seq < ?7 ORDER BY seq DESC LIMIT ?8"
            );
            let rows = sqlx::query(&sql)
                .bind(filter.occurred_after.map(encode_timestamp))
                .bind(filter.occurred_before.map(encode_timestamp))
                .bind(&sqlite_states)
                .bind(&sqlite_results)
                .bind(&sqlite_transports)
                .bind(high_water_value)
                .bind(boundary)
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
            let count = sqlx::query_scalar(
                "SELECT COUNT(*) FROM activity_events WHERE \
                 (?1 IS NULL OR received_at > ?1) AND \
                 (?2 IS NULL OR received_at < ?2) AND \
                 (json_array_length(?3) = 0 OR state IN (SELECT value FROM json_each(?3))) AND \
                 (json_array_length(?4) = 0 OR result IN (SELECT value FROM json_each(?4))) AND \
                 (json_array_length(?5) = 0 OR transport IN (SELECT value FROM json_each(?5))) AND seq <= ?6",
            )
            .bind(filter.occurred_after.map(encode_timestamp))
            .bind(filter.occurred_before.map(encode_timestamp))
            .bind(&sqlite_states)
            .bind(&sqlite_results)
            .bind(&sqlite_transports)
            .bind(high_water_value)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?;
            (
                rows.into_iter()
                    .map(decode_event_sqlite)
                    .collect::<Result<Vec<_>, _>>()?,
                count,
            )
        }
    };
    Ok(ActivityPage {
        items: rows,
        matching_count,
        high_water,
        history_started_at,
    })
}

async fn signals_page(
    pool: &BackendPool,
    filter: &ActivitySignalFilter,
    high_water: Option<i64>,
    before: Option<i64>,
    limit: i64,
) -> Result<ActivityPage<ActivitySignalRecord>, RepositoryError> {
    let history_started_at = history_started_at(pool).await?;
    let states = filter.states.clone();
    let results = filter.results.clone();
    let variants = filter.variants.clone();
    let source_kinds = filter.source_kinds.clone();
    let sqlite_states = serde_json::to_string(&states).map_err(corrupt)?;
    let sqlite_results = serde_json::to_string(&results).map_err(corrupt)?;
    let sqlite_variants = serde_json::to_string(&variants).map_err(corrupt)?;
    let sqlite_sources = serde_json::to_string(&source_kinds).map_err(corrupt)?;
    let high_water = match high_water {
        Some(value) => Some(value),
        None => match pool {
            BackendPool::Postgres(pool) => sqlx::query_scalar(
                "SELECT MAX(seq) FROM activity_signals WHERE \
                 ($1::timestamptz IS NULL OR minted_at > $1) AND \
                 ($2::timestamptz IS NULL OR minted_at < $2) AND \
                 (cardinality($3::text[]) = 0 OR state = ANY($3)) AND \
                 (cardinality($4::text[]) = 0 OR result = ANY($4)) AND \
                 (cardinality($5::text[]) = 0 OR variant = ANY($5)) AND \
                 (cardinality($6::text[]) = 0 OR source_kind = ANY($6))",
            )
            .bind(filter.occurred_after)
            .bind(filter.occurred_before)
            .bind(&states)
            .bind(&results)
            .bind(&variants)
            .bind(&source_kinds)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?,
            BackendPool::Sqlite(pool) => sqlx::query_scalar(
                "SELECT MAX(seq) FROM activity_signals WHERE \
                 (?1 IS NULL OR minted_at > ?1) AND (?2 IS NULL OR minted_at < ?2) AND \
                 (json_array_length(?3) = 0 OR state IN (SELECT value FROM json_each(?3))) AND \
                 (json_array_length(?4) = 0 OR result IN (SELECT value FROM json_each(?4))) AND \
                 (json_array_length(?5) = 0 OR variant IN (SELECT value FROM json_each(?5))) AND \
                 (json_array_length(?6) = 0 OR source_kind IN (SELECT value FROM json_each(?6)))",
            )
            .bind(filter.occurred_after.map(encode_timestamp))
            .bind(filter.occurred_before.map(encode_timestamp))
            .bind(&sqlite_states)
            .bind(&sqlite_results)
            .bind(&sqlite_variants)
            .bind(&sqlite_sources)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?,
        },
    };
    let Some(high_water_value) = high_water else {
        return Ok(ActivityPage {
            items: Vec::new(),
            matching_count: 0,
            high_water: None,
            history_started_at,
        });
    };
    let boundary = before.unwrap_or(i64::MAX);
    let (rows, matching_count) = match pool {
        BackendPool::Postgres(pool) => {
            let sql = format!(
                "SELECT {SIGNAL_COLUMNS} FROM activity_signals WHERE \
                 ($1::timestamptz IS NULL OR minted_at > $1) AND ($2::timestamptz IS NULL OR minted_at < $2) AND \
                 (cardinality($3::text[]) = 0 OR state = ANY($3)) AND \
                 (cardinality($4::text[]) = 0 OR result = ANY($4)) AND \
                 (cardinality($5::text[]) = 0 OR variant = ANY($5)) AND \
                 (cardinality($6::text[]) = 0 OR source_kind = ANY($6)) AND \
                 seq <= $7 AND seq < $8 ORDER BY seq DESC LIMIT $9"
            );
            let rows = sqlx::query(&sql)
                .bind(filter.occurred_after)
                .bind(filter.occurred_before)
                .bind(&states)
                .bind(&results)
                .bind(&variants)
                .bind(&source_kinds)
                .bind(high_water_value)
                .bind(boundary)
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
            let count = sqlx::query_scalar(
                "SELECT COUNT(*) FROM activity_signals WHERE \
                 ($1::timestamptz IS NULL OR minted_at > $1) AND ($2::timestamptz IS NULL OR minted_at < $2) AND \
                 (cardinality($3::text[]) = 0 OR state = ANY($3)) AND \
                 (cardinality($4::text[]) = 0 OR result = ANY($4)) AND \
                 (cardinality($5::text[]) = 0 OR variant = ANY($5)) AND \
                 (cardinality($6::text[]) = 0 OR source_kind = ANY($6)) AND seq <= $7",
            )
            .bind(filter.occurred_after)
            .bind(filter.occurred_before)
            .bind(&states)
            .bind(&results)
            .bind(&variants)
            .bind(&source_kinds)
            .bind(high_water_value)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?;
            (
                rows.into_iter()
                    .map(decode_signal_postgres)
                    .collect::<Result<Vec<_>, _>>()?,
                count,
            )
        }
        BackendPool::Sqlite(pool) => {
            let sql = format!(
                "SELECT {SIGNAL_COLUMNS} FROM activity_signals WHERE \
                 (?1 IS NULL OR minted_at > ?1) AND (?2 IS NULL OR minted_at < ?2) AND \
                 (json_array_length(?3) = 0 OR state IN (SELECT value FROM json_each(?3))) AND \
                 (json_array_length(?4) = 0 OR result IN (SELECT value FROM json_each(?4))) AND \
                 (json_array_length(?5) = 0 OR variant IN (SELECT value FROM json_each(?5))) AND \
                 (json_array_length(?6) = 0 OR source_kind IN (SELECT value FROM json_each(?6))) AND \
                 seq <= ?7 AND seq < ?8 ORDER BY seq DESC LIMIT ?9"
            );
            let rows = sqlx::query(&sql)
                .bind(filter.occurred_after.map(encode_timestamp))
                .bind(filter.occurred_before.map(encode_timestamp))
                .bind(&sqlite_states)
                .bind(&sqlite_results)
                .bind(&sqlite_variants)
                .bind(&sqlite_sources)
                .bind(high_water_value)
                .bind(boundary)
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
            let count = sqlx::query_scalar(
                "SELECT COUNT(*) FROM activity_signals WHERE \
                 (?1 IS NULL OR minted_at > ?1) AND (?2 IS NULL OR minted_at < ?2) AND \
                 (json_array_length(?3) = 0 OR state IN (SELECT value FROM json_each(?3))) AND \
                 (json_array_length(?4) = 0 OR result IN (SELECT value FROM json_each(?4))) AND \
                 (json_array_length(?5) = 0 OR variant IN (SELECT value FROM json_each(?5))) AND \
                 (json_array_length(?6) = 0 OR source_kind IN (SELECT value FROM json_each(?6))) AND seq <= ?7",
            )
            .bind(filter.occurred_after.map(encode_timestamp))
            .bind(filter.occurred_before.map(encode_timestamp))
            .bind(&sqlite_states)
            .bind(&sqlite_results)
            .bind(&sqlite_variants)
            .bind(&sqlite_sources)
            .bind(high_water_value)
            .fetch_one(pool)
            .await
            .map_err(repository_sqlx_error)?;
            (
                rows.into_iter()
                    .map(decode_signal_sqlite)
                    .collect::<Result<Vec<_>, _>>()?,
                count,
            )
        }
    };
    Ok(ActivityPage {
        items: rows,
        matching_count,
        high_water,
        history_started_at,
    })
}

fn decode_event_postgres(
    row: sqlx::postgres::PgRow,
) -> Result<ActivityEventRecord, RepositoryError> {
    Ok(ActivityEventRecord {
        seq: row.try_get("seq").map_err(repository_sqlx_error)?,
        event_id: row.try_get("event_id").map_err(repository_sqlx_error)?,
        received_at: row.try_get("received_at").map_err(repository_sqlx_error)?,
        transport: row.try_get("transport").map_err(repository_sqlx_error)?,
        workflow_id: row.try_get("workflow_id").map_err(repository_sqlx_error)?,
        trigger_name: row.try_get("trigger_name").map_err(repository_sqlx_error)?,
        idempotency_key: row
            .try_get("idempotency_key")
            .map_err(repository_sqlx_error)?,
        state: row.try_get("state").map_err(repository_sqlx_error)?,
        result: row.try_get("result").map_err(repository_sqlx_error)?,
        rejection_reason: row
            .try_get("rejection_reason")
            .map_err(repository_sqlx_error)?,
        payload_availability: row
            .try_get("payload_availability")
            .map_err(repository_sqlx_error)?,
    })
}

fn decode_event_sqlite(
    row: sqlx::sqlite::SqliteRow,
) -> Result<ActivityEventRecord, RepositoryError> {
    Ok(ActivityEventRecord {
        seq: row.try_get("seq").map_err(repository_sqlx_error)?,
        event_id: decode_uuid(
            &row.try_get::<String, _>("event_id")
                .map_err(repository_sqlx_error)?,
        )
        .map_err(corrupt)?,
        received_at: decode_timestamp(row.try_get("received_at").map_err(repository_sqlx_error)?)
            .map_err(corrupt)?,
        transport: row.try_get("transport").map_err(repository_sqlx_error)?,
        workflow_id: row
            .try_get::<Option<String>, _>("workflow_id")
            .map_err(repository_sqlx_error)?
            .map(|v| decode_uuid(&v).map_err(corrupt))
            .transpose()?,
        trigger_name: row.try_get("trigger_name").map_err(repository_sqlx_error)?,
        idempotency_key: row
            .try_get("idempotency_key")
            .map_err(repository_sqlx_error)?,
        state: row.try_get("state").map_err(repository_sqlx_error)?,
        result: row.try_get("result").map_err(repository_sqlx_error)?,
        rejection_reason: row
            .try_get("rejection_reason")
            .map_err(repository_sqlx_error)?,
        payload_availability: row
            .try_get("payload_availability")
            .map_err(repository_sqlx_error)?,
    })
}

fn decode_signal_postgres(
    row: sqlx::postgres::PgRow,
) -> Result<ActivitySignalRecord, RepositoryError> {
    Ok(ActivitySignalRecord {
        seq: row.try_get("seq").map_err(repository_sqlx_error)?,
        signal_id: row.try_get("signal_id").map_err(repository_sqlx_error)?,
        event_id: row.try_get("event_id").map_err(repository_sqlx_error)?,
        minted_at: row.try_get("minted_at").map_err(repository_sqlx_error)?,
        variant: row.try_get("variant").map_err(repository_sqlx_error)?,
        source_kind: row.try_get("source_kind").map_err(repository_sqlx_error)?,
        state: row.try_get("state").map_err(repository_sqlx_error)?,
        result: row.try_get("result").map_err(repository_sqlx_error)?,
        expected_effect_count: row
            .try_get("expected_effect_count")
            .map_err(repository_sqlx_error)?,
        applied_effect_count: row
            .try_get("applied_effect_count")
            .map_err(repository_sqlx_error)?,
    })
}

fn decode_signal_sqlite(
    row: sqlx::sqlite::SqliteRow,
) -> Result<ActivitySignalRecord, RepositoryError> {
    Ok(ActivitySignalRecord {
        seq: row.try_get("seq").map_err(repository_sqlx_error)?,
        signal_id: decode_uuid(
            &row.try_get::<String, _>("signal_id")
                .map_err(repository_sqlx_error)?,
        )
        .map_err(corrupt)?,
        event_id: row
            .try_get::<Option<String>, _>("event_id")
            .map_err(repository_sqlx_error)?
            .map(|v| decode_uuid(&v).map_err(corrupt))
            .transpose()?,
        minted_at: decode_timestamp(row.try_get("minted_at").map_err(repository_sqlx_error)?)
            .map_err(corrupt)?,
        variant: row.try_get("variant").map_err(repository_sqlx_error)?,
        source_kind: row.try_get("source_kind").map_err(repository_sqlx_error)?,
        state: row.try_get("state").map_err(repository_sqlx_error)?,
        result: row.try_get("result").map_err(repository_sqlx_error)?,
        expected_effect_count: row
            .try_get("expected_effect_count")
            .map_err(repository_sqlx_error)?,
        applied_effect_count: row
            .try_get("applied_effect_count")
            .map_err(repository_sqlx_error)?,
    })
}

#[derive(Debug, thiserror::Error)]
#[error("invalid Activity persistence input: {0}")]
struct InvalidActivityInput(&'static str);

fn invalid_activity_input(message: &'static str) -> RepositoryError {
    RepositoryError::new(
        RepositoryErrorKind::ConstraintConflict,
        InvalidActivityInput(message),
    )
}

#[derive(Debug, thiserror::Error)]
#[error("corrupt stored Activity value: {0}")]
struct CorruptActivity(String);

fn corrupt(source: impl std::fmt::Display) -> RepositoryError {
    RepositoryError::new(
        RepositoryErrorKind::CorruptStoredValue,
        CorruptActivity(source.to_string()),
    )
}

#[cfg(test)]
mod tests {
    use sqlx::postgres::PgPoolOptions;
    use sqlx::sqlite::SqlitePoolOptions;
    use testcontainers_modules::postgres::Postgres;
    use testcontainers_modules::testcontainers::{runners::AsyncRunner, ImageExt};

    use super::*;
    use crate::{apply_sqlite, apply_target, sqlite_writer_options, MigrationTarget};

    async fn sqlite_repositories() -> (
        tempfile::TempDir,
        WriterRepositoryBundle,
        ReadOnlyRepositoryBundle,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}",
            directory.path().join("activity.db").display()
        );
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        (
            directory,
            WriterRepositoryBundle {
                pool: BackendPool::Sqlite(pool.clone()),
            },
            ReadOnlyRepositoryBundle {
                pool: BackendPool::Sqlite(pool),
            },
        )
    }

    fn accepted(event_id: Uuid, signal_id: Uuid, workflow_id: Uuid) -> HttpActivityAcceptedInput {
        HttpActivityAcceptedInput {
            event_id,
            signal_id,
            received_at: Utc::now(),
            workflow_id,
            workflow_version: Some(1),
            trigger_name: Some("nightly import".to_string()),
            idempotency_key: Some("activity-law".to_string()),
            captures: serde_json::json!([]),
        }
    }

    #[tokio::test]
    async fn sqlite_activity_transaction_and_reads_preserve_http_lineage() {
        let (_directory, writer, reader) = sqlite_repositories().await;
        let event_id = Uuid::new_v4();
        let signal_id = Uuid::new_v4();
        let workflow_id = Uuid::new_v4();
        let workflow_instance_id = Uuid::new_v4();

        writer
            .record_http_activity_accepted(&accepted(event_id, signal_id, workflow_id))
            .await
            .unwrap();
        assert!(writer
            .mark_activity_signal_dispatching(signal_id)
            .await
            .unwrap());
        assert!(writer
            .record_activity_workflow_effect(signal_id, workflow_instance_id, None)
            .await
            .unwrap());

        let events = reader.activity_events_page(None, None, 200).await.unwrap();
        assert_eq!(events.matching_count, 1);
        assert_eq!(events.items[0].event_id, event_id);
        assert_eq!(events.items[0].result.as_deref(), Some("Translated"));
        assert_eq!(events.items[0].payload_availability, "Unavailable");

        let signals = reader.activity_signals_page(None, None, 200).await.unwrap();
        assert_eq!(signals.matching_count, 1);
        assert_eq!(signals.items[0].state, "Dispatching");
        assert_eq!(signals.items[0].result, None);
        assert_eq!(signals.items[0].expected_effect_count, Some(1));
        assert_eq!(signals.items[0].applied_effect_count, 0);
        assert_eq!(
            reader.activity_event_for_signal(signal_id).await.unwrap(),
            Some(event_id)
        );
        let effects = reader.activity_effects(signal_id).await.unwrap();
        assert_eq!(effects[0].workflow_instance_id, Some(workflow_instance_id));
        assert_eq!(effects[0].workflow_id, Some(workflow_id));
        assert!(events.history_started_at <= Utc::now());
    }

    #[tokio::test]
    async fn sqlite_capture_statement_failure_rolls_back_complete_activity_set() {
        let (_directory, writer, reader) = sqlite_repositories().await;
        let event_id = Uuid::new_v4();
        let signal_id = Uuid::new_v4();
        let workflow_id = Uuid::new_v4();
        let BackendPool::Sqlite(pool) = &writer.pool else {
            unreachable!()
        };
        sqlx::query(
            "INSERT INTO signal_captures (signal_id, workflow_id, workflow_version, captures) \
             VALUES (?1, ?2, 1, '[]')",
        )
        .bind(encode_uuid(signal_id))
        .bind(encode_uuid(workflow_id))
        .execute(pool)
        .await
        .unwrap();

        assert!(writer
            .record_http_activity_accepted(&accepted(event_id, signal_id, workflow_id))
            .await
            .is_err());
        assert!(reader.activity_event(event_id).await.unwrap().is_none());
        assert!(reader.activity_signal(signal_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sqlite_activity_pages_are_newest_first_and_hold_the_snapshot_high_water() {
        let (_directory, writer, reader) = sqlite_repositories().await;
        let workflow_id = Uuid::new_v4();
        let mut oldest_event_id = None;
        for index in 0..201 {
            let event_id = Uuid::new_v4();
            if index == 0 {
                oldest_event_id = Some(event_id);
            }
            writer
                .record_http_activity_accepted(&accepted(event_id, Uuid::new_v4(), workflow_id))
                .await
                .unwrap();
        }

        let first = reader.activity_events_page(None, None, 200).await.unwrap();
        assert_eq!(first.matching_count, 201);
        assert_eq!(first.items.len(), 200);
        assert!(first.items.windows(2).all(|rows| rows[0].seq > rows[1].seq));
        let boundary = first.items.last().unwrap().seq;

        let newer_event_id = Uuid::new_v4();
        writer
            .record_http_activity_accepted(&accepted(newer_event_id, Uuid::new_v4(), workflow_id))
            .await
            .unwrap();
        let second = reader
            .activity_events_page(first.high_water, Some(boundary), 200)
            .await
            .unwrap();
        assert_eq!(second.matching_count, 201);
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].event_id, oldest_event_id.unwrap());
        assert_ne!(second.items[0].event_id, newer_event_id);

        let signals = reader.activity_signals_page(None, None, 200).await.unwrap();
        assert_eq!(signals.matching_count, 202);
        assert_eq!(signals.items.len(), 200);
        assert!(signals
            .items
            .windows(2)
            .all(|rows| rows[0].seq > rows[1].seq));
    }

    #[tokio::test]
    async fn sqlite_rejection_has_no_child_signal() {
        let (_directory, writer, reader) = sqlite_repositories().await;
        let event_id = Uuid::new_v4();
        writer
            .record_http_activity_rejected(&HttpActivityRejectedInput {
                event_id,
                received_at: Utc::now(),
                workflow_id: Uuid::new_v4(),
                trigger_name: None,
                idempotency_key: None,
                reason: "WorkflowNotFound",
            })
            .await
            .unwrap();
        let event = reader.activity_event(event_id).await.unwrap().unwrap();
        assert_eq!(event.result.as_deref(), Some("Rejected"));
        assert_eq!(event.rejection_reason.as_deref(), Some("WorkflowNotFound"));
        assert!(reader
            .activity_signals_for_event(event_id)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn postgres_activity_transaction_and_reads_match_sqlite() {
        let container = match Postgres::default()
            .with_env_var("POSTGRES_HOST_AUTH_METHOD", "trust")
            .start()
            .await
        {
            Ok(container) => container,
            Err(error) => {
                eprintln!("skipping: testcontainers Postgres unavailable: {error}");
                return;
            }
        };
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let url = format!("postgres://postgres@127.0.0.1:{port}/postgres");
        let pool = PgPoolOptions::new().connect(&url).await.unwrap();
        apply_target(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        let writer = WriterRepositoryBundle {
            pool: BackendPool::Postgres(pool.clone()),
        };
        let reader = ReadOnlyRepositoryBundle {
            pool: BackendPool::Postgres(pool),
        };
        let event_id = Uuid::new_v4();
        let signal_id = Uuid::new_v4();
        let workflow_id = Uuid::new_v4();
        let workflow_instance_id = Uuid::new_v4();

        writer
            .record_http_activity_accepted(&accepted(event_id, signal_id, workflow_id))
            .await
            .unwrap();
        assert!(writer
            .mark_activity_signal_dispatching(signal_id)
            .await
            .unwrap());
        assert!(writer
            .record_activity_workflow_effect(signal_id, workflow_instance_id, None)
            .await
            .unwrap());

        let event = reader.activity_event(event_id).await.unwrap().unwrap();
        assert_eq!(event.result.as_deref(), Some("Translated"));
        assert_eq!(event.payload_availability, "Unavailable");
        let signal = reader.activity_signal(signal_id).await.unwrap().unwrap();
        assert_eq!(signal.state, "Dispatching");
        assert_eq!(signal.result, None);
        assert_eq!(signal.expected_effect_count, Some(1));
        assert_eq!(signal.applied_effect_count, 0);
        let effects = reader.activity_effects(signal_id).await.unwrap();
        assert_eq!(effects.len(), 1);
        assert_eq!(effects[0].workflow_instance_id, Some(workflow_instance_id));
        assert_eq!(effects[0].workflow_id, Some(workflow_id));

        let failed_event_id = Uuid::new_v4();
        let failed_signal_id = Uuid::new_v4();
        let BackendPool::Postgres(pool) = &writer.pool else {
            unreachable!()
        };
        sqlx::query(
            "INSERT INTO signal_captures \
             (signal_id, workflow_id, workflow_version, captures) \
             VALUES ($1, $2, 1, '[]'::jsonb)",
        )
        .bind(failed_signal_id)
        .bind(workflow_id)
        .execute(pool)
        .await
        .unwrap();
        assert!(writer
            .record_http_activity_accepted(&accepted(
                failed_event_id,
                failed_signal_id,
                workflow_id,
            ))
            .await
            .is_err());
        assert!(reader
            .activity_event(failed_event_id)
            .await
            .unwrap()
            .is_none());
        assert!(reader
            .activity_signal(failed_signal_id)
            .await
            .unwrap()
            .is_none());
    }
}
