//! Durable, tenant-scoped operator quarantine for Compaction deliveries.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, SqlitePool};
use std::error::Error;
use uuid::Uuid;

use crate::backend::{
    repository_sqlx_error, BackendPool, ReadOnlyRepositoryBundle, RepositoryError,
    RepositoryErrorKind, WriterRepositoryBundle,
};
use crate::encoding::{decode_timestamp, decode_uuid, encode_timestamp, encode_uuid};
use tickr_proto::{coord::log_stream::content_digest, TenantId};

const QUARANTINE_NAMESPACE: Uuid = Uuid::from_u128(0x6e5ec7a0_50b8_5a61_9fe5_82be093786ab);
pub const MAX_COMPACTION_QUARANTINE_LIST: u32 = 100;

pub struct QuarantineCompactionInput<'a> {
    pub tenant_id: TenantId,
    pub workflow_instance_id: Option<Uuid>,
    pub payload: &'a [u8],
    pub source: &'a str,
    pub source_reference: &'a str,
    pub failure_class: &'a str,
    pub reason: &'a str,
    pub attempts: u64,
    pub now: DateTime<Utc>,
}

pub struct RecordCompactionFailureInput<'a> {
    pub tenant_id: TenantId,
    pub workflow_instance_id: Option<Uuid>,
    pub payload_digest: &'a str,
    pub source: &'a str,
    pub source_reference: &'a str,
    pub failure_class: &'a str,
    pub reason: &'a str,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionFailureObservation {
    pub attempts: u64,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub error_fingerprint: String,
    pub should_log: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionQuarantineState {
    Quarantined,
    RedrivePending,
    Redriving,
    Recovered,
    RedriveFailed,
}

impl CompactionQuarantineState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quarantined => "quarantined",
            Self::RedrivePending => "redrive-pending",
            Self::Redriving => "redriving",
            Self::Recovered => "recovered",
            Self::RedriveFailed => "redrive-failed",
        }
    }

    fn decode(value: &str) -> Result<Self, RepositoryError> {
        match value {
            "quarantined" => Ok(Self::Quarantined),
            "redrive-pending" => Ok(Self::RedrivePending),
            "redriving" => Ok(Self::Redriving),
            "recovered" => Ok(Self::Recovered),
            "redrive-failed" => Ok(Self::RedriveFailed),
            other => Err(corrupt_value(QuarantineCorrupt(format!(
                "unknown Compaction quarantine state {other}"
            )))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionQuarantineRecord {
    pub id: Uuid,
    pub tenant_id: TenantId,
    pub workflow_instance_id: Option<Uuid>,
    pub payload_digest: String,
    pub payload: Vec<u8>,
    pub source: String,
    pub source_reference: String,
    pub failure_class: String,
    pub error_fingerprint: String,
    pub reason: String,
    pub attempts: u64,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub state: CompactionQuarantineState,
    pub redrive_key: Option<String>,
    pub redrive_id: Option<Uuid>,
    pub redrive_requested_at: Option<DateTime<Utc>>,
    pub redrive_started_at: Option<DateTime<Utc>>,
    pub redrive_completed_at: Option<DateTime<Utc>>,
    pub redrive_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionQuarantineHistory {
    pub id: Uuid,
    pub quarantine_id: Uuid,
    pub tenant_id: TenantId,
    pub state: CompactionQuarantineState,
    pub redrive_id: Option<Uuid>,
    pub idempotency_key: Option<String>,
    pub failure_class: String,
    pub error_fingerprint: String,
    pub reason: String,
    pub attempts: u64,
    pub occurred_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionQuarantinePage {
    pub records: Vec<CompactionQuarantineRecord>,
    pub next_cursor: Option<Uuid>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactionRedriveRequestOutcome {
    Requested(CompactionQuarantineRecord),
    Idempotent(CompactionQuarantineRecord),
    NotFound,
    Conflict,
}

#[derive(Debug, thiserror::Error)]
#[error("corrupt Compaction quarantine: {0}")]
struct QuarantineCorrupt(String);

impl WriterRepositoryBundle {
    pub async fn record_compaction_failure(
        &self,
        input: RecordCompactionFailureInput<'_>,
    ) -> Result<CompactionFailureObservation, RepositoryError> {
        let fingerprint =
            content_digest(format!("{}\0{}", input.failure_class, input.reason).as_bytes());
        let previous = match &self.pool {
            BackendPool::Postgres(pool) => sqlx::query_as::<_, (i64, DateTime<Utc>, String)>(
                "SELECT attempts, first_seen_at, error_fingerprint FROM compaction_drain_failures \
                 WHERE tenant_id = $1 AND payload_digest = $2 AND source = $3 AND source_reference = $4",
            )
            .bind(input.tenant_id.as_uuid())
            .bind(input.payload_digest)
            .bind(input.source)
            .bind(input.source_reference)
            .fetch_optional(pool)
            .await
            .map_err(repository_sqlx_error)?
            .map(|(attempts, first_seen_at, fingerprint)| {
                Ok((
                    u64::try_from(attempts).map_err(corrupt_value)?,
                    first_seen_at,
                    fingerprint,
                ))
            })
            .transpose()?,
            BackendPool::Sqlite(pool) => sqlx::query_as::<_, (i64, i64, String)>(
                "SELECT attempts, first_seen_at, error_fingerprint FROM compaction_drain_failures \
                 WHERE tenant_id = ?1 AND payload_digest = ?2 AND source = ?3 AND source_reference = ?4",
            )
            .bind(encode_uuid(input.tenant_id.as_uuid()))
            .bind(input.payload_digest)
            .bind(input.source)
            .bind(input.source_reference)
            .fetch_optional(pool)
            .await
            .map_err(repository_sqlx_error)?
            .map(|(attempts, first_seen_at, fingerprint)| {
                Ok((
                    u64::try_from(attempts).map_err(corrupt_value)?,
                    decode_timestamp(first_seen_at).map_err(corrupt_value)?,
                    fingerprint,
                ))
            })
            .transpose()?,
        };
        let attempts = previous
            .as_ref()
            .map_or(1, |(attempts, _, _)| attempts.saturating_add(1));
        let first_seen_at = previous
            .as_ref()
            .map_or(input.now, |(_, first_seen_at, _)| *first_seen_at);
        let fingerprint_changed = previous
            .as_ref()
            .is_some_and(|(_, _, previous)| previous != &fingerprint);
        let bounded_reason = input.reason.chars().take(2_048).collect::<String>();
        match &self.pool {
            BackendPool::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO compaction_drain_failures \
                     (tenant_id, workflow_instance_id, payload_digest, source, source_reference, \
                      failure_class, error_fingerprint, reason, attempts, first_seen_at, last_seen_at) \
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,1,$9,$9) \
                     ON CONFLICT (tenant_id,payload_digest,source,source_reference) DO UPDATE SET \
                      workflow_instance_id=EXCLUDED.workflow_instance_id, \
                      failure_class=EXCLUDED.failure_class, error_fingerprint=EXCLUDED.error_fingerprint, \
                      reason=EXCLUDED.reason, attempts=compaction_drain_failures.attempts+1, \
                      last_seen_at=EXCLUDED.last_seen_at",
                )
                .bind(input.tenant_id.as_uuid())
                .bind(input.workflow_instance_id)
                .bind(input.payload_digest)
                .bind(input.source)
                .bind(input.source_reference)
                .bind(input.failure_class)
                .bind(&fingerprint)
                .bind(&bounded_reason)
                .bind(input.now)
                .execute(pool)
                .await
                .map_err(repository_sqlx_error)?;
            }
            BackendPool::Sqlite(pool) => {
                sqlx::query(
                    "INSERT INTO compaction_drain_failures \
                     (tenant_id, workflow_instance_id, payload_digest, source, source_reference, \
                      failure_class, error_fingerprint, reason, attempts, first_seen_at, last_seen_at) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,1,?9,?9) \
                     ON CONFLICT (tenant_id,payload_digest,source,source_reference) DO UPDATE SET \
                      workflow_instance_id=excluded.workflow_instance_id, \
                      failure_class=excluded.failure_class, error_fingerprint=excluded.error_fingerprint, \
                      reason=excluded.reason, attempts=compaction_drain_failures.attempts+1, \
                      last_seen_at=excluded.last_seen_at",
                )
                .bind(encode_uuid(input.tenant_id.as_uuid()))
                .bind(input.workflow_instance_id.map(encode_uuid))
                .bind(input.payload_digest)
                .bind(input.source)
                .bind(input.source_reference)
                .bind(input.failure_class)
                .bind(&fingerprint)
                .bind(&bounded_reason)
                .bind(encode_timestamp(input.now))
                .execute(pool)
                .await
                .map_err(repository_sqlx_error)?;
            }
        }
        Ok(CompactionFailureObservation {
            attempts,
            first_seen_at,
            last_seen_at: input.now,
            error_fingerprint: fingerprint,
            should_log: fingerprint_changed || attempts.is_power_of_two(),
        })
    }

    pub async fn clear_compaction_failure(
        &self,
        tenant_id: TenantId,
        payload_digest: &str,
        source: &str,
        source_reference: &str,
    ) -> Result<(), RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                sqlx::query(
                    "DELETE FROM compaction_drain_failures WHERE tenant_id=$1 AND \
                     payload_digest=$2 AND source=$3 AND source_reference=$4",
                )
                .bind(tenant_id.as_uuid())
                .bind(payload_digest)
                .bind(source)
                .bind(source_reference)
                .execute(pool)
                .await
                .map_err(repository_sqlx_error)?;
            }
            BackendPool::Sqlite(pool) => {
                sqlx::query(
                    "DELETE FROM compaction_drain_failures WHERE tenant_id=?1 AND \
                     payload_digest=?2 AND source=?3 AND source_reference=?4",
                )
                .bind(encode_uuid(tenant_id.as_uuid()))
                .bind(payload_digest)
                .bind(source)
                .bind(source_reference)
                .execute(pool)
                .await
                .map_err(repository_sqlx_error)?;
            }
        }
        Ok(())
    }

    pub async fn quarantine_compaction(
        &self,
        input: QuarantineCompactionInput<'_>,
    ) -> Result<CompactionQuarantineRecord, RepositoryError> {
        let tenant_id = input.tenant_id;
        let digest = content_digest(input.payload);
        let identity = format!(
            "{}\0{}\0{}",
            input.tenant_id,
            input
                .workflow_instance_id
                .map_or_else(String::new, |id| id.to_string()),
            digest
        );
        let id = Uuid::new_v5(&QUARANTINE_NAMESPACE, identity.as_bytes());
        let fingerprint =
            content_digest(format!("{}\0{}", input.failure_class, input.reason).as_bytes());
        match &self.pool {
            BackendPool::Postgres(pool) => {
                quarantine_postgres(pool, id, &digest, &fingerprint, input).await?
            }
            BackendPool::Sqlite(pool) => {
                quarantine_sqlite(pool, id, &digest, &fingerprint, input).await?
            }
        }
        self.compaction_quarantine(tenant_id, id)
            .await?
            .ok_or_else(|| repository_sqlx_error(sqlx::Error::RowNotFound))
    }

    pub async fn compaction_quarantine(
        &self,
        tenant_id: TenantId,
        id: Uuid,
    ) -> Result<Option<CompactionQuarantineRecord>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => quarantine_record_postgres(pool, tenant_id, id).await,
            BackendPool::Sqlite(pool) => quarantine_record_sqlite(pool, tenant_id, id).await,
        }
    }

    pub async fn compaction_quarantine_history(
        &self,
        tenant_id: TenantId,
        id: Uuid,
    ) -> Result<Vec<CompactionQuarantineHistory>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => quarantine_history_postgres(pool, tenant_id, id).await,
            BackendPool::Sqlite(pool) => quarantine_history_sqlite(pool, tenant_id, id).await,
        }
    }

    pub async fn request_compaction_redrive(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        idempotency_key: &str,
        now: DateTime<Utc>,
    ) -> Result<CompactionRedriveRequestOutcome, RepositoryError> {
        if idempotency_key.is_empty() || idempotency_key.len() > 256 {
            return Err(RepositoryError::new(
                RepositoryErrorKind::Internal,
                QuarantineCorrupt("redrive idempotency key must contain 1..=256 bytes".to_owned()),
            ));
        }
        let Some(mut current) = self.compaction_quarantine(tenant_id, id).await? else {
            return Ok(CompactionRedriveRequestOutcome::NotFound);
        };
        if let Some((redrive_id, state)) =
            redrive_attempt_by_key(&self.pool, tenant_id, id, idempotency_key).await?
        {
            current.redrive_key = Some(idempotency_key.to_owned());
            current.redrive_id = Some(redrive_id);
            current.state = state;
            return Ok(CompactionRedriveRequestOutcome::Idempotent(current));
        }

        let redrive_id = Uuid::new_v5(&id, idempotency_key.as_bytes());
        let requested = match &self.pool {
            BackendPool::Postgres(pool) => {
                request_redrive_postgres(pool, tenant_id, id, idempotency_key, redrive_id, now)
                    .await?
            }
            BackendPool::Sqlite(pool) => {
                request_redrive_sqlite(pool, tenant_id, id, idempotency_key, redrive_id, now)
                    .await?
            }
        };
        let latest = self
            .compaction_quarantine(tenant_id, id)
            .await?
            .ok_or_else(|| repository_sqlx_error(sqlx::Error::RowNotFound))?;
        if requested {
            Ok(CompactionRedriveRequestOutcome::Requested(latest))
        } else if let Some((existing_id, state)) =
            redrive_attempt_by_key(&self.pool, tenant_id, id, idempotency_key).await?
        {
            let mut latest = latest;
            latest.redrive_key = Some(idempotency_key.to_owned());
            latest.redrive_id = Some(existing_id);
            latest.state = state;
            Ok(CompactionRedriveRequestOutcome::Idempotent(latest))
        } else {
            Ok(CompactionRedriveRequestOutcome::Conflict)
        }
    }

    pub async fn requested_compaction_redrives(
        &self,
        tenant_id: TenantId,
        limit: u32,
    ) -> Result<Vec<CompactionQuarantineRecord>, RepositoryError> {
        let limit = i64::from(limit.clamp(1, MAX_COMPACTION_QUARANTINE_LIST));
        match &self.pool {
            BackendPool::Postgres(pool) => {
                let rows = sqlx::query_as::<_, PostgresRow>(&format!(
                    "{} WHERE tenant_id = $1 AND state IN ('redrive-pending','redriving') \
                     ORDER BY redrive_requested_at, id LIMIT $2",
                    POSTGRES_SELECT
                ))
                .bind(tenant_id.as_uuid())
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
                rows.into_iter().map(decode_postgres).collect()
            }
            BackendPool::Sqlite(pool) => {
                let rows = sqlx::query_as::<_, SqliteRow>(&format!(
                    "{} WHERE tenant_id = ?1 AND state IN ('redrive-pending','redriving') \
                     ORDER BY redrive_requested_at, id LIMIT ?2",
                    SQLITE_SELECT
                ))
                .bind(encode_uuid(tenant_id.as_uuid()))
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
                rows.into_iter().map(decode_sqlite).collect()
            }
        }
    }

    pub async fn claim_compaction_redrive(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        redrive_id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<bool, RepositoryError> {
        claim_redrive(&self.pool, tenant_id, id, redrive_id, now).await
    }

    pub async fn mark_compaction_recovered(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        redrive_id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<bool, RepositoryError> {
        transition_redrive(
            &self.pool,
            tenant_id,
            id,
            redrive_id,
            CompactionQuarantineState::Recovered,
            None,
            now,
        )
        .await
    }

    pub async fn mark_compaction_redrive_failed(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        redrive_id: Uuid,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, RepositoryError> {
        transition_redrive(
            &self.pool,
            tenant_id,
            id,
            redrive_id,
            CompactionQuarantineState::RedriveFailed,
            Some(error),
            now,
        )
        .await
    }
}

impl ReadOnlyRepositoryBundle {
    pub async fn compaction_quarantine(
        &self,
        tenant_id: TenantId,
        id: Uuid,
    ) -> Result<Option<CompactionQuarantineRecord>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => quarantine_record_postgres(pool, tenant_id, id).await,
            BackendPool::Sqlite(pool) => quarantine_record_sqlite(pool, tenant_id, id).await,
        }
    }

    pub async fn compaction_quarantine_history(
        &self,
        tenant_id: TenantId,
        id: Uuid,
    ) -> Result<Vec<CompactionQuarantineHistory>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => quarantine_history_postgres(pool, tenant_id, id).await,
            BackendPool::Sqlite(pool) => quarantine_history_sqlite(pool, tenant_id, id).await,
        }
    }

    pub async fn list_compaction_quarantine(
        &self,
        tenant_id: TenantId,
        state: Option<CompactionQuarantineState>,
        cursor: Option<Uuid>,
        limit: u32,
    ) -> Result<CompactionQuarantinePage, RepositoryError> {
        let take = limit.clamp(1, MAX_COMPACTION_QUARANTINE_LIST) as usize;
        let query_limit = i64::try_from(take + 1).expect("quarantine page bound fits i64");
        let state = state.map(CompactionQuarantineState::as_str);
        let cursor_key = match cursor {
            Some(id) => self
                .compaction_quarantine(tenant_id, id)
                .await?
                .map(|record| (record.last_seen_at, record.id)),
            None => None,
        };
        if cursor.is_some() && cursor_key.is_none() {
            return Ok(CompactionQuarantinePage {
                records: Vec::new(),
                next_cursor: None,
            });
        }
        let (cursor_time, cursor_id) = cursor_key.unzip();
        let mut records = match &self.pool {
            BackendPool::Postgres(pool) => {
                let rows = sqlx::query_as::<_, PostgresRow>(&format!(
                    "{} WHERE tenant_id = $1 AND ($2::text IS NULL OR state = $2) \
                     AND ($3::timestamptz IS NULL OR last_seen_at < $3 OR \
                          (last_seen_at = $3 AND id < $4)) \
                     ORDER BY last_seen_at DESC, id DESC LIMIT $5",
                    POSTGRES_SELECT
                ))
                .bind(tenant_id.as_uuid())
                .bind(state)
                .bind(cursor_time)
                .bind(cursor_id)
                .bind(query_limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
                rows.into_iter()
                    .map(decode_postgres)
                    .collect::<Result<Vec<_>, _>>()?
            }
            BackendPool::Sqlite(pool) => {
                let rows = sqlx::query_as::<_, SqliteRow>(&format!(
                    "{} WHERE tenant_id = ?1 AND (?2 IS NULL OR state = ?2) \
                     AND (?3 IS NULL OR last_seen_at < ?3 OR \
                          (last_seen_at = ?3 AND id < ?4)) \
                     ORDER BY last_seen_at DESC, id DESC LIMIT ?5",
                    SQLITE_SELECT
                ))
                .bind(encode_uuid(tenant_id.as_uuid()))
                .bind(state)
                .bind(cursor_time.map(encode_timestamp))
                .bind(cursor_id.map(encode_uuid))
                .bind(query_limit)
                .fetch_all(pool)
                .await
                .map_err(repository_sqlx_error)?;
                rows.into_iter()
                    .map(decode_sqlite)
                    .collect::<Result<Vec<_>, _>>()?
            }
        };
        let next_cursor = if records.len() > take {
            records.truncate(take);
            records.last().map(|record| record.id)
        } else {
            None
        };
        Ok(CompactionQuarantinePage {
            records,
            next_cursor,
        })
    }
}

const POSTGRES_SELECT: &str = "SELECT id, tenant_id, workflow_instance_id, payload_digest, \
    payload, source, source_reference, failure_class, error_fingerprint, reason, attempts, \
    first_seen_at, last_seen_at, state, redrive_key, redrive_id, redrive_requested_at, \
    redrive_started_at, redrive_completed_at, redrive_error FROM compaction_quarantine";
const SQLITE_SELECT: &str = POSTGRES_SELECT;

#[derive(sqlx::FromRow)]
struct PostgresRow {
    id: Uuid,
    tenant_id: Uuid,
    workflow_instance_id: Option<Uuid>,
    payload_digest: String,
    payload: Vec<u8>,
    source: String,
    source_reference: String,
    failure_class: String,
    error_fingerprint: String,
    reason: String,
    attempts: i64,
    first_seen_at: DateTime<Utc>,
    last_seen_at: DateTime<Utc>,
    state: String,
    redrive_key: Option<String>,
    redrive_id: Option<Uuid>,
    redrive_requested_at: Option<DateTime<Utc>>,
    redrive_started_at: Option<DateTime<Utc>>,
    redrive_completed_at: Option<DateTime<Utc>>,
    redrive_error: Option<String>,
}

#[derive(sqlx::FromRow)]
struct SqliteRow {
    id: String,
    tenant_id: String,
    workflow_instance_id: Option<String>,
    payload_digest: String,
    payload: Vec<u8>,
    source: String,
    source_reference: String,
    failure_class: String,
    error_fingerprint: String,
    reason: String,
    attempts: i64,
    first_seen_at: i64,
    last_seen_at: i64,
    state: String,
    redrive_key: Option<String>,
    redrive_id: Option<String>,
    redrive_requested_at: Option<i64>,
    redrive_started_at: Option<i64>,
    redrive_completed_at: Option<i64>,
    redrive_error: Option<String>,
}

async fn quarantine_postgres(
    pool: &PgPool,
    id: Uuid,
    digest: &str,
    fingerprint: &str,
    input: QuarantineCompactionInput<'_>,
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let attempts = i64::try_from(input.attempts.max(1)).unwrap_or(i64::MAX);
    let bounded_reason = input.reason.chars().take(2_048).collect::<String>();
    let affected = sqlx::query(
        "INSERT INTO compaction_quarantine \
         (id, tenant_id, workflow_instance_id, payload_digest, payload, source, source_reference, \
          failure_class, error_fingerprint, reason, attempts, first_seen_at, last_seen_at, state) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$12,'quarantined') \
         ON CONFLICT (id) DO UPDATE SET source=EXCLUDED.source, \
          source_reference=EXCLUDED.source_reference, failure_class=EXCLUDED.failure_class, \
          error_fingerprint=EXCLUDED.error_fingerprint, reason=EXCLUDED.reason, \
          attempts=GREATEST(compaction_quarantine.attempts, EXCLUDED.attempts), \
          last_seen_at=EXCLUDED.last_seen_at, \
          state=CASE WHEN compaction_quarantine.redrive_id IS NULL \
                     THEN 'quarantined' ELSE 'redrive-failed' END, \
          redrive_completed_at=CASE WHEN compaction_quarantine.redrive_id IS NULL \
                                    THEN NULL ELSE EXCLUDED.last_seen_at END, \
          redrive_error=CASE WHEN compaction_quarantine.redrive_id IS NULL \
                             THEN NULL ELSE EXCLUDED.reason END \
         WHERE compaction_quarantine.tenant_id=EXCLUDED.tenant_id \
           AND compaction_quarantine.workflow_instance_id IS NOT DISTINCT FROM EXCLUDED.workflow_instance_id \
           AND compaction_quarantine.payload_digest=EXCLUDED.payload_digest \
           AND compaction_quarantine.payload=EXCLUDED.payload",
    )
    .bind(id)
    .bind(input.tenant_id.as_uuid())
    .bind(input.workflow_instance_id)
    .bind(digest)
    .bind(input.payload)
    .bind(input.source)
    .bind(input.source_reference)
    .bind(input.failure_class)
    .bind(fingerprint)
    .bind(&bounded_reason)
    .bind(attempts)
    .bind(input.now)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if affected != 1 {
        return Err(quarantine_conflict(id));
    }
    sqlx::query(
        "INSERT INTO compaction_quarantine_history \
         (id,quarantine_id,tenant_id,state,redrive_id,idempotency_key,failure_class, \
          error_fingerprint,reason,attempts,occurred_at) \
         SELECT $2,id,tenant_id,state,redrive_id,redrive_key,failure_class,error_fingerprint, \
                reason,attempts,$3 FROM compaction_quarantine WHERE id=$1",
    )
    .bind(id)
    .bind(Uuid::new_v4())
    .bind(input.now)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn quarantine_sqlite(
    pool: &SqlitePool,
    id: Uuid,
    digest: &str,
    fingerprint: &str,
    input: QuarantineCompactionInput<'_>,
) -> Result<(), RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let attempts = i64::try_from(input.attempts.max(1)).unwrap_or(i64::MAX);
    let bounded_reason = input.reason.chars().take(2_048).collect::<String>();
    let affected = sqlx::query(
        "INSERT INTO compaction_quarantine \
         (id,tenant_id,workflow_instance_id,payload_digest,payload,source,source_reference, \
          failure_class,error_fingerprint,reason,attempts,first_seen_at,last_seen_at,state) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12,'quarantined') \
         ON CONFLICT (id) DO UPDATE SET source=excluded.source, \
          source_reference=excluded.source_reference, failure_class=excluded.failure_class, \
          error_fingerprint=excluded.error_fingerprint, reason=excluded.reason, \
          attempts=max(compaction_quarantine.attempts, excluded.attempts), \
          last_seen_at=excluded.last_seen_at, \
          state=CASE WHEN compaction_quarantine.redrive_id IS NULL \
                     THEN 'quarantined' ELSE 'redrive-failed' END, \
          redrive_completed_at=CASE WHEN compaction_quarantine.redrive_id IS NULL \
                                    THEN NULL ELSE excluded.last_seen_at END, \
          redrive_error=CASE WHEN compaction_quarantine.redrive_id IS NULL \
                             THEN NULL ELSE excluded.reason END \
         WHERE compaction_quarantine.tenant_id=excluded.tenant_id \
           AND compaction_quarantine.workflow_instance_id IS excluded.workflow_instance_id \
           AND compaction_quarantine.payload_digest=excluded.payload_digest \
           AND compaction_quarantine.payload=excluded.payload",
    )
    .bind(encode_uuid(id))
    .bind(encode_uuid(input.tenant_id.as_uuid()))
    .bind(input.workflow_instance_id.map(encode_uuid))
    .bind(digest)
    .bind(input.payload)
    .bind(input.source)
    .bind(input.source_reference)
    .bind(input.failure_class)
    .bind(fingerprint)
    .bind(&bounded_reason)
    .bind(attempts)
    .bind(encode_timestamp(input.now))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if affected != 1 {
        return Err(quarantine_conflict(id));
    }
    sqlx::query(
        "INSERT INTO compaction_quarantine_history \
         (id,quarantine_id,tenant_id,state,redrive_id,idempotency_key,failure_class, \
          error_fingerprint,reason,attempts,occurred_at) \
         SELECT ?2,id,tenant_id,state,redrive_id,redrive_key,failure_class,error_fingerprint, \
                reason,attempts,?3 FROM compaction_quarantine WHERE id=?1",
    )
    .bind(encode_uuid(id))
    .bind(encode_uuid(Uuid::new_v4()))
    .bind(encode_timestamp(input.now))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)
}

async fn request_redrive_postgres(
    pool: &PgPool,
    tenant_id: TenantId,
    id: Uuid,
    key: &str,
    redrive_id: Uuid,
    now: DateTime<Utc>,
) -> Result<bool, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let affected = sqlx::query(
        "UPDATE compaction_quarantine SET state='redrive-pending',redrive_key=$3,redrive_id=$4, \
         redrive_requested_at=$5,redrive_started_at=NULL,redrive_completed_at=NULL,redrive_error=NULL \
         WHERE tenant_id=$1 AND id=$2 AND state IN ('quarantined','redrive-failed')",
    )
    .bind(tenant_id.as_uuid())
    .bind(id)
    .bind(key)
    .bind(redrive_id)
    .bind(now)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if affected == 1 {
        insert_transition_history_postgres(
            &mut tx,
            id,
            redrive_id,
            CompactionQuarantineState::RedrivePending,
            now,
        )
        .await?;
    }
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(affected == 1)
}

async fn request_redrive_sqlite(
    pool: &SqlitePool,
    tenant_id: TenantId,
    id: Uuid,
    key: &str,
    redrive_id: Uuid,
    now: DateTime<Utc>,
) -> Result<bool, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let affected = sqlx::query(
        "UPDATE compaction_quarantine SET state='redrive-pending',redrive_key=?3,redrive_id=?4, \
         redrive_requested_at=?5,redrive_started_at=NULL,redrive_completed_at=NULL,redrive_error=NULL \
         WHERE tenant_id=?1 AND id=?2 AND state IN ('quarantined','redrive-failed')",
    )
    .bind(encode_uuid(tenant_id.as_uuid()))
    .bind(encode_uuid(id))
    .bind(key)
    .bind(encode_uuid(redrive_id))
    .bind(encode_timestamp(now))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?
    .rows_affected();
    if affected == 1 {
        insert_transition_history_sqlite(
            &mut tx,
            id,
            redrive_id,
            CompactionQuarantineState::RedrivePending,
            now,
        )
        .await?;
    }
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(affected == 1)
}

async fn claim_redrive(
    pool: &BackendPool,
    tenant_id: TenantId,
    id: Uuid,
    redrive_id: Uuid,
    now: DateTime<Utc>,
) -> Result<bool, RepositoryError> {
    let stale_before = now - chrono::Duration::minutes(2);
    match pool {
        BackendPool::Postgres(pool) => {
            let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
            let affected = sqlx::query(
                "UPDATE compaction_quarantine \
                 SET state='redriving',redrive_started_at=$4,redrive_error=NULL \
                 WHERE tenant_id=$1 AND id=$2 AND redrive_id=$3 \
                   AND (state='redrive-pending' \
                        OR (state='redriving' AND redrive_started_at <= $5))",
            )
            .bind(tenant_id.as_uuid())
            .bind(id)
            .bind(redrive_id)
            .bind(now)
            .bind(stale_before)
            .execute(&mut *tx)
            .await
            .map_err(repository_sqlx_error)?
            .rows_affected();
            if affected == 1 {
                insert_transition_history_postgres(
                    &mut tx,
                    id,
                    redrive_id,
                    CompactionQuarantineState::Redriving,
                    now,
                )
                .await?;
            }
            tx.commit().await.map_err(repository_sqlx_error)?;
            Ok(affected == 1)
        }
        BackendPool::Sqlite(pool) => {
            let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
            let affected = sqlx::query(
                "UPDATE compaction_quarantine \
                 SET state='redriving',redrive_started_at=?4,redrive_error=NULL \
                 WHERE tenant_id=?1 AND id=?2 AND redrive_id=?3 \
                   AND (state='redrive-pending' \
                        OR (state='redriving' AND redrive_started_at <= ?5))",
            )
            .bind(encode_uuid(tenant_id.as_uuid()))
            .bind(encode_uuid(id))
            .bind(encode_uuid(redrive_id))
            .bind(encode_timestamp(now))
            .bind(encode_timestamp(stale_before))
            .execute(&mut *tx)
            .await
            .map_err(repository_sqlx_error)?
            .rows_affected();
            if affected == 1 {
                insert_transition_history_sqlite(
                    &mut tx,
                    id,
                    redrive_id,
                    CompactionQuarantineState::Redriving,
                    now,
                )
                .await?;
            }
            tx.commit().await.map_err(repository_sqlx_error)?;
            Ok(affected == 1)
        }
    }
}

async fn transition_redrive(
    pool: &BackendPool,
    tenant_id: TenantId,
    id: Uuid,
    redrive_id: Uuid,
    state: CompactionQuarantineState,
    error: Option<&str>,
    now: DateTime<Utc>,
) -> Result<bool, RepositoryError> {
    let bounded_error = error.map(|value| value.chars().take(2_048).collect::<String>());
    match pool {
        BackendPool::Postgres(pool) => {
            let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
            let affected = sqlx::query(
                "UPDATE compaction_quarantine SET state=$4, \
                 redrive_completed_at=$5,redrive_error=$6 \
                 WHERE tenant_id=$1 AND id=$2 AND redrive_id=$3 AND state='redriving'",
            )
            .bind(tenant_id.as_uuid())
            .bind(id)
            .bind(redrive_id)
            .bind(state.as_str())
            .bind(now)
            .bind(&bounded_error)
            .execute(&mut *tx)
            .await
            .map_err(repository_sqlx_error)?
            .rows_affected();
            if affected == 1 {
                insert_transition_history_postgres(&mut tx, id, redrive_id, state, now).await?;
            }
            tx.commit().await.map_err(repository_sqlx_error)?;
            Ok(affected == 1)
        }
        BackendPool::Sqlite(pool) => {
            let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
            let affected = sqlx::query(
                "UPDATE compaction_quarantine SET state=?4, \
                 redrive_completed_at=?5,redrive_error=?6 \
                 WHERE tenant_id=?1 AND id=?2 AND redrive_id=?3 AND state='redriving'",
            )
            .bind(encode_uuid(tenant_id.as_uuid()))
            .bind(encode_uuid(id))
            .bind(encode_uuid(redrive_id))
            .bind(state.as_str())
            .bind(encode_timestamp(now))
            .bind(&bounded_error)
            .execute(&mut *tx)
            .await
            .map_err(repository_sqlx_error)?
            .rows_affected();
            if affected == 1 {
                insert_transition_history_sqlite(&mut tx, id, redrive_id, state, now).await?;
            }
            tx.commit().await.map_err(repository_sqlx_error)?;
            Ok(affected == 1)
        }
    }
}

async fn insert_transition_history_postgres(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: Uuid,
    redrive_id: Uuid,
    state: CompactionQuarantineState,
    now: DateTime<Utc>,
) -> Result<(), RepositoryError> {
    let history_id = Uuid::new_v5(&redrive_id, state.as_str().as_bytes());
    sqlx::query(
        "INSERT INTO compaction_quarantine_history \
         (id,quarantine_id,tenant_id,state,redrive_id,idempotency_key,failure_class, \
          error_fingerprint,reason,attempts,occurred_at) \
         SELECT $2,id,tenant_id,$3,redrive_id,redrive_key,failure_class,error_fingerprint, \
                COALESCE(redrive_error,reason),attempts,$4 \
         FROM compaction_quarantine WHERE id=$1 \
         ON CONFLICT (quarantine_id,idempotency_key,state) DO NOTHING",
    )
    .bind(id)
    .bind(history_id)
    .bind(state.as_str())
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(repository_sqlx_error)?;
    Ok(())
}

async fn insert_transition_history_sqlite(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: Uuid,
    redrive_id: Uuid,
    state: CompactionQuarantineState,
    now: DateTime<Utc>,
) -> Result<(), RepositoryError> {
    let history_id = Uuid::new_v5(&redrive_id, state.as_str().as_bytes());
    sqlx::query(
        "INSERT INTO compaction_quarantine_history \
         (id,quarantine_id,tenant_id,state,redrive_id,idempotency_key,failure_class, \
          error_fingerprint,reason,attempts,occurred_at) \
         SELECT ?2,id,tenant_id,?3,redrive_id,redrive_key,failure_class,error_fingerprint, \
                COALESCE(redrive_error,reason),attempts,?4 \
         FROM compaction_quarantine WHERE id=?1 \
         ON CONFLICT (quarantine_id,idempotency_key,state) DO NOTHING",
    )
    .bind(encode_uuid(id))
    .bind(encode_uuid(history_id))
    .bind(state.as_str())
    .bind(encode_timestamp(now))
    .execute(&mut **tx)
    .await
    .map_err(repository_sqlx_error)?;
    Ok(())
}

async fn redrive_attempt_by_key(
    pool: &BackendPool,
    tenant_id: TenantId,
    id: Uuid,
    key: &str,
) -> Result<Option<(Uuid, CompactionQuarantineState)>, RepositoryError> {
    let row = match pool {
        BackendPool::Postgres(pool) => sqlx::query_as::<_, (Uuid, String)>(
            "SELECT redrive_id,state FROM compaction_quarantine_history \
                 WHERE tenant_id=$1 AND quarantine_id=$2 AND idempotency_key=$3 \
                 ORDER BY occurred_at DESC,id DESC LIMIT 1",
        )
        .bind(tenant_id.as_uuid())
        .bind(id)
        .bind(key)
        .fetch_optional(pool)
        .await
        .map_err(repository_sqlx_error)?,
        BackendPool::Sqlite(pool) => {
            let row = sqlx::query_as::<_, (String, String)>(
                "SELECT redrive_id,state FROM compaction_quarantine_history \
                 WHERE tenant_id=?1 AND quarantine_id=?2 AND idempotency_key=?3 \
                 ORDER BY occurred_at DESC,id DESC LIMIT 1",
            )
            .bind(encode_uuid(tenant_id.as_uuid()))
            .bind(encode_uuid(id))
            .bind(key)
            .fetch_optional(pool)
            .await
            .map_err(repository_sqlx_error)?;
            row.map(|(redrive_id, state)| {
                Ok((decode_uuid(&redrive_id).map_err(corrupt_value)?, state))
            })
            .transpose()?
        }
    };
    row.map(|(redrive_id, state)| Ok((redrive_id, CompactionQuarantineState::decode(&state)?)))
        .transpose()
}

async fn quarantine_record_postgres(
    pool: &PgPool,
    tenant_id: TenantId,
    id: Uuid,
) -> Result<Option<CompactionQuarantineRecord>, RepositoryError> {
    sqlx::query_as::<_, PostgresRow>(&format!(
        "{} WHERE tenant_id = $1 AND id = $2",
        POSTGRES_SELECT
    ))
    .bind(tenant_id.as_uuid())
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?
    .map(decode_postgres)
    .transpose()
}

async fn quarantine_record_sqlite(
    pool: &SqlitePool,
    tenant_id: TenantId,
    id: Uuid,
) -> Result<Option<CompactionQuarantineRecord>, RepositoryError> {
    sqlx::query_as::<_, SqliteRow>(&format!(
        "{} WHERE tenant_id = ?1 AND id = ?2",
        SQLITE_SELECT
    ))
    .bind(encode_uuid(tenant_id.as_uuid()))
    .bind(encode_uuid(id))
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?
    .map(decode_sqlite)
    .transpose()
}

type PostgresHistoryRow = (
    Uuid,
    Uuid,
    Uuid,
    String,
    Option<Uuid>,
    Option<String>,
    String,
    String,
    String,
    i64,
    DateTime<Utc>,
);
type SqliteHistoryRow = (
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    String,
    String,
    String,
    i64,
    i64,
);

async fn quarantine_history_postgres(
    pool: &PgPool,
    tenant_id: TenantId,
    id: Uuid,
) -> Result<Vec<CompactionQuarantineHistory>, RepositoryError> {
    let rows: Vec<PostgresHistoryRow> = sqlx::query_as(
        "SELECT id,quarantine_id,tenant_id,state,redrive_id,idempotency_key,failure_class, \
         error_fingerprint,reason,attempts,occurred_at FROM compaction_quarantine_history \
         WHERE tenant_id=$1 AND quarantine_id=$2 ORDER BY occurred_at,id",
    )
    .bind(tenant_id.as_uuid())
    .bind(id)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    rows.into_iter()
        .map(
            |(
                id,
                quarantine_id,
                tenant_id,
                state,
                redrive_id,
                idempotency_key,
                failure_class,
                error_fingerprint,
                reason,
                attempts,
                occurred_at,
            )| {
                Ok(CompactionQuarantineHistory {
                    id,
                    quarantine_id,
                    tenant_id: tenant_id.into(),
                    state: CompactionQuarantineState::decode(&state)?,
                    redrive_id,
                    idempotency_key,
                    failure_class,
                    error_fingerprint,
                    reason,
                    attempts: u64::try_from(attempts).map_err(corrupt_value)?,
                    occurred_at,
                })
            },
        )
        .collect()
}

async fn quarantine_history_sqlite(
    pool: &SqlitePool,
    tenant_id: TenantId,
    id: Uuid,
) -> Result<Vec<CompactionQuarantineHistory>, RepositoryError> {
    let rows: Vec<SqliteHistoryRow> = sqlx::query_as(
        "SELECT id,quarantine_id,tenant_id,state,redrive_id,idempotency_key,failure_class, \
         error_fingerprint,reason,attempts,occurred_at FROM compaction_quarantine_history \
         WHERE tenant_id=?1 AND quarantine_id=?2 ORDER BY occurred_at,id",
    )
    .bind(encode_uuid(tenant_id.as_uuid()))
    .bind(encode_uuid(id))
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    rows.into_iter()
        .map(
            |(
                id,
                quarantine_id,
                tenant_id,
                state,
                redrive_id,
                idempotency_key,
                failure_class,
                error_fingerprint,
                reason,
                attempts,
                occurred_at,
            )| {
                Ok(CompactionQuarantineHistory {
                    id: decode_uuid(&id).map_err(corrupt_value)?,
                    quarantine_id: decode_uuid(&quarantine_id).map_err(corrupt_value)?,
                    tenant_id: decode_uuid(&tenant_id).map_err(corrupt_value)?.into(),
                    state: CompactionQuarantineState::decode(&state)?,
                    redrive_id: redrive_id
                        .as_deref()
                        .map(decode_uuid)
                        .transpose()
                        .map_err(corrupt_value)?,
                    idempotency_key,
                    failure_class,
                    error_fingerprint,
                    reason,
                    attempts: u64::try_from(attempts).map_err(corrupt_value)?,
                    occurred_at: decode_timestamp(occurred_at).map_err(corrupt_value)?,
                })
            },
        )
        .collect()
}

fn decode_postgres(row: PostgresRow) -> Result<CompactionQuarantineRecord, RepositoryError> {
    Ok(CompactionQuarantineRecord {
        id: row.id,
        tenant_id: row.tenant_id.into(),
        workflow_instance_id: row.workflow_instance_id,
        payload_digest: row.payload_digest,
        payload: row.payload,
        source: row.source,
        source_reference: row.source_reference,
        failure_class: row.failure_class,
        error_fingerprint: row.error_fingerprint,
        reason: row.reason,
        attempts: u64::try_from(row.attempts).map_err(corrupt_value)?,
        first_seen_at: row.first_seen_at,
        last_seen_at: row.last_seen_at,
        state: CompactionQuarantineState::decode(&row.state)?,
        redrive_key: row.redrive_key,
        redrive_id: row.redrive_id,
        redrive_requested_at: row.redrive_requested_at,
        redrive_started_at: row.redrive_started_at,
        redrive_completed_at: row.redrive_completed_at,
        redrive_error: row.redrive_error,
    })
}

fn decode_sqlite(row: SqliteRow) -> Result<CompactionQuarantineRecord, RepositoryError> {
    Ok(CompactionQuarantineRecord {
        id: decode_uuid(&row.id).map_err(corrupt_value)?,
        tenant_id: decode_uuid(&row.tenant_id).map_err(corrupt_value)?.into(),
        workflow_instance_id: row
            .workflow_instance_id
            .as_deref()
            .map(decode_uuid)
            .transpose()
            .map_err(corrupt_value)?,
        payload_digest: row.payload_digest,
        payload: row.payload,
        source: row.source,
        source_reference: row.source_reference,
        failure_class: row.failure_class,
        error_fingerprint: row.error_fingerprint,
        reason: row.reason,
        attempts: u64::try_from(row.attempts).map_err(corrupt_value)?,
        first_seen_at: decode_timestamp(row.first_seen_at).map_err(corrupt_value)?,
        last_seen_at: decode_timestamp(row.last_seen_at).map_err(corrupt_value)?,
        state: CompactionQuarantineState::decode(&row.state)?,
        redrive_key: row.redrive_key,
        redrive_id: row
            .redrive_id
            .as_deref()
            .map(decode_uuid)
            .transpose()
            .map_err(corrupt_value)?,
        redrive_requested_at: row
            .redrive_requested_at
            .map(decode_timestamp)
            .transpose()
            .map_err(corrupt_value)?,
        redrive_started_at: row
            .redrive_started_at
            .map(decode_timestamp)
            .transpose()
            .map_err(corrupt_value)?,
        redrive_completed_at: row
            .redrive_completed_at
            .map(decode_timestamp)
            .transpose()
            .map_err(corrupt_value)?,
        redrive_error: row.redrive_error,
    })
}

fn quarantine_conflict(id: Uuid) -> RepositoryError {
    RepositoryError::new(
        RepositoryErrorKind::ConstraintConflict,
        QuarantineCorrupt(format!(
            "different Compaction evidence already exists under quarantine identity {id}"
        )),
    )
}

fn corrupt_value(source: impl Error + Send + Sync + 'static) -> RepositoryError {
    RepositoryError::new(RepositoryErrorKind::CorruptStoredValue, source)
}
