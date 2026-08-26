//! Tenant Event projection persistence and reads.
//!
//! The upstream Archive cursor and public arrival cursor are separate laws:
//! `(archived_at, id)` is derived from committed rows for Pull cycles, while
//! `seq` is assigned atomically for public newest-first pagination.

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Postgres, QueryBuilder, Row, Sqlite, SqlitePool};
use tickr_proto::workflow as wf;
use uuid::Uuid;

use crate::backend::{
    repository_sqlx_error, BackendPool, ReadOnlyRepositoryBundle, RepositoryError,
    RepositoryErrorKind, WriterRepositoryBundle,
};
use crate::encoding::{
    decode_json, decode_timestamp, decode_uuid, encode_json, encode_timestamp, encode_uuid,
};

/// The derived position used to request the next control-plane Archive page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventArchiveCursor {
    pub archived_at: DateTime<Utc>,
    pub id: Uuid,
}

/// One control-plane Event ready for projection insertion.
#[derive(Debug, Clone, PartialEq)]
pub struct EventProjectionInput {
    pub id: Uuid,
    pub ts: DateTime<Utc>,
    pub event_type: String,
    pub payload: Value,
    pub archived_at: DateTime<Utc>,
}
impl EventProjectionInput {
    pub fn with_derived_context(self) -> ResolvedEventProjection {
        let context = EventContext::from_event(&self);
        ResolvedEventProjection {
            event: self,
            context,
        }
    }
}

/// One Event plus its complete ancestry projection, committed atomically.
#[derive(Debug, Clone)]
pub struct ResolvedEventProjection {
    pub event: EventProjectionInput,
    pub context: EventContext,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventContext {
    pub category: Option<EventCategory>,
    pub workflow_id: Option<Uuid>,
    pub workflow_instance_id: Option<Uuid>,
    pub task_instance_id: Option<Uuid>,
    pub edge_id: Option<Uuid>,
    pub signal_id: Option<Uuid>,
    pub patch_id: Option<Uuid>,
}

impl EventContext {
    pub fn from_event(event: &EventProjectionInput) -> Self {
        derive_event_context(event)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowInstanceEventContext {
    pub workflow_instance_id: Uuid,
    pub workflow_id: Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskInstanceEventContext {
    pub task_instance_id: Uuid,
    pub workflow_instance_id: Uuid,
    pub workflow_id: Uuid,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventEntityContexts {
    pub workflow_instances: Vec<WorkflowInstanceEventContext>,
    pub task_instances: Vec<TaskInstanceEventContext>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventContextBackfillCheckpoint {
    pub archived_at: DateTime<Utc>,
    pub event_id: Uuid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventContextBackfillPage {
    pub events: Vec<EventProjectionInput>,
    pub checkpoint: Option<EventContextBackfillCheckpoint>,
}

#[derive(Debug, Clone, Copy)]
enum ActivityApplyingEvent {
    WorkflowInstanceCreated {
        signal_id: Uuid,
        workflow_instance_id: Uuid,
    },
    GateOutcome {
        signal_id: Uuid,
        workflow_instance_id: Uuid,
        edge_id: Uuid,
    },
}

fn activity_effect_link(event: &EventProjectionInput) -> Option<ActivityApplyingEvent> {
    match event.event_type.as_str() {
        "WorkflowInstanceCreated" => {
            let payload = event.payload.get("WorkflowInstanceCreated")?;
            Some(ActivityApplyingEvent::WorkflowInstanceCreated {
                signal_id: Uuid::parse_str(payload.get("originating_signal_id")?.as_str()?).ok()?,
                workflow_instance_id: Uuid::parse_str(
                    payload.get("workflow_instance_id")?.as_str()?,
                )
                .ok()?,
            })
        }
        "GateOutcome" => {
            let payload = event.payload.get("GateOutcome")?;
            Some(ActivityApplyingEvent::GateOutcome {
                signal_id: Uuid::parse_str(payload.get("signal_id")?.as_str()?).ok()?,
                workflow_instance_id: Uuid::parse_str(
                    payload.get("workflow_instance_id")?.as_str()?,
                )
                .ok()?,
                edge_id: Uuid::parse_str(payload.get("edge_id")?.as_str()?).ok()?,
            })
        }
        _ => None,
    }
}

/// One public Event projection row.
#[derive(Debug, Clone, PartialEq)]
pub struct EventProjectionRow {
    pub seq: i64,
    pub id: Uuid,
    pub ts: DateTime<Utc>,
    pub event_type: String,
    pub payload: Value,
}
/// Tenant-local archive and exact-version definition evidence used to decorate
/// one Workflow-instance identity in an Event page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventWorkflowDecoration {
    pub workflow_instance_id: Uuid,
    pub workflow_id: Uuid,
    pub workflow_version: i64,
    pub workflow_instance_name: Option<String>,
    pub workflow_name: Option<String>,
    pub task_names: HashMap<Uuid, String>,
}

/// Tenant-local archive and exact-version definition evidence used to decorate
/// one Task-instance identity in an Event page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventTaskDecoration {
    pub task_instance_id: Uuid,
    pub workflow_instance_id: Uuid,
    pub workflow_id: Uuid,
    pub task_id: Uuid,
    pub task_instance_name: Option<String>,
    pub workflow_instance_name: Option<String>,
}

/// Set-based decoration result for one Event page. `query_count` is explicit
/// instrumentation for the page-size-independent repository bound.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EventDecorationBatch {
    pub workflow_instances: Vec<EventWorkflowDecoration>,
    pub task_instances: Vec<EventTaskDecoration>,
    pub query_count: usize,
}

/// Optional public Event scope. All variants retain the same `seq` cursor law.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventFilter {
    All,
    WorkflowInstance(Uuid),
    TaskInstance(Uuid),
}
/// Durable Event category used by complete-history filtering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EventCategory {
    Workflow,
    Task,
    Gate,
    Loop,
}

impl EventCategory {
    fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "Workflow",
            Self::Task => "Task",
            Self::Gate => "Gate",
            Self::Loop => "Loop",
        }
    }
}

/// Operator-attention grouping compiled to the current Event-type sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EventAttention {
    Success,
    Failure,
    Cancellation,
    Waiting,
}

/// Complete retained-history filters. Values within a vector are ORed; every
/// populated field is ANDed with the other fields.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventHistoryFilter {
    pub occurred_after: Option<DateTime<Utc>>,
    pub occurred_before: Option<DateTime<Utc>>,
    pub categories: Vec<EventCategory>,
    pub event_types: Vec<String>,
    pub attention: Vec<EventAttention>,
    pub workflow_id: Option<Uuid>,
    pub workflow_instance_id: Option<Uuid>,
    pub task_instance_id: Option<Uuid>,
    pub edge_id: Option<Uuid>,
    pub signal_id: Option<Uuid>,
    pub patch_id: Option<Uuid>,
}

/// Direction encoded by an opaque public cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventPageDirection {
    Older,
    Newer,
}

/// Repository-level cursor after the API has authenticated and decoded it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventPageCursor {
    pub snapshot_high_water: i64,
    pub boundary: i64,
    pub direction: EventPageDirection,
}

/// One fixed-size page within a stable projection-sequence snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct EventHistoryPage {
    pub rows: Vec<EventProjectionRow>,
    pub matching_count: i64,
    pub snapshot_high_water: i64,
    pub has_older: bool,
    pub has_newer: bool,
}

const EVENT_HISTORY_PAGE_SIZE: i64 = 200;

const EVENT_CONTEXT_BACKFILL_PAGE_SIZE: i64 = 500;

#[derive(Debug, thiserror::Error)]
#[error("corrupt stored Event projection: {0}")]
struct CorruptEvent(String);

impl WriterRepositoryBundle {
    /// Derive the upstream Archive cursor from the greatest committed key.
    pub async fn event_archive_cursor(
        &self,
    ) -> Result<Option<EventArchiveCursor>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => archive_cursor_postgres(pool).await,
            BackendPool::Sqlite(pool) => archive_cursor_sqlite(pool).await,
        }
    }

    /// Atomically insert one fetched page and assign contiguous public `seq`s.
    ///
    /// Existing Event ids are ignored before sequence assignment. Concurrent
    /// insertions serialize inside the repository, so duplicate pages neither
    /// duplicate rows nor consume public sequence values.
    pub async fn insert_event_page(
        &self,
        events: &[ResolvedEventProjection],
    ) -> Result<u64, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => insert_page_postgres(pool, events).await,
            BackendPool::Sqlite(pool) => insert_page_sqlite(pool, events).await,
        }
    }
    /// Resolve child ancestry from the Tenant-local terminal archive in two
    /// set queries, independent of Event batch size.
    pub async fn event_entity_contexts(
        &self,
        workflow_instance_ids: &[Uuid],
        task_instance_ids: &[Uuid],
    ) -> Result<EventEntityContexts, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                event_entity_contexts_postgres(pool, workflow_instance_ids, task_instance_ids).await
            }
            BackendPool::Sqlite(pool) => {
                event_entity_contexts_sqlite(pool, workflow_instance_ids, task_instance_ids).await
            }
        }
    }

    /// Read the next bounded keyset chunk while the durable context backfill is
    /// pending. A complete marker returns no work.
    pub async fn event_context_backfill_page(
        &self,
    ) -> Result<Option<EventContextBackfillPage>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => backfill_page_postgres(pool).await,
            BackendPool::Sqlite(pool) => backfill_page_sqlite(pool).await,
        }
    }

    /// Atomically insert one resolved backfill chunk and advance its durable
    /// checkpoint. An empty final chunk marks complete only after proving no
    /// retained Event lacks context.
    pub async fn commit_event_context_backfill_page(
        &self,
        page: &EventContextBackfillPage,
        resolved: &[ResolvedEventProjection],
    ) -> Result<(), RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                commit_backfill_page_postgres(pool, page, resolved).await
            }
            BackendPool::Sqlite(pool) => commit_backfill_page_sqlite(pool, page, resolved).await,
        }
    }

    /// Delete retained projection rows older than the supplied Archive time.
    ///
    /// The next Pull position is still derived from whatever rows remain. If
    /// retention empties the projection, the next cycle safely rebuilds from
    /// the beginning rather than advancing a copied high-water marker.
    pub async fn delete_events_archived_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => sqlx::query("DELETE FROM events WHERE archived_at < $1")
                .bind(cutoff)
                .execute(pool)
                .await
                .map(|result| result.rows_affected())
                .map_err(repository_sqlx_error),
            BackendPool::Sqlite(pool) => sqlx::query("DELETE FROM events WHERE archived_at < ?1")
                .bind(encode_timestamp(cutoff))
                .execute(pool)
                .await
                .map(|result| result.rows_affected())
                .map_err(repository_sqlx_error),
        }
    }
}

impl ReadOnlyRepositoryBundle {
    /// Read public Events newest-first by projection arrival sequence.
    pub async fn events(
        &self,
        filter: EventFilter,
        after: Option<i64>,
        limit: i64,
    ) -> Result<Vec<EventProjectionRow>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => events_postgres(pool, filter, after, limit).await,
            BackendPool::Sqlite(pool) => events_sqlite(pool, filter, after, limit).await,
        }
    }
    /// Select one authoritative Tenant Event projection row by full UUID.
    pub async fn event(
        &self,
        event_id: Uuid,
    ) -> Result<Option<EventProjectionRow>, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT seq, id, ts, event_type, payload FROM events WHERE id = $1",
                )
                .bind(event_id)
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?;
                Ok(row.map(|row| EventProjectionRow {
                    seq: row.get("seq"),
                    id: row.get("id"),
                    ts: row.get("ts"),
                    event_type: row.get("event_type"),
                    payload: row.get("payload"),
                }))
            }
            BackendPool::Sqlite(pool) => {
                let row: Option<(i64, String, i64, String, String)> = sqlx::query_as(
                    "SELECT seq, id, ts, event_type, payload FROM events WHERE id = ?1",
                )
                .bind(encode_uuid(event_id))
                .fetch_optional(pool)
                .await
                .map_err(repository_sqlx_error)?;
                row.map(decode_sqlite_event).transpose()
            }
        }
    }

    /// Resolve all retained Workflow-instance and Task-instance decoration for
    /// an Event page. Each non-empty identity class costs exactly one set query;
    /// matching Workflow definitions are joined by the archived version rather
    /// than falling forward to a newer definition.
    pub async fn event_decorations(
        &self,
        workflow_instance_ids: &[Uuid],
        task_instance_ids: &[Uuid],
    ) -> Result<EventDecorationBatch, RepositoryError> {
        let task_instances = if task_instance_ids.is_empty() {
            Vec::new()
        } else {
            match &self.pool {
                BackendPool::Postgres(pool) => {
                    event_task_decorations_postgres(pool, task_instance_ids).await?
                }
                BackendPool::Sqlite(pool) => {
                    event_task_decorations_sqlite(pool, task_instance_ids).await?
                }
            }
        };
        let workflow_ids = workflow_instance_ids
            .iter()
            .copied()
            .chain(task_instances.iter().map(|task| task.workflow_instance_id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let workflow_instances = if workflow_ids.is_empty() {
            Vec::new()
        } else {
            match &self.pool {
                BackendPool::Postgres(pool) => {
                    event_workflow_decorations_postgres(pool, &workflow_ids).await?
                }
                BackendPool::Sqlite(pool) => {
                    event_workflow_decorations_sqlite(pool, &workflow_ids).await?
                }
            }
        };
        Ok(EventDecorationBatch {
            workflow_instances,
            task_instances,
            query_count: usize::from(!task_instance_ids.is_empty())
                + usize::from(!workflow_ids.is_empty()),
        })
    }

    /// Count public Events under the same filter used by [`Self::events`].
    pub async fn event_count(&self, filter: EventFilter) -> Result<i64, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => event_count_postgres(pool, filter).await,
            BackendPool::Sqlite(pool) => event_count_sqlite(pool, filter).await,
        }
    }

    /// Read one fixed 200-row page from a stable high-water snapshot.
    pub async fn event_history_page(
        &self,
        filter: &EventHistoryFilter,
        cursor: Option<EventPageCursor>,
    ) -> Result<EventHistoryPage, RepositoryError> {
        match &self.pool {
            BackendPool::Postgres(pool) => history_page_postgres(pool, filter, cursor).await,
            BackendPool::Sqlite(pool) => history_page_sqlite(pool, filter, cursor).await,
        }
    }
}

async fn archive_cursor_postgres(
    pool: &PgPool,
) -> Result<Option<EventArchiveCursor>, RepositoryError> {
    sqlx::query("SELECT archived_at, id FROM events ORDER BY archived_at DESC, id DESC LIMIT 1")
        .fetch_optional(pool)
        .await
        .map_err(repository_sqlx_error)
        .map(|row| {
            row.map(|row| EventArchiveCursor {
                archived_at: row.get("archived_at"),
                id: row.get("id"),
            })
        })
}

async fn archive_cursor_sqlite(
    pool: &SqlitePool,
) -> Result<Option<EventArchiveCursor>, RepositoryError> {
    let row: Option<(i64, String)> = sqlx::query_as(
        "SELECT archived_at, id FROM events ORDER BY archived_at DESC, id DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?;
    row.map(|(archived_at, id)| {
        Ok(EventArchiveCursor {
            archived_at: decode_timestamp(archived_at).map_err(corrupt_value)?,
            id: decode_uuid(&id).map_err(corrupt_value)?,
        })
    })
    .transpose()
}

async fn insert_page_postgres(
    pool: &PgPool,
    events: &[ResolvedEventProjection],
) -> Result<u64, RepositoryError> {
    let mut transaction = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query("LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    let mut next_seq: i64 = sqlx::query_scalar(
        "SELECT GREATEST(\
             COALESCE(MAX(seq), 0), \
             (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM events_seq_seq)\
         ) + 1 FROM events",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(repository_sqlx_error)?;
    let mut inserted = 0;
    for projection in events {
        let event = &projection.event;
        let result = sqlx::query(
            "INSERT INTO events (seq, id, ts, event_type, payload, archived_at) \
             SELECT $1, $2, $3, $4, $5, $6 \
             WHERE NOT EXISTS (SELECT 1 FROM events WHERE id = $2)",
        )
        .bind(next_seq)
        .bind(event.id)
        .bind(event.ts)
        .bind(&event.event_type)
        .bind(&event.payload)
        .bind(event.archived_at)
        .execute(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
        if let Some(link) = activity_effect_link(event) {
            correlate_activity_event_postgres(&mut transaction, event, link).await?;
        }
        if result.rows_affected() == 1 {
            insert_context_postgres(&mut transaction, event.id, &projection.context).await?;
            inserted += 1;
            next_seq += 1;
        }
    }
    if inserted > 0 {
        sqlx::query_scalar::<_, i64>(
            "SELECT setval(pg_get_serial_sequence('events', 'seq'), (SELECT MAX(seq) FROM events), true)",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    }
    transaction.commit().await.map_err(repository_sqlx_error)?;
    Ok(inserted)
}

async fn insert_page_sqlite(
    pool: &SqlitePool,
    events: &[ResolvedEventProjection],
) -> Result<u64, RepositoryError> {
    let mut connection = pool.acquire().await.map_err(repository_sqlx_error)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *connection)
        .await
        .map_err(repository_sqlx_error)?;
    let result = insert_page_sqlite_transaction(&mut connection, events).await;
    match result {
        Ok(inserted) => {
            sqlx::query("COMMIT")
                .execute(&mut *connection)
                .await
                .map_err(repository_sqlx_error)?;
            Ok(inserted)
        }
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *connection).await;
            Err(error)
        }
    }
}

async fn insert_page_sqlite_transaction(
    connection: &mut sqlx::SqliteConnection,
    events: &[ResolvedEventProjection],
) -> Result<u64, RepositoryError> {
    let mut next_seq: i64 = sqlx::query_scalar(
        "SELECT MAX(\
             COALESCE((SELECT MAX(seq) FROM events), 0), \
             COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'events'), 0)\
         ) + 1",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(repository_sqlx_error)?;
    let mut inserted = 0;
    for projection in events {
        let event = &projection.event;
        let result = sqlx::query(
            "INSERT INTO events (seq, id, ts, event_type, payload, archived_at) \
             SELECT ?1, ?2, ?3, ?4, ?5, ?6 \
             WHERE NOT EXISTS (SELECT 1 FROM events WHERE id = ?2)",
        )
        .bind(next_seq)
        .bind(encode_uuid(event.id))
        .bind(encode_timestamp(event.ts))
        .bind(&event.event_type)
        .bind(encode_json(&event.payload))
        .bind(encode_timestamp(event.archived_at))
        .execute(&mut *connection)
        .await
        .map_err(repository_sqlx_error)?;
        if let Some(link) = activity_effect_link(event) {
            correlate_activity_event_sqlite(connection, event, link).await?;
        }
        if result.rows_affected() == 1 {
            insert_context_sqlite(connection, event.id, &projection.context).await?;
            inserted += 1;
            next_seq += 1;
        }
    }
    Ok(inserted)
}

async fn correlate_activity_event_postgres(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    event: &EventProjectionInput,
    link: ActivityApplyingEvent,
) -> Result<(), RepositoryError> {
    let signal_id = match link {
        ActivityApplyingEvent::WorkflowInstanceCreated {
            signal_id,
            workflow_instance_id,
        } => {
            sqlx::query(
                "WITH instance_workflow AS (\
                   SELECT workflow_id FROM workflow_instances WHERE id = $2 LIMIT 1\
                 ), authoritative_event AS (\
                   SELECT id, ts FROM events WHERE id = $3 \
                     AND event_type = 'WorkflowInstanceCreated' \
                     AND payload->'WorkflowInstanceCreated'->>'originating_signal_id' = $1::text \
                     AND payload->'WorkflowInstanceCreated'->>'workflow_instance_id' = $2::text\
                 ), candidate AS (\
                   SELECT e.effect_key FROM activity_signal_effects e \
                   WHERE e.signal_id = $1 AND e.kind IN ('Trigger', 'ReplayTrigger') \
                     AND e.server_event_id IS NULL \
                     AND (\
                       e.workflow_instance_id = $2 \
                       OR (e.workflow_instance_id IS NULL AND (\
                         e.workflow_id = (SELECT workflow_id FROM instance_workflow) \
                         OR ((SELECT workflow_id FROM instance_workflow) IS NULL AND (\
                           SELECT COUNT(*) FROM activity_signal_effects unresolved \
                           WHERE unresolved.signal_id = $1 \
                             AND unresolved.kind IN ('Trigger', 'ReplayTrigger') \
                             AND unresolved.server_event_id IS NULL\
                         ) = 1)\
                       ))\
                     ) \
                   ORDER BY (e.workflow_instance_id = $2) DESC, \
                            (e.workflow_id = (SELECT workflow_id FROM instance_workflow)) DESC, \
                            e.effect_key LIMIT 1\
                 ) \
                 UPDATE activity_signal_effects e SET workflow_instance_id = $2, \
                   server_event_id = authoritative_event.id, \
                   server_event_occurred_at = authoritative_event.ts, \
                   authoritative_evidence_count = 1 \
                 FROM candidate, authoritative_event \
                 WHERE e.signal_id = $1 AND e.effect_key = candidate.effect_key",
            )
            .bind(signal_id)
            .bind(workflow_instance_id)
            .bind(event.id)
            .execute(&mut **transaction)
            .await
            .map_err(repository_sqlx_error)?;
            signal_id
        }
        ActivityApplyingEvent::GateOutcome {
            signal_id,
            workflow_instance_id,
            edge_id,
        } => {
            sqlx::query(
                "UPDATE activity_signal_effects SET server_event_id = $4, \
                   server_event_occurred_at = (SELECT ts FROM events WHERE id = $4), \
                   authoritative_evidence_count = 1 \
                 WHERE signal_id = $1 AND kind = 'GateOutcome' \
                   AND workflow_instance_id = $2 AND edge_id = $3 AND server_event_id IS NULL \
                   AND EXISTS (SELECT 1 FROM events WHERE id = $4 AND event_type = 'GateOutcome' \
                     AND payload->'GateOutcome'->>'signal_id' = $1::text \
                     AND payload->'GateOutcome'->>'workflow_instance_id' = $2::text \
                     AND payload->'GateOutcome'->>'edge_id' = $3::text)",
            )
            .bind(signal_id)
            .bind(workflow_instance_id)
            .bind(edge_id)
            .bind(event.id)
            .execute(&mut **transaction)
            .await
            .map_err(repository_sqlx_error)?;
            signal_id
        }
    };
    sqlx::query(
        "UPDATE activity_signals s SET applied_effect_count = evidence.applied, \
           state = CASE \
             WHEN s.expected_effect_count = evidence.planned AND evidence.planned > 0 \
               AND evidence.planned = evidence.applied THEN 'Settled' \
             ELSE s.state END, \
           result = CASE \
             WHEN s.expected_effect_count = evidence.planned AND evidence.planned > 0 \
               AND evidence.planned = evidence.applied THEN 'Applied' \
             ELSE s.result END \
         FROM (SELECT COUNT(*) AS planned, \
                      COUNT(*) FILTER (WHERE server_event_id IS NOT NULL OR authoritative_evidence_count > 0) AS applied \
               FROM activity_signal_effects WHERE signal_id = $1) evidence \
         WHERE s.signal_id = $1",
    )
    .bind(signal_id)
    .execute(&mut **transaction)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn correlate_activity_event_sqlite(
    connection: &mut sqlx::SqliteConnection,
    event: &EventProjectionInput,
    link: ActivityApplyingEvent,
) -> Result<(), RepositoryError> {
    let signal_id = match link {
        ActivityApplyingEvent::WorkflowInstanceCreated {
            signal_id,
            workflow_instance_id,
        } => {
            let signal = encode_uuid(signal_id);
            let instance = encode_uuid(workflow_instance_id);
            sqlx::query(
                "UPDATE activity_signal_effects SET workflow_instance_id = ?2, \
                   server_event_id = ?3, \
                   server_event_occurred_at = (SELECT ts FROM events WHERE id = ?3), \
                   authoritative_evidence_count = 1 \
                 WHERE signal_id = ?1 AND effect_key = (\
                   SELECT e.effect_key FROM activity_signal_effects e \
                   WHERE e.signal_id = ?1 AND e.kind IN ('Trigger', 'ReplayTrigger') \
                     AND e.server_event_id IS NULL \
                     AND (\
                       e.workflow_instance_id = ?2 \
                       OR (e.workflow_instance_id IS NULL AND (\
                         e.workflow_id = (SELECT workflow_id FROM workflow_instances WHERE id = ?2 LIMIT 1) \
                         OR ((SELECT workflow_id FROM workflow_instances WHERE id = ?2 LIMIT 1) IS NULL \
                           AND (SELECT COUNT(*) FROM activity_signal_effects unresolved \
                                WHERE unresolved.signal_id = ?1 \
                                  AND unresolved.kind IN ('Trigger', 'ReplayTrigger') \
                                  AND unresolved.server_event_id IS NULL) = 1)\
                       ))\
                     ) \
                   ORDER BY (e.workflow_instance_id = ?2) DESC, \
                            (e.workflow_id = (SELECT workflow_id FROM workflow_instances WHERE id = ?2 LIMIT 1)) DESC, \
                            e.effect_key LIMIT 1\
                 ) AND EXISTS (SELECT 1 FROM events WHERE id = ?3 \
                   AND event_type = 'WorkflowInstanceCreated' \
                   AND json_extract(payload, '$.WorkflowInstanceCreated.originating_signal_id') = ?1 \
                   AND json_extract(payload, '$.WorkflowInstanceCreated.workflow_instance_id') = ?2)",
            )
            .bind(&signal)
            .bind(instance)
            .bind(encode_uuid(event.id))
            .execute(&mut *connection)
            .await
            .map_err(repository_sqlx_error)?;
            signal_id
        }
        ActivityApplyingEvent::GateOutcome {
            signal_id,
            workflow_instance_id,
            edge_id,
        } => {
            sqlx::query(
                "UPDATE activity_signal_effects SET server_event_id = ?4, \
                   server_event_occurred_at = (SELECT ts FROM events WHERE id = ?4), \
                   authoritative_evidence_count = 1 \
                 WHERE signal_id = ?1 AND kind = 'GateOutcome' \
                   AND workflow_instance_id = ?2 AND edge_id = ?3 AND server_event_id IS NULL \
                   AND EXISTS (SELECT 1 FROM events WHERE id = ?4 AND event_type = 'GateOutcome' \
                     AND json_extract(payload, '$.GateOutcome.signal_id') = ?1 \
                     AND json_extract(payload, '$.GateOutcome.workflow_instance_id') = ?2 \
                     AND json_extract(payload, '$.GateOutcome.edge_id') = ?3)",
            )
            .bind(encode_uuid(signal_id))
            .bind(encode_uuid(workflow_instance_id))
            .bind(encode_uuid(edge_id))
            .bind(encode_uuid(event.id))
            .execute(&mut *connection)
            .await
            .map_err(repository_sqlx_error)?;
            signal_id
        }
    };
    let signal = encode_uuid(signal_id);
    sqlx::query(
        "UPDATE activity_signals SET \
           applied_effect_count = (SELECT COUNT(*) FROM activity_signal_effects \
             WHERE signal_id = ?1 AND (server_event_id IS NOT NULL OR authoritative_evidence_count > 0)), \
           state = CASE \
             WHEN expected_effect_count > 0 \
               AND expected_effect_count = (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1) \
               AND expected_effect_count = (SELECT COUNT(*) FROM activity_signal_effects \
                 WHERE signal_id = ?1 AND (server_event_id IS NOT NULL OR authoritative_evidence_count > 0)) \
             THEN 'Settled' ELSE state END, \
           result = CASE \
             WHEN expected_effect_count > 0 \
               AND expected_effect_count = (SELECT COUNT(*) FROM activity_signal_effects WHERE signal_id = ?1) \
               AND expected_effect_count = (SELECT COUNT(*) FROM activity_signal_effects \
                 WHERE signal_id = ?1 AND (server_event_id IS NOT NULL OR authoritative_evidence_count > 0)) \
             THEN 'Applied' ELSE result END \
         WHERE signal_id = ?1",
    )
    .bind(signal)
    .execute(&mut *connection)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn events_postgres(
    pool: &PgPool,
    filter: EventFilter,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<EventProjectionRow>, RepositoryError> {
    let rows = match filter {
        EventFilter::All => {
            sqlx::query(
                "SELECT seq, id, ts, event_type, payload FROM events \
                 WHERE ($1::bigint IS NULL OR seq > $1) ORDER BY seq DESC LIMIT $2",
            )
            .bind(after)
            .bind(limit)
            .fetch_all(pool)
            .await
        }
        EventFilter::WorkflowInstance(id) => {
            sqlx::query(
                "SELECT e.seq, e.id, e.ts, e.event_type, e.payload \
                 FROM events e JOIN event_context c ON c.event_id = e.id \
                 WHERE ($1::bigint IS NULL OR e.seq > $1) \
                   AND c.workflow_instance_id = $3 \
                 ORDER BY e.seq DESC LIMIT $2",
            )
            .bind(after)
            .bind(limit)
            .bind(id)
            .fetch_all(pool)
            .await
        }
        EventFilter::TaskInstance(id) => {
            sqlx::query(
                "SELECT e.seq, e.id, e.ts, e.event_type, e.payload \
                 FROM events e JOIN event_context c ON c.event_id = e.id \
                 WHERE ($1::bigint IS NULL OR e.seq > $1) \
                   AND c.task_instance_id = $3 \
                 ORDER BY e.seq DESC LIMIT $2",
            )
            .bind(after)
            .bind(limit)
            .bind(id)
            .fetch_all(pool)
            .await
        }
    }
    .map_err(repository_sqlx_error)?;
    Ok(rows
        .into_iter()
        .map(|row| EventProjectionRow {
            seq: row.get("seq"),
            id: row.get("id"),
            ts: row.get("ts"),
            event_type: row.get("event_type"),
            payload: row.get("payload"),
        })
        .collect())
}

async fn events_sqlite(
    pool: &SqlitePool,
    filter: EventFilter,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<EventProjectionRow>, RepositoryError> {
    let rows: Vec<(i64, String, i64, String, String)> = match filter {
        EventFilter::All => {
            sqlx::query_as(
                "SELECT seq, id, ts, event_type, payload FROM events \
                 WHERE (?1 IS NULL OR seq > ?1) ORDER BY seq DESC LIMIT ?2",
            )
            .bind(after)
            .bind(limit)
            .fetch_all(pool)
            .await
        }
        EventFilter::WorkflowInstance(id) => {
            sqlx::query_as(
                "SELECT e.seq, e.id, e.ts, e.event_type, e.payload \
                 FROM events e JOIN event_context c ON c.event_id = e.id \
                 WHERE (?1 IS NULL OR e.seq > ?1) \
                   AND c.workflow_instance_id = ?3 \
                 ORDER BY e.seq DESC LIMIT ?2",
            )
            .bind(after)
            .bind(limit)
            .bind(encode_uuid(id))
            .fetch_all(pool)
            .await
        }
        EventFilter::TaskInstance(id) => {
            sqlx::query_as(
                "SELECT e.seq, e.id, e.ts, e.event_type, e.payload \
                 FROM events e JOIN event_context c ON c.event_id = e.id \
                 WHERE (?1 IS NULL OR e.seq > ?1) \
                   AND c.task_instance_id = ?3 \
                 ORDER BY e.seq DESC LIMIT ?2",
            )
            .bind(after)
            .bind(limit)
            .bind(encode_uuid(id))
            .fetch_all(pool)
            .await
        }
    }
    .map_err(repository_sqlx_error)?;
    rows.into_iter().map(decode_sqlite_event).collect()
}

async fn event_workflow_decorations_postgres(
    pool: &PgPool,
    ids: &[Uuid],
) -> Result<Vec<EventWorkflowDecoration>, RepositoryError> {
    type Row = (Uuid, Uuid, i64, String, Option<String>, Option<Value>);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT wi.id, wi.workflow_id, \
                (wi.instance->>'workflow_version')::bigint, wi.name, w.name, w.definition \
         FROM workflow_instances wi \
         LEFT JOIN workflows w ON w.id = wi.workflow_id \
          AND w.version = (wi.instance->>'workflow_version')::bigint \
         WHERE wi.id = ANY($1) ORDER BY wi.id",
    )
    .bind(ids)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    rows.into_iter()
        .map(
            |(
                workflow_instance_id,
                workflow_id,
                workflow_version,
                instance_name,
                workflow_name,
                definition,
            )| {
                Ok(EventWorkflowDecoration {
                    workflow_instance_id,
                    workflow_id,
                    workflow_version,
                    workflow_instance_name: nonempty(instance_name),
                    workflow_name: workflow_name.and_then(nonempty),
                    task_names: definition_task_names(definition)?,
                })
            },
        )
        .collect()
}

async fn event_workflow_decorations_sqlite(
    pool: &SqlitePool,
    ids: &[Uuid],
) -> Result<Vec<EventWorkflowDecoration>, RepositoryError> {
    type Row = (String, String, i64, String, Option<String>, Option<String>);
    let encoded_ids = serde_json::to_string(&ids.iter().map(Uuid::to_string).collect::<Vec<_>>())
        .expect("UUID arrays serialize");
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT wi.id, wi.workflow_id, \
                json_extract(wi.instance, '$.workflow_version'), wi.name, w.name, w.definition \
         FROM workflow_instances wi \
         LEFT JOIN workflows w ON w.id = wi.workflow_id \
          AND w.version = json_extract(wi.instance, '$.workflow_version') \
         WHERE wi.id IN (SELECT value FROM json_each(?1)) ORDER BY wi.id",
    )
    .bind(encoded_ids)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    rows.into_iter()
        .map(
            |(
                workflow_instance_id,
                workflow_id,
                workflow_version,
                instance_name,
                workflow_name,
                definition,
            )| {
                Ok(EventWorkflowDecoration {
                    workflow_instance_id: decode_uuid(&workflow_instance_id)
                        .map_err(corrupt_value)?,
                    workflow_id: decode_uuid(&workflow_id).map_err(corrupt_value)?,
                    workflow_version,
                    workflow_instance_name: nonempty(instance_name),
                    workflow_name: workflow_name.and_then(nonempty),
                    task_names: definition_task_names(
                        definition
                            .map(|value| decode_json(&value).map_err(corrupt_value))
                            .transpose()?,
                    )?,
                })
            },
        )
        .collect()
}

async fn event_task_decorations_postgres(
    pool: &PgPool,
    ids: &[Uuid],
) -> Result<Vec<EventTaskDecoration>, RepositoryError> {
    type Row = (Uuid, Uuid, Uuid, Uuid, String, String);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT ti.id, ti.workflow_instance_id, ti.workflow_id, ti.task_id, ti.name, wi.name \
         FROM task_instances ti \
         JOIN workflow_instances wi ON wi.id = ti.workflow_instance_id \
         WHERE ti.id = ANY($1) ORDER BY ti.id",
    )
    .bind(ids)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    Ok(rows
        .into_iter()
        .map(
            |(
                task_instance_id,
                workflow_instance_id,
                workflow_id,
                task_id,
                task_name,
                instance_name,
            )| EventTaskDecoration {
                task_instance_id,
                workflow_instance_id,
                workflow_id,
                task_id,
                task_instance_name: nonempty(task_name),
                workflow_instance_name: nonempty(instance_name),
            },
        )
        .collect())
}

async fn event_task_decorations_sqlite(
    pool: &SqlitePool,
    ids: &[Uuid],
) -> Result<Vec<EventTaskDecoration>, RepositoryError> {
    type Row = (String, String, String, String, String, String);
    let encoded_ids = serde_json::to_string(&ids.iter().map(Uuid::to_string).collect::<Vec<_>>())
        .expect("UUID arrays serialize");
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT ti.id, ti.workflow_instance_id, ti.workflow_id, ti.task_id, ti.name, wi.name \
         FROM task_instances ti \
         JOIN workflow_instances wi ON wi.id = ti.workflow_instance_id \
         WHERE ti.id IN (SELECT value FROM json_each(?1)) ORDER BY ti.id",
    )
    .bind(encoded_ids)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    rows.into_iter()
        .map(
            |(
                task_instance_id,
                workflow_instance_id,
                workflow_id,
                task_id,
                task_name,
                instance_name,
            )| {
                Ok(EventTaskDecoration {
                    task_instance_id: decode_uuid(&task_instance_id).map_err(corrupt_value)?,
                    workflow_instance_id: decode_uuid(&workflow_instance_id)
                        .map_err(corrupt_value)?,
                    workflow_id: decode_uuid(&workflow_id).map_err(corrupt_value)?,
                    task_id: decode_uuid(&task_id).map_err(corrupt_value)?,
                    task_instance_name: nonempty(task_name),
                    workflow_instance_name: nonempty(instance_name),
                })
            },
        )
        .collect()
}

fn nonempty(value: String) -> Option<String> {
    (!value.trim().is_empty()).then_some(value)
}

fn definition_task_names(
    definition: Option<Value>,
) -> Result<HashMap<Uuid, String>, RepositoryError> {
    let Some(definition) = definition else {
        return Ok(HashMap::new());
    };
    let definition: wf::WorkflowDefinition =
        serde_json::from_value(definition).map_err(corrupt_value)?;
    definition
        .tasks
        .into_iter()
        .filter(|task| !task.name.trim().is_empty())
        .map(|task| {
            let id = decode_uuid(&task.id).map_err(corrupt_value)?;
            Ok((id, task.name))
        })
        .collect()
}

async fn event_count_postgres(pool: &PgPool, filter: EventFilter) -> Result<i64, RepositoryError> {
    let result = match filter {
        EventFilter::All => {
            sqlx::query_scalar("SELECT COUNT(*) FROM events")
                .fetch_one(pool)
                .await
        }
        EventFilter::WorkflowInstance(id) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM events e \
                 JOIN event_context c ON c.event_id = e.id \
                 WHERE c.workflow_instance_id = $1",
            )
            .bind(id)
            .fetch_one(pool)
            .await
        }
        EventFilter::TaskInstance(id) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM events e \
                 JOIN event_context c ON c.event_id = e.id \
                 WHERE c.task_instance_id = $1",
            )
            .bind(id)
            .fetch_one(pool)
            .await
        }
    };
    result.map_err(repository_sqlx_error)
}

async fn event_count_sqlite(
    pool: &SqlitePool,
    filter: EventFilter,
) -> Result<i64, RepositoryError> {
    let result = match filter {
        EventFilter::All => {
            sqlx::query_scalar("SELECT COUNT(*) FROM events")
                .fetch_one(pool)
                .await
        }
        EventFilter::WorkflowInstance(id) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM events e \
                 JOIN event_context c ON c.event_id = e.id \
                 WHERE c.workflow_instance_id = ?1",
            )
            .bind(encode_uuid(id))
            .fetch_one(pool)
            .await
        }
        EventFilter::TaskInstance(id) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM events e \
                 JOIN event_context c ON c.event_id = e.id \
                 WHERE c.task_instance_id = ?1",
            )
            .bind(encode_uuid(id))
            .fetch_one(pool)
            .await
        }
    };
    result.map_err(repository_sqlx_error)
}

async fn event_entity_contexts_postgres(
    pool: &PgPool,
    workflow_instance_ids: &[Uuid],
    task_instance_ids: &[Uuid],
) -> Result<EventEntityContexts, RepositoryError> {
    let workflow_instances = if workflow_instance_ids.is_empty() {
        Vec::new()
    } else {
        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT id, workflow_id FROM workflow_instances WHERE id IN (",
        );
        let mut ids = query.separated(", ");
        for id in workflow_instance_ids {
            ids.push_bind(*id);
        }
        ids.push_unseparated(")");
        query
            .build()
            .fetch_all(pool)
            .await
            .map_err(repository_sqlx_error)?
            .into_iter()
            .map(|row| WorkflowInstanceEventContext {
                workflow_instance_id: row.get("id"),
                workflow_id: row.get("workflow_id"),
            })
            .collect()
    };
    let task_instances = if task_instance_ids.is_empty() {
        Vec::new()
    } else {
        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT id, workflow_instance_id, workflow_id FROM task_instances WHERE id IN (",
        );
        let mut ids = query.separated(", ");
        for id in task_instance_ids {
            ids.push_bind(*id);
        }
        ids.push_unseparated(")");
        query
            .build()
            .fetch_all(pool)
            .await
            .map_err(repository_sqlx_error)?
            .into_iter()
            .map(|row| TaskInstanceEventContext {
                task_instance_id: row.get("id"),
                workflow_instance_id: row.get("workflow_instance_id"),
                workflow_id: row.get("workflow_id"),
            })
            .collect()
    };
    Ok(EventEntityContexts {
        workflow_instances,
        task_instances,
    })
}

async fn event_entity_contexts_sqlite(
    pool: &SqlitePool,
    workflow_instance_ids: &[Uuid],
    task_instance_ids: &[Uuid],
) -> Result<EventEntityContexts, RepositoryError> {
    let workflow_instances = if workflow_instance_ids.is_empty() {
        Vec::new()
    } else {
        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT id, workflow_id FROM workflow_instances WHERE id IN (",
        );
        let mut ids = query.separated(", ");
        for id in workflow_instance_ids {
            ids.push_bind(encode_uuid(*id));
        }
        ids.push_unseparated(")");
        query
            .build()
            .fetch_all(pool)
            .await
            .map_err(repository_sqlx_error)?
            .into_iter()
            .map(|row| {
                Ok(WorkflowInstanceEventContext {
                    workflow_instance_id: decode_uuid(row.get("id")).map_err(corrupt_value)?,
                    workflow_id: decode_uuid(row.get("workflow_id")).map_err(corrupt_value)?,
                })
            })
            .collect::<Result<Vec<_>, RepositoryError>>()?
    };
    let task_instances = if task_instance_ids.is_empty() {
        Vec::new()
    } else {
        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT id, workflow_instance_id, workflow_id FROM task_instances WHERE id IN (",
        );
        let mut ids = query.separated(", ");
        for id in task_instance_ids {
            ids.push_bind(encode_uuid(*id));
        }
        ids.push_unseparated(")");
        query
            .build()
            .fetch_all(pool)
            .await
            .map_err(repository_sqlx_error)?
            .into_iter()
            .map(|row| {
                Ok(TaskInstanceEventContext {
                    task_instance_id: decode_uuid(row.get("id")).map_err(corrupt_value)?,
                    workflow_instance_id: decode_uuid(row.get("workflow_instance_id"))
                        .map_err(corrupt_value)?,
                    workflow_id: decode_uuid(row.get("workflow_id")).map_err(corrupt_value)?,
                })
            })
            .collect::<Result<Vec<_>, RepositoryError>>()?
    };
    Ok(EventEntityContexts {
        workflow_instances,
        task_instances,
    })
}

async fn backfill_page_postgres(
    pool: &PgPool,
) -> Result<Option<EventContextBackfillPage>, RepositoryError> {
    let (status, archived_at, event_id): (String, Option<DateTime<Utc>>, Option<Uuid>) =
        sqlx::query_as(
            "SELECT status, archived_at, event_id FROM event_context_backfill_state WHERE singleton = 1",
        )
        .fetch_one(pool)
        .await
        .map_err(repository_sqlx_error)?;
    if status == "Complete" {
        return Ok(None);
    }
    let checkpoint =
        archived_at
            .zip(event_id)
            .map(|(archived_at, event_id)| EventContextBackfillCheckpoint {
                archived_at,
                event_id,
            });
    let rows = sqlx::query(
        "SELECT e.id, e.ts, e.event_type, e.payload, e.archived_at \
         FROM events e LEFT JOIN event_context c ON c.event_id = e.id \
         WHERE c.event_id IS NULL \
           AND ($1::timestamptz IS NULL OR (e.archived_at, e.id) > ($1, $2)) \
         ORDER BY e.archived_at ASC, e.id ASC LIMIT $3",
    )
    .bind(checkpoint.map(|value| value.archived_at))
    .bind(checkpoint.map(|value| value.event_id))
    .bind(EVENT_CONTEXT_BACKFILL_PAGE_SIZE)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?
    .into_iter()
    .map(|row| EventProjectionInput {
        id: row.get("id"),
        ts: row.get("ts"),
        event_type: row.get("event_type"),
        payload: row.get("payload"),
        archived_at: row.get("archived_at"),
    })
    .collect();
    Ok(Some(EventContextBackfillPage {
        events: rows,
        checkpoint,
    }))
}

async fn backfill_page_sqlite(
    pool: &SqlitePool,
) -> Result<Option<EventContextBackfillPage>, RepositoryError> {
    let (status, archived_at, event_id): (String, Option<i64>, Option<String>) =
        sqlx::query_as(
            "SELECT status, archived_at, event_id FROM event_context_backfill_state WHERE singleton = 1",
        )
        .fetch_one(pool)
        .await
        .map_err(repository_sqlx_error)?;
    if status == "Complete" {
        return Ok(None);
    }
    let checkpoint = archived_at
        .zip(event_id)
        .map(|(archived_at, event_id)| {
            Ok(EventContextBackfillCheckpoint {
                archived_at: decode_timestamp(archived_at).map_err(corrupt_value)?,
                event_id: decode_uuid(&event_id).map_err(corrupt_value)?,
            })
        })
        .transpose()?;
    let rows: Vec<(String, i64, String, String, i64)> = sqlx::query_as(
        "SELECT e.id, e.ts, e.event_type, e.payload, e.archived_at \
         FROM events e LEFT JOIN event_context c ON c.event_id = e.id \
         WHERE c.event_id IS NULL \
           AND (?1 IS NULL OR e.archived_at > ?1 OR (e.archived_at = ?1 AND e.id > ?2)) \
         ORDER BY e.archived_at ASC, e.id ASC LIMIT ?3",
    )
    .bind(checkpoint.map(|value| encode_timestamp(value.archived_at)))
    .bind(checkpoint.map(|value| encode_uuid(value.event_id)))
    .bind(EVENT_CONTEXT_BACKFILL_PAGE_SIZE)
    .fetch_all(pool)
    .await
    .map_err(repository_sqlx_error)?;
    let events = rows
        .into_iter()
        .map(|(id, ts, event_type, payload, archived_at)| {
            Ok(EventProjectionInput {
                id: decode_uuid(&id).map_err(corrupt_value)?,
                ts: decode_timestamp(ts).map_err(corrupt_value)?,
                event_type,
                payload: decode_json(&payload).map_err(corrupt_value)?,
                archived_at: decode_timestamp(archived_at).map_err(corrupt_value)?,
            })
        })
        .collect::<Result<Vec<_>, RepositoryError>>()?;
    Ok(Some(EventContextBackfillPage { events, checkpoint }))
}

fn validate_resolved_backfill(
    page: &EventContextBackfillPage,
    resolved: &[ResolvedEventProjection],
) -> Result<Option<EventContextBackfillCheckpoint>, RepositoryError> {
    if page.events.len() != resolved.len()
        || page
            .events
            .iter()
            .zip(resolved)
            .any(|(event, resolved)| event.id != resolved.event.id)
    {
        return Err(corrupt_value(
            "Event context resolver changed the backfill batch identity or order",
        ));
    }
    Ok(resolved
        .last()
        .map(|resolved| EventContextBackfillCheckpoint {
            archived_at: resolved.event.archived_at,
            event_id: resolved.event.id,
        }))
}
async fn commit_backfill_page_postgres(
    pool: &PgPool,
    page: &EventContextBackfillPage,
    resolved: &[ResolvedEventProjection],
) -> Result<(), RepositoryError> {
    let next = validate_resolved_backfill(page, resolved)?;
    let mut transaction = pool.begin().await.map_err(repository_sqlx_error)?;
    let (status, archived_at, event_id): (String, Option<DateTime<Utc>>, Option<Uuid>) =
        sqlx::query_as(
            "SELECT status, archived_at, event_id FROM event_context_backfill_state \
             WHERE singleton = 1 FOR UPDATE",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    if status == "Complete" {
        transaction.commit().await.map_err(repository_sqlx_error)?;
        return Ok(());
    }
    let current =
        archived_at
            .zip(event_id)
            .map(|(archived_at, event_id)| EventContextBackfillCheckpoint {
                archived_at,
                event_id,
            });
    if current != page.checkpoint {
        transaction.commit().await.map_err(repository_sqlx_error)?;
        return Ok(());
    }
    for projection in resolved {
        insert_context_postgres(&mut transaction, projection.event.id, &projection.context).await?;
    }
    if let Some(next) = next {
        sqlx::query(
            "UPDATE event_context_backfill_state SET archived_at = $1, event_id = $2 \
             WHERE singleton = 1",
        )
        .bind(next.archived_at)
        .bind(next.event_id)
        .execute(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    } else {
        let missing: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM events e LEFT JOIN event_context c ON c.event_id = e.id \
             WHERE c.event_id IS NULL",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
        if missing != 0 {
            return Err(RepositoryError::new(
                RepositoryErrorKind::Unavailable,
                EventContextBackfillPending,
            ));
        }
        sqlx::query(
            "UPDATE event_context_backfill_state SET status = 'Complete' WHERE singleton = 1",
        )
        .execute(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    }
    transaction.commit().await.map_err(repository_sqlx_error)
}

async fn commit_backfill_page_sqlite(
    pool: &SqlitePool,
    page: &EventContextBackfillPage,
    resolved: &[ResolvedEventProjection],
) -> Result<(), RepositoryError> {
    let next = validate_resolved_backfill(page, resolved)?;
    let mut connection = pool.acquire().await.map_err(repository_sqlx_error)?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *connection)
        .await
        .map_err(repository_sqlx_error)?;
    let result = async {
        let (status, archived_at, event_id): (String, Option<i64>, Option<String>) =
            sqlx::query_as(
                "SELECT status, archived_at, event_id FROM event_context_backfill_state \
                 WHERE singleton = 1",
            )
            .fetch_one(&mut *connection)
            .await
            .map_err(repository_sqlx_error)?;
        if status == "Complete" {
            return Ok(());
        }
        let current = archived_at
            .zip(event_id)
            .map(|(archived_at, event_id)| {
                Ok(EventContextBackfillCheckpoint {
                    archived_at: decode_timestamp(archived_at).map_err(corrupt_value)?,
                    event_id: decode_uuid(&event_id).map_err(corrupt_value)?,
                })
            })
            .transpose()?;
        if current != page.checkpoint {
            return Ok(());
        }
        for projection in resolved {
            insert_context_sqlite(&mut connection, projection.event.id, &projection.context)
                .await?;
        }
        if let Some(next) = next {
            sqlx::query(
                "UPDATE event_context_backfill_state SET archived_at = ?1, event_id = ?2 \
                 WHERE singleton = 1",
            )
            .bind(encode_timestamp(next.archived_at))
            .bind(encode_uuid(next.event_id))
            .execute(&mut *connection)
            .await
            .map_err(repository_sqlx_error)?;
        } else {
            let missing: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM events e LEFT JOIN event_context c ON c.event_id = e.id \
                 WHERE c.event_id IS NULL",
            )
            .fetch_one(&mut *connection)
            .await
            .map_err(repository_sqlx_error)?;
            if missing != 0 {
                return Err(RepositoryError::new(
                    RepositoryErrorKind::Unavailable,
                    EventContextBackfillPending,
                ));
            }
            sqlx::query(
                "UPDATE event_context_backfill_state SET status = 'Complete' WHERE singleton = 1",
            )
            .execute(&mut *connection)
            .await
            .map_err(repository_sqlx_error)?;
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => sqlx::query("COMMIT")
            .execute(&mut *connection)
            .await
            .map(|_| ())
            .map_err(repository_sqlx_error),
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *connection).await;
            Err(error)
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Event context backfill is not complete")]
struct EventContextBackfillPending;

async fn insert_context_postgres(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    event_id: Uuid,
    context: &EventContext,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO event_context (event_id, category, workflow_id, workflow_instance_id, \
         task_instance_id, edge_id, signal_id, patch_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (event_id) DO NOTHING",
    )
    .bind(event_id)
    .bind(context.category.map(EventCategory::as_str))
    .bind(context.workflow_id)
    .bind(context.workflow_instance_id)
    .bind(context.task_instance_id)
    .bind(context.edge_id)
    .bind(context.signal_id)
    .bind(context.patch_id)
    .execute(&mut **transaction)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

async fn insert_context_sqlite(
    connection: &mut sqlx::SqliteConnection,
    event_id: Uuid,
    context: &EventContext,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO event_context (event_id, category, workflow_id, workflow_instance_id, \
         task_instance_id, edge_id, signal_id, patch_id) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(event_id) DO NOTHING",
    )
    .bind(encode_uuid(event_id))
    .bind(context.category.map(EventCategory::as_str))
    .bind(context.workflow_id.map(encode_uuid))
    .bind(context.workflow_instance_id.map(encode_uuid))
    .bind(context.task_instance_id.map(encode_uuid))
    .bind(context.edge_id.map(encode_uuid))
    .bind(context.signal_id.map(encode_uuid))
    .bind(context.patch_id.map(encode_uuid))
    .execute(connection)
    .await
    .map(|_| ())
    .map_err(repository_sqlx_error)
}

fn derive_event_context(event: &EventProjectionInput) -> EventContext {
    EventContext {
        category: category_for_event_type(&event.event_type),
        workflow_id: find_uuid(&event.payload, "workflow_id").or_else(|| {
            matches!(
                event.event_type.as_str(),
                "WorkflowSubmitted" | "WorkflowActive" | "WorkflowInactive"
            )
            .then(|| find_uuid(&event.payload, "id"))
            .flatten()
        }),
        workflow_instance_id: find_uuid(&event.payload, "workflow_instance_id")
            .or_else(|| find_uuid(&event.payload, "provided_instance_id")),
        task_instance_id: find_uuid(&event.payload, "task_instance_id"),
        edge_id: find_uuid(&event.payload, "edge_id"),
        signal_id: find_uuid(&event.payload, "signal_id"),
        patch_id: find_uuid(&event.payload, "patch_id"),
    }
}

fn category_for_event_type(event_type: &str) -> Option<EventCategory> {
    match event_type {
        "CreateWorkflowInstance"
        | "CancelWorkflowInstance"
        | "WorkflowSubmitted"
        | "WorkflowActive"
        | "WorkflowInactive"
        | "WorkflowInstanceCreated"
        | "WorkflowTriggered"
        | "WorkflowCompleted"
        | "WorkflowFailed"
        | "WorkflowCancelled"
        | "WorkflowInstancePatched" => Some(EventCategory::Workflow),
        "TaskInstanceCreated"
        | "TaskQueued"
        | "TaskDelivered"
        | "TaskAssigned"
        | "TaskStarted"
        | "TaskCompleted"
        | "TaskFailed"
        | "TaskCancelled"
        | "TaskParked" => Some(EventCategory::Task),
        "GateDispatched" | "GateOutcome" | "GateTimeoutFired" => Some(EventCategory::Gate),
        "LoopActivated"
        | "LoopIterationAdvanced"
        | "LoopEntryCoalesced"
        | "LoopSucceeded"
        | "LoopFailed"
        | "LoopExhausted"
        | "LoopCancelled"
        | "LoopControlIgnored" => Some(EventCategory::Loop),
        _ => None,
    }
}

fn find_uuid(value: &Value, key: &str) -> Option<Uuid> {
    match value {
        Value::Object(object) => {
            if let Some(id) = object
                .get(key)
                .and_then(Value::as_str)
                .and_then(|id| Uuid::parse_str(id).ok())
            {
                return Some(id);
            }
            object.values().find_map(|value| find_uuid(value, key))
        }
        Value::Array(values) => values.iter().find_map(|value| find_uuid(value, key)),
        _ => None,
    }
}

fn attention_event_types(attention: &[EventAttention]) -> Vec<&'static str> {
    let mut event_types = Vec::new();
    for value in attention {
        let values: &[&str] = match value {
            EventAttention::Success => &["WorkflowCompleted", "TaskCompleted", "LoopSucceeded"],
            EventAttention::Failure => &[
                "WorkflowFailed",
                "TaskFailed",
                "GateTimeoutFired",
                "LoopFailed",
            ],
            EventAttention::Cancellation => &[
                "CancelWorkflowInstance",
                "WorkflowCancelled",
                "TaskCancelled",
                "LoopCancelled",
            ],
            EventAttention::Waiting => &["TaskParked", "GateDispatched"],
        };
        event_types.extend_from_slice(values);
    }
    event_types.sort_unstable();
    event_types.dedup();
    event_types
}

fn push_postgres_filters(
    query: &mut QueryBuilder<'_, Postgres>,
    filter: &EventHistoryFilter,
    high_water: i64,
) {
    query.push(" e.seq <= ").push_bind(high_water);
    if let Some(value) = filter.occurred_after {
        query.push(" AND e.ts >= ").push_bind(value);
    }
    if let Some(value) = filter.occurred_before {
        query.push(" AND e.ts < ").push_bind(value);
    }
    if !filter.categories.is_empty() {
        query.push(" AND c.category IN (");
        let mut values = query.separated(", ");
        for value in &filter.categories {
            values.push_bind(value.as_str());
        }
        values.push_unseparated(")");
    }
    if !filter.event_types.is_empty() {
        query.push(" AND e.event_type IN (");
        let mut values = query.separated(", ");
        for value in &filter.event_types {
            values.push_bind(value.clone());
        }
        values.push_unseparated(")");
    }
    let attention_types = attention_event_types(&filter.attention);
    if !attention_types.is_empty() {
        query.push(" AND e.event_type IN (");
        let mut values = query.separated(", ");
        for value in attention_types {
            values.push_bind(value);
        }
        values.push_unseparated(")");
    }
    for (column, value) in [
        ("c.workflow_id", filter.workflow_id),
        ("c.workflow_instance_id", filter.workflow_instance_id),
        ("c.task_instance_id", filter.task_instance_id),
        ("c.edge_id", filter.edge_id),
        ("c.signal_id", filter.signal_id),
        ("c.patch_id", filter.patch_id),
    ] {
        if let Some(value) = value {
            query
                .push(" AND ")
                .push(column)
                .push(" = ")
                .push_bind(value);
        }
    }
}

fn push_sqlite_filters(
    query: &mut QueryBuilder<'_, Sqlite>,
    filter: &EventHistoryFilter,
    high_water: i64,
) {
    query.push(" e.seq <= ").push_bind(high_water);
    if let Some(value) = filter.occurred_after {
        query
            .push(" AND e.ts >= ")
            .push_bind(encode_timestamp(value));
    }
    if let Some(value) = filter.occurred_before {
        query
            .push(" AND e.ts < ")
            .push_bind(encode_timestamp(value));
    }
    if !filter.categories.is_empty() {
        query.push(" AND c.category IN (");
        let mut values = query.separated(", ");
        for value in &filter.categories {
            values.push_bind(value.as_str());
        }
        values.push_unseparated(")");
    }
    if !filter.event_types.is_empty() {
        query.push(" AND e.event_type IN (");
        let mut values = query.separated(", ");
        for value in &filter.event_types {
            values.push_bind(value.clone());
        }
        values.push_unseparated(")");
    }
    let attention_types = attention_event_types(&filter.attention);
    if !attention_types.is_empty() {
        query.push(" AND e.event_type IN (");
        let mut values = query.separated(", ");
        for value in attention_types {
            values.push_bind(value);
        }
        values.push_unseparated(")");
    }
    for (column, value) in [
        ("c.workflow_id", filter.workflow_id),
        ("c.workflow_instance_id", filter.workflow_instance_id),
        ("c.task_instance_id", filter.task_instance_id),
        ("c.edge_id", filter.edge_id),
        ("c.signal_id", filter.signal_id),
        ("c.patch_id", filter.patch_id),
    ] {
        if let Some(value) = value {
            query
                .push(" AND ")
                .push(column)
                .push(" = ")
                .push_bind(encode_uuid(value));
        }
    }
}

async fn history_page_postgres(
    pool: &PgPool,
    filter: &EventHistoryFilter,
    cursor: Option<EventPageCursor>,
) -> Result<EventHistoryPage, RepositoryError> {
    let mut transaction = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    let ready: bool = sqlx::query_scalar(
        "SELECT status = 'Complete' FROM event_context_backfill_state WHERE singleton = 1",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(repository_sqlx_error)?;
    if !ready {
        return Err(RepositoryError::new(
            RepositoryErrorKind::Unavailable,
            EventContextBackfillPending,
        ));
    }
    let high_water = match cursor {
        Some(cursor) => cursor.snapshot_high_water,
        None => sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM events")
            .fetch_one(&mut *transaction)
            .await
            .map_err(repository_sqlx_error)?,
    };
    let mut count_query = QueryBuilder::<Postgres>::new(
        "SELECT COUNT(*) FROM events e JOIN event_context c ON c.event_id = e.id WHERE",
    );
    push_postgres_filters(&mut count_query, filter, high_water);
    let matching_count: i64 = count_query
        .build_query_scalar()
        .fetch_one(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;

    let mut rows_query = QueryBuilder::<Postgres>::new(
        "SELECT e.seq, e.id, e.ts, e.event_type, e.payload \
         FROM events e JOIN event_context c ON c.event_id = e.id WHERE",
    );
    push_postgres_filters(&mut rows_query, filter, high_water);
    if let Some(cursor) = cursor {
        match cursor.direction {
            EventPageDirection::Older => {
                rows_query.push(" AND e.seq < ").push_bind(cursor.boundary);
            }
            EventPageDirection::Newer => {
                rows_query.push(" AND e.seq > ").push_bind(cursor.boundary);
            }
        }
    }
    let ascending = matches!(
        cursor,
        Some(EventPageCursor {
            direction: EventPageDirection::Newer,
            ..
        })
    );
    rows_query
        .push(if ascending {
            " ORDER BY e.seq ASC LIMIT "
        } else {
            " ORDER BY e.seq DESC LIMIT "
        })
        .push_bind(EVENT_HISTORY_PAGE_SIZE + 1);
    let rows = rows_query
        .build()
        .fetch_all(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?
        .into_iter()
        .map(|row| EventProjectionRow {
            seq: row.get("seq"),
            id: row.get("id"),
            ts: row.get("ts"),
            event_type: row.get("event_type"),
            payload: row.get("payload"),
        })
        .collect();
    transaction.commit().await.map_err(repository_sqlx_error)?;
    Ok(finish_history_page(
        rows,
        matching_count,
        high_water,
        cursor,
    ))
}

async fn history_page_sqlite(
    pool: &SqlitePool,
    filter: &EventHistoryFilter,
    cursor: Option<EventPageCursor>,
) -> Result<EventHistoryPage, RepositoryError> {
    let mut transaction = pool.begin().await.map_err(repository_sqlx_error)?;
    let ready: i64 = sqlx::query_scalar(
        "SELECT status = 'Complete' FROM event_context_backfill_state WHERE singleton = 1",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(repository_sqlx_error)?;
    if ready == 0 {
        return Err(RepositoryError::new(
            RepositoryErrorKind::Unavailable,
            EventContextBackfillPending,
        ));
    }
    let high_water = match cursor {
        Some(cursor) => cursor.snapshot_high_water,
        None => sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM events")
            .fetch_one(&mut *transaction)
            .await
            .map_err(repository_sqlx_error)?,
    };
    let mut count_query = QueryBuilder::<Sqlite>::new(
        "SELECT COUNT(*) FROM events e JOIN event_context c ON c.event_id = e.id WHERE",
    );
    push_sqlite_filters(&mut count_query, filter, high_water);
    let matching_count: i64 = count_query
        .build_query_scalar()
        .fetch_one(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;

    let mut rows_query = QueryBuilder::<Sqlite>::new(
        "SELECT e.seq, e.id, e.ts, e.event_type, e.payload \
         FROM events e JOIN event_context c ON c.event_id = e.id WHERE",
    );
    push_sqlite_filters(&mut rows_query, filter, high_water);
    if let Some(cursor) = cursor {
        match cursor.direction {
            EventPageDirection::Older => {
                rows_query.push(" AND e.seq < ").push_bind(cursor.boundary);
            }
            EventPageDirection::Newer => {
                rows_query.push(" AND e.seq > ").push_bind(cursor.boundary);
            }
        }
    }
    let ascending = matches!(
        cursor,
        Some(EventPageCursor {
            direction: EventPageDirection::Newer,
            ..
        })
    );
    rows_query
        .push(if ascending {
            " ORDER BY e.seq ASC LIMIT "
        } else {
            " ORDER BY e.seq DESC LIMIT "
        })
        .push_bind(EVENT_HISTORY_PAGE_SIZE + 1);
    let rows: Vec<(i64, String, i64, String, String)> = rows_query
        .build_query_as()
        .fetch_all(&mut *transaction)
        .await
        .map_err(repository_sqlx_error)?;
    let rows = rows
        .into_iter()
        .map(decode_sqlite_event)
        .collect::<Result<Vec<_>, _>>()?;
    transaction.commit().await.map_err(repository_sqlx_error)?;
    Ok(finish_history_page(
        rows,
        matching_count,
        high_water,
        cursor,
    ))
}

fn finish_history_page(
    mut rows: Vec<EventProjectionRow>,
    matching_count: i64,
    snapshot_high_water: i64,
    cursor: Option<EventPageCursor>,
) -> EventHistoryPage {
    let extra = rows.len() > EVENT_HISTORY_PAGE_SIZE as usize;
    if extra {
        rows.pop();
    }
    let moving_newer = matches!(
        cursor,
        Some(EventPageCursor {
            direction: EventPageDirection::Newer,
            ..
        })
    );
    if moving_newer {
        rows.reverse();
    }
    let has_older = match cursor {
        None => extra,
        Some(EventPageCursor {
            direction: EventPageDirection::Older,
            ..
        }) => extra,
        Some(EventPageCursor {
            direction: EventPageDirection::Newer,
            ..
        }) => !rows.is_empty(),
    };
    let has_newer = match cursor {
        None => false,
        Some(EventPageCursor {
            direction: EventPageDirection::Older,
            ..
        }) => !rows.is_empty(),
        Some(EventPageCursor {
            direction: EventPageDirection::Newer,
            ..
        }) => extra,
    };
    EventHistoryPage {
        rows,
        matching_count,
        snapshot_high_water,
        has_older,
        has_newer,
    }
}

fn decode_sqlite_event(
    (seq, id, ts, event_type, payload): (i64, String, i64, String, String),
) -> Result<EventProjectionRow, RepositoryError> {
    Ok(EventProjectionRow {
        seq,
        id: decode_uuid(&id).map_err(corrupt_value)?,
        ts: decode_timestamp(ts).map_err(corrupt_value)?,
        event_type,
        payload: decode_json(&payload).map_err(corrupt_value)?,
    })
}

fn corrupt_value(source: impl std::fmt::Display) -> RepositoryError {
    RepositoryError::new(
        RepositoryErrorKind::CorruptStoredValue,
        CorruptEvent(source.to_string()),
    )
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use sqlx::postgres::PgPoolOptions;
    use sqlx::sqlite::SqlitePoolOptions;
    use tempfile::TempDir;
    use testcontainers_modules::postgres::Postgres;
    use testcontainers_modules::testcontainers::{runners::AsyncRunner, ImageExt};
    use tickr_proto::{config::DataPlaneSql, workflow as wf};

    use super::*;
    use crate::backend::RepositoryFactory;
    use crate::{apply_sqlite, apply_target, sqlite_writer_options, MigrationTarget};

    fn instant(value: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .with_timezone(&Utc)
    }

    fn event(
        id: u128,
        ts: &str,
        archived_at: &str,
        event_type: &str,
        payload: Value,
    ) -> ResolvedEventProjection {
        EventProjectionInput {
            id: Uuid::from_u128(id),
            ts: instant(ts),
            event_type: event_type.to_owned(),
            payload,
            archived_at: instant(archived_at),
        }
        .with_derived_context()
    }

    #[test]
    fn definition_status_events_project_workflow_context() {
        let workflow_id = Uuid::new_v4();
        for event_type in ["WorkflowActive", "WorkflowInactive"] {
            let projected = event(
                1,
                "2030-01-01T00:00:00Z",
                "2030-01-01T00:00:01Z",
                event_type,
                serde_json::json!({
                    "WorkflowSubmitted": {
                        "workflow": {
                            "id": workflow_id,
                            "version": 2,
                            "status": if event_type == "WorkflowActive" { "Active" } else { "Inactive" }
                        }
                    }
                }),
            );
            assert_eq!(projected.context.category, Some(EventCategory::Workflow));
            assert_eq!(projected.context.workflow_id, Some(workflow_id));
        }
    }

    async fn install_failure_trigger(writer: &WriterRepositoryBundle) {
        match &writer.pool {
            BackendPool::Postgres(pool) => {
                sqlx::query(
                    "CREATE OR REPLACE FUNCTION event_repository_law_fail() RETURNS trigger \
                     LANGUAGE plpgsql AS $$ BEGIN \
                     IF NEW.event_type = 'FailInsertion' THEN \
                         RAISE EXCEPTION 'injected Event insertion failure'; \
                     END IF; \
                     RETURN NEW; \
                     END $$",
                )
                .execute(pool)
                .await
                .unwrap();
                sqlx::query(
                    "CREATE TRIGGER event_repository_law_failure BEFORE INSERT ON events \
                     FOR EACH ROW EXECUTE FUNCTION event_repository_law_fail()",
                )
                .execute(pool)
                .await
                .unwrap();
            }
            BackendPool::Sqlite(pool) => {
                sqlx::query(
                    "CREATE TRIGGER event_repository_law_failure \
                     BEFORE INSERT ON events WHEN NEW.event_type = 'FailInsertion' \
                     BEGIN SELECT RAISE(ABORT, 'injected Event insertion failure'); END",
                )
                .execute(pool)
                .await
                .unwrap();
            }
        }
    }

    async fn remove_failure_trigger(writer: &WriterRepositoryBundle) {
        match &writer.pool {
            BackendPool::Postgres(pool) => {
                sqlx::query("DROP TRIGGER event_repository_law_failure ON events")
                    .execute(pool)
                    .await
                    .unwrap();
                sqlx::query("DROP FUNCTION event_repository_law_fail()")
                    .execute(pool)
                    .await
                    .unwrap();
            }
            BackendPool::Sqlite(pool) => {
                sqlx::query("DROP TRIGGER event_repository_law_failure")
                    .execute(pool)
                    .await
                    .unwrap();
            }
        }
    }

    async fn run_decoration_laws(selection: DataPlaneSql) {
        let factory = RepositoryFactory::new(selection);
        let writer = factory.open_writer().await.unwrap();
        let reader = factory.open_read_only().await.unwrap();
        let workflow_id = Uuid::from_u128(40_000);
        let workflow_instance_id = Uuid::from_u128(40_001);
        let task_id = Uuid::from_u128(40_002);
        let task_instance_id = Uuid::from_u128(40_003);
        let definition = |version, name: &str, task_name: &str| {
            serde_json::to_value(wf::WorkflowDefinition {
                id: workflow_id.to_string(),
                tenant_id: Uuid::from_u128(99).to_string(),
                namespace: "default".into(),
                slug: "event-decoration".into(),
                name: name.into(),
                version,
                tasks: vec![wf::TaskDefinition {
                    id: task_id.to_string(),
                    workflow_id: workflow_id.to_string(),
                    name: task_name.into(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .unwrap()
        };

        let missing = reader
            .event_decorations(&[workflow_instance_id], &[task_instance_id])
            .await
            .unwrap();
        assert!(missing.workflow_instances.is_empty());
        assert!(missing.task_instances.is_empty());
        assert_eq!(missing.query_count, 2);

        match &writer.pool {
            BackendPool::Postgres(pool) => {
                for (version, name, task_name) in [
                    (7_i64, "version seven", "definition task seven"),
                    (8_i64, "newer version", "wrong newer task"),
                ] {
                    sqlx::query(
                        "INSERT INTO workflows \
                         (id, version, namespace, slug, name, status, content_hash, cosmetic_hash, definition, nickel_source) \
                         VALUES ($1, $2, 'default', 'event-decoration', $3, 'Submitted', $4, $5, $6, '')",
                    )
                    .bind(workflow_id)
                    .bind(version)
                    .bind(name)
                    .bind(format!("content-{version}"))
                    .bind(format!("cosmetic-{version}"))
                    .bind(definition(version, name, task_name))
                    .execute(pool)
                    .await
                    .unwrap();
                }
                sqlx::query(
                    "INSERT INTO workflow_instances \
                     (id, workflow_id, name, state, instance) \
                     VALUES ($1, $2, 'archived run', 'Completed', $3)",
                )
                .bind(workflow_instance_id)
                .bind(workflow_id)
                .bind(serde_json::json!({"workflow_version": 7}))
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
                .bind(task_id)
                .bind(serde_json::json!({}))
                .execute(pool)
                .await
                .unwrap();
            }
            BackendPool::Sqlite(pool) => {
                for (version, name, task_name) in [
                    (7_i64, "version seven", "definition task seven"),
                    (8_i64, "newer version", "wrong newer task"),
                ] {
                    sqlx::query(
                        "INSERT INTO workflows \
                         (id, version, namespace, slug, name, status, content_hash, cosmetic_hash, definition, nickel_source) \
                         VALUES (?1, ?2, 'default', 'event-decoration', ?3, 'Submitted', ?4, ?5, ?6, '')",
                    )
                    .bind(encode_uuid(workflow_id))
                    .bind(version)
                    .bind(name)
                    .bind(format!("content-{version}"))
                    .bind(format!("cosmetic-{version}"))
                    .bind(encode_json(&definition(version, name, task_name)))
                    .execute(pool)
                    .await
                    .unwrap();
                }
                sqlx::query(
                    "INSERT INTO workflow_instances \
                     (id, workflow_id, name, state, instance) \
                     VALUES (?1, ?2, 'archived run', 'Completed', ?3)",
                )
                .bind(encode_uuid(workflow_instance_id))
                .bind(encode_uuid(workflow_id))
                .bind(encode_json(&serde_json::json!({"workflow_version": 7})))
                .execute(pool)
                .await
                .unwrap();
                sqlx::query(
                    "INSERT INTO task_instances \
                     (id, workflow_instance_id, workflow_id, task_id, name, state, task_instance) \
                     VALUES (?1, ?2, ?3, ?4, 'archived task', 'Completed', ?5)",
                )
                .bind(encode_uuid(task_instance_id))
                .bind(encode_uuid(workflow_instance_id))
                .bind(encode_uuid(workflow_id))
                .bind(encode_uuid(task_id))
                .bind(encode_json(&serde_json::json!({})))
                .execute(pool)
                .await
                .unwrap();
            }
        }

        let decorated = reader
            .event_decorations(&[workflow_instance_id], &[task_instance_id])
            .await
            .unwrap();
        assert_eq!(decorated.query_count, 2);
        assert_eq!(decorated.workflow_instances.len(), 1);
        assert_eq!(decorated.task_instances.len(), 1);
        assert_eq!(
            decorated.workflow_instances[0].workflow_name.as_deref(),
            Some("version seven")
        );
        assert_eq!(
            decorated.workflow_instances[0]
                .task_names
                .get(&task_id)
                .map(String::as_str),
            Some("definition task seven")
        );
        assert_eq!(
            decorated.task_instances[0].task_instance_name.as_deref(),
            Some("archived task")
        );

        let mut many_workflows = vec![workflow_instance_id];
        let mut many_tasks = vec![task_instance_id];
        many_workflows.extend((50_000..50_199).map(Uuid::from_u128));
        many_tasks.extend((60_000..60_199).map(Uuid::from_u128));
        let many = reader
            .event_decorations(&many_workflows, &many_tasks)
            .await
            .unwrap();
        assert_eq!(many.query_count, decorated.query_count);
        assert_eq!(many.workflow_instances, decorated.workflow_instances);
        assert_eq!(many.task_instances, decorated.task_instances);

        reader.close().await;
        writer.close().await;
    }

    async fn run_laws(selection: DataPlaneSql) {
        let factory = RepositoryFactory::new(selection.clone());
        let writer = factory.open_writer().await.unwrap();
        let reader = factory.open_read_only().await.unwrap();
        let workflow_instance_id = Uuid::from_u128(10_000);
        let task_instance_id = Uuid::from_u128(20_000);
        let other_workflow_instance_id = Uuid::from_u128(30_000);
        let tied_archive_time = "2026-07-21T10:00:00Z";
        let first_page = vec![
            event(
                9,
                "2026-07-21T09:00:00Z",
                "2026-07-21T09:59:59Z",
                "NodesJoined",
                Value::String("NodesJoined".to_owned()),
            ),
            event(
                2,
                "2026-07-21T09:59:59Z",
                tied_archive_time,
                "WorkflowCompleted",
                serde_json::json!({
                    "WorkflowCompleted": {
                        "workflow_instance_id": workflow_instance_id,
                        "task_instance_id": task_instance_id
                    }
                }),
            ),
            event(
                1,
                "2026-07-21T09:59:58Z",
                tied_archive_time,
                "WorkflowStarted",
                serde_json::json!({
                    "WorkflowStarted": {
                        "workflow_instance_id": other_workflow_instance_id
                    }
                }),
            ),
        ];

        assert_eq!(writer.event_archive_cursor().await.unwrap(), None);
        assert_eq!(writer.insert_event_page(&[]).await.unwrap(), 0);
        assert!(reader
            .events(EventFilter::All, None, 200)
            .await
            .unwrap()
            .is_empty());

        assert_eq!(writer.insert_event_page(&first_page).await.unwrap(), 3);
        assert_eq!(writer.insert_event_page(&first_page).await.unwrap(), 0);
        assert_eq!(
            writer.event_archive_cursor().await.unwrap(),
            Some(EventArchiveCursor {
                archived_at: instant(tied_archive_time),
                id: Uuid::from_u128(2),
            })
        );

        // Public arrival order remains input/commit order, not Archive cursor
        // order: the lower tied UUID arrived after the higher cursor UUID.
        // The scalar Event also proves instance filters safely ignore variants
        // without an object payload.
        let rows = reader.events(EventFilter::All, None, 200).await.unwrap();
        assert_eq!(
            rows.iter().map(|row| (row.seq, row.id)).collect::<Vec<_>>(),
            vec![
                (3, Uuid::from_u128(1)),
                (2, Uuid::from_u128(2)),
                (1, Uuid::from_u128(9))
            ]
        );

        let late_occurrence = event(
            3,
            "2026-07-20T00:00:00Z",
            "2026-07-21T10:00:01Z",
            "TaskParked",
            serde_json::json!({
                "TaskParked": {
                    "workflow_instance_id": workflow_instance_id,
                    "task_instance_id": task_instance_id
                }
            }),
        );
        assert_eq!(
            writer
                .insert_event_page(std::slice::from_ref(&late_occurrence))
                .await
                .unwrap(),
            1
        );
        let rows = reader.events(EventFilter::All, Some(1), 200).await.unwrap();
        assert_eq!(
            rows.iter().map(|row| (row.seq, row.id)).collect::<Vec<_>>(),
            vec![
                (4, Uuid::from_u128(3)),
                (3, Uuid::from_u128(1)),
                (2, Uuid::from_u128(2))
            ]
        );
        assert!(
            rows[0].ts < rows[1].ts,
            "late occurrence retains its newest arrival position"
        );

        let workflow_rows = reader
            .events(
                EventFilter::WorkflowInstance(workflow_instance_id),
                None,
                200,
            )
            .await
            .unwrap();
        assert_eq!(
            workflow_rows.iter().map(|row| row.id).collect::<Vec<_>>(),
            vec![Uuid::from_u128(3), Uuid::from_u128(2)]
        );
        let task_rows = reader
            .events(EventFilter::TaskInstance(task_instance_id), None, 200)
            .await
            .unwrap();
        assert_eq!(task_rows.len(), 2);
        assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 4);
        assert_eq!(
            reader
                .event_count(EventFilter::WorkflowInstance(workflow_instance_id))
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            reader
                .event_count(EventFilter::TaskInstance(task_instance_id))
                .await
                .unwrap(),
            2
        );

        // Two cycles derived from the same cursor may race the same fetched
        // page. Exactly one atomic insertion wins and public seq remains dense.
        let concurrent_page = vec![
            event(
                4,
                "2026-07-21T10:00:02Z",
                "2026-07-21T10:00:02Z",
                "WorkflowStarted",
                serde_json::json!({"WorkflowStarted": {
                    "workflow_instance_id": workflow_instance_id
                }}),
            ),
            event(
                5,
                "2026-07-21T10:00:03Z",
                "2026-07-21T10:00:03Z",
                "WorkflowCompleted",
                serde_json::json!({"WorkflowCompleted": {
                    "workflow_instance_id": workflow_instance_id
                }}),
            ),
        ];
        let other_writer = factory.open_writer().await.unwrap();
        let (left, right) = tokio::join!(
            writer.insert_event_page(&concurrent_page),
            other_writer.insert_event_page(&concurrent_page)
        );
        assert_eq!(left.unwrap() + right.unwrap(), 2);
        let rows = reader.events(EventFilter::All, None, 200).await.unwrap();
        assert_eq!(
            rows.iter().rev().map(|row| row.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 6]
        );
        assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 6);
        other_writer.close().await;

        // A failure after the first row rolls the complete page back and does
        // not consume a public sequence value.
        let failing_page = vec![
            event(
                6,
                "2026-07-21T10:00:04Z",
                "2026-07-21T10:00:04Z",
                "WorkflowStarted",
                Value::Null,
            ),
            event(
                7,
                "2026-07-21T10:00:05Z",
                "2026-07-21T10:00:05Z",
                "FailInsertion",
                Value::Null,
            ),
        ];
        install_failure_trigger(&writer).await;
        assert!(writer.insert_event_page(&failing_page).await.is_err());
        remove_failure_trigger(&writer).await;
        assert_eq!(reader.event_count(EventFilter::All).await.unwrap(), 6);
        assert_eq!(
            writer
                .insert_event_page(std::slice::from_ref(&failing_page[0]))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            reader.events(EventFilter::All, None, 1).await.unwrap()[0].seq,
            7
        );

        // Retention changes only committed rows. Retaining the newest row keeps
        // its derived Archive cursor; deleting all rows causes a safe rebuild,
        // while the independent public sequence remains monotonic.
        assert_eq!(
            writer
                .delete_events_archived_before(instant("2026-07-21T10:00:04Z"))
                .await
                .unwrap(),
            6
        );
        assert_eq!(
            writer.event_archive_cursor().await.unwrap().unwrap().id,
            Uuid::from_u128(6)
        );
        assert_eq!(
            writer
                .delete_events_archived_before(instant("2026-07-21T10:00:05Z"))
                .await
                .unwrap(),
            1
        );
        assert_eq!(writer.event_archive_cursor().await.unwrap(), None);
        assert_eq!(writer.insert_event_page(&first_page).await.unwrap(), 3);
        let rebuilt = reader.events(EventFilter::All, None, 200).await.unwrap();
        assert_eq!(
            rebuilt.iter().map(|row| row.seq).collect::<Vec<_>>(),
            vec![10, 9, 8]
        );

        reader.close().await;
        writer.close().await;
        let reopened_writer = factory.open_writer().await.unwrap();
        let reopened_reader = factory.open_read_only().await.unwrap();
        assert_eq!(
            reopened_writer.event_archive_cursor().await.unwrap(),
            Some(EventArchiveCursor {
                archived_at: instant(tied_archive_time),
                id: Uuid::from_u128(2),
            })
        );
        assert_eq!(
            reopened_reader
                .events(EventFilter::All, None, 200)
                .await
                .unwrap()
                .iter()
                .map(|row| row.seq)
                .collect::<Vec<_>>(),
            vec![10, 9, 8]
        );
        // Applying Server Event evidence may arrive on either side of the
        // local effect write. Both orders converge on the same durable link.
        for (index, effect_first) in [true, false].into_iter().enumerate() {
            let signal_id = Uuid::from_u128(40_000 + index as u128);
            let activity_event_id = Uuid::from_u128(50_000 + index as u128);
            let effect_workflow_id = Uuid::from_u128(60_000 + index as u128);
            let effect_instance_id = Uuid::from_u128(70_000 + index as u128);
            let server_event_id = Uuid::from_u128(80_000 + index as u128);
            reopened_writer
                .record_http_activity_accepted(
                    &crate::activity_repository::HttpActivityAcceptedInput {
                        event_id: activity_event_id,
                        signal_id,
                        received_at: instant("2026-07-21T10:01:00Z"),
                        workflow_id: effect_workflow_id,
                        workflow_version: Some(1),
                        trigger_name: Some("lineage law".to_owned()),
                        idempotency_key: None,
                        captures: serde_json::json!([]),
                    },
                )
                .await
                .unwrap();
            assert!(reopened_writer
                .mark_activity_signal_dispatching(signal_id)
                .await
                .unwrap());
            if effect_first {
                reopened_writer
                    .record_activity_workflow_effect(signal_id, effect_instance_id, None)
                    .await
                    .unwrap();
                let pending = reopened_reader
                    .activity_signal(signal_id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(pending.state, "Dispatching");
                assert_eq!(pending.result, None);
                assert_eq!(pending.expected_effect_count, Some(1));
                assert_eq!(pending.applied_effect_count, 0);
            }
            reopened_writer
                .insert_event_page(&[event(
                    server_event_id.as_u128(),
                    "2026-07-21T10:01:01Z",
                    "2026-07-21T10:01:01Z",
                    "WorkflowInstanceCreated",
                    serde_json::json!({
                        "WorkflowInstanceCreated": {
                            "workflow_instance_id": effect_instance_id,
                            "originating_signal_id": signal_id
                        }
                    }),
                )])
                .await
                .unwrap();
            if !effect_first {
                reopened_writer
                    .record_activity_workflow_effect(signal_id, effect_instance_id, None)
                    .await
                    .unwrap();
            }
            let effects = reopened_reader.activity_effects(signal_id).await.unwrap();
            assert_eq!(effects.len(), 1);
            assert_eq!(effects[0].server_event_id, Some(server_event_id));
            let settled = reopened_reader
                .activity_signal(signal_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(settled.state, "Settled");
            assert_eq!(settled.result.as_deref(), Some("Applied"));
            assert_eq!(settled.expected_effect_count, Some(1));
            assert_eq!(settled.applied_effect_count, 1);
        }

        reopened_reader.close().await;
        reopened_writer.close().await;
    }

    async fn run_history_laws(selection: DataPlaneSql) {
        let factory = RepositoryFactory::new(selection);
        let writer = factory.open_writer().await.unwrap();
        let reader = factory.open_read_only().await.unwrap();
        writer
            .delete_events_archived_before(instant("2100-01-01T00:00:00Z"))
            .await
            .unwrap();

        let workflow_id = Uuid::from_u128(80_000);
        let workflow_instance_id = Uuid::from_u128(80_001);
        let task_instance_id = Uuid::from_u128(80_002);
        let base = instant("2026-08-01T00:00:00Z");
        let mut events = (0..505)
            .map(|index| {
                let task = index % 3 == 0;
                EventProjectionInput {
                    id: Uuid::from_u128(90_000 + index as u128),
                    ts: base + chrono::Duration::seconds(index),
                    event_type: if task {
                        "TaskCompleted".to_owned()
                    } else {
                        "WorkflowCompleted".to_owned()
                    },
                    payload: if task {
                        serde_json::json!({"TaskCompleted": {
                            "workflow_id": workflow_id,
                            "workflow_instance_id": workflow_instance_id,
                            "task_instance_id": task_instance_id
                        }})
                    } else {
                        serde_json::json!({"WorkflowCompleted": {
                            "workflow_id": workflow_id,
                            "workflow_instance_id": workflow_instance_id
                        }})
                    },
                    archived_at: base + chrono::Duration::seconds(index),
                }
                .with_derived_context()
            })
            .collect::<Vec<_>>();

        let grammar_base = base + chrono::Duration::seconds(1_000);
        let target_workflow_id = Uuid::from_u128(81_000);
        let target_workflow_instance_id = Uuid::from_u128(81_001);
        let target_task_instance_id = Uuid::from_u128(81_002);
        let target_edge_id = Uuid::from_u128(81_003);
        let target_signal_id = Uuid::from_u128(81_004);
        let target_patch_id = Uuid::from_u128(81_005);
        let grammar_specs = [
            (
                91_000,
                "WorkflowFailed",
                target_workflow_id,
                target_workflow_instance_id,
                target_task_instance_id,
                target_edge_id,
                target_signal_id,
                target_patch_id,
            ),
            (
                91_001,
                "TaskParked",
                Uuid::from_u128(82_000),
                Uuid::from_u128(82_001),
                Uuid::from_u128(82_002),
                Uuid::from_u128(82_003),
                Uuid::from_u128(82_004),
                Uuid::from_u128(82_005),
            ),
            (
                91_002,
                "GateTimeoutFired",
                Uuid::from_u128(83_000),
                Uuid::from_u128(83_001),
                Uuid::from_u128(83_002),
                Uuid::from_u128(83_003),
                Uuid::from_u128(83_004),
                Uuid::from_u128(83_005),
            ),
            (
                91_003,
                "WorkflowCompleted",
                Uuid::from_u128(84_000),
                Uuid::from_u128(84_001),
                Uuid::from_u128(84_002),
                Uuid::from_u128(84_003),
                Uuid::from_u128(84_004),
                Uuid::from_u128(84_005),
            ),
            (
                91_004,
                "TaskCompleted",
                Uuid::from_u128(85_000),
                Uuid::from_u128(85_001),
                Uuid::from_u128(85_002),
                Uuid::from_u128(85_003),
                Uuid::from_u128(85_004),
                Uuid::from_u128(85_005),
            ),
            (
                91_005,
                "FutureEvent",
                Uuid::from_u128(86_000),
                Uuid::from_u128(86_001),
                Uuid::from_u128(86_002),
                Uuid::from_u128(86_003),
                Uuid::from_u128(86_004),
                Uuid::from_u128(86_005),
            ),
        ];
        events.extend(grammar_specs.into_iter().enumerate().map(
            |(
                index,
                (
                    id,
                    event_type,
                    workflow_id,
                    workflow_instance_id,
                    task_instance_id,
                    edge_id,
                    signal_id,
                    patch_id,
                ),
            )| {
                EventProjectionInput {
                    id: Uuid::from_u128(id),
                    ts: grammar_base + chrono::Duration::seconds(index as i64),
                    event_type: event_type.to_owned(),
                    payload: serde_json::json!({event_type: {
                        "workflow_id": workflow_id,
                        "workflow_instance_id": workflow_instance_id,
                        "task_instance_id": task_instance_id,
                        "edge_id": edge_id,
                        "signal_id": signal_id,
                        "patch_id": patch_id
                    }}),
                    archived_at: grammar_base + chrono::Duration::seconds(index as i64),
                }
                .with_derived_context()
            },
        ));
        assert_eq!(writer.insert_event_page(&events).await.unwrap(), 511);

        let filter = EventHistoryFilter::default();
        let first = reader.event_history_page(&filter, None).await.unwrap();
        assert_eq!((first.rows.len(), first.matching_count), (200, 511));
        assert!(first.has_older);
        assert!(!first.has_newer);

        let mut older_pages = vec![first.clone()];
        while older_pages.last().unwrap().has_older {
            let page = older_pages.last().unwrap();
            older_pages.push(
                reader
                    .event_history_page(
                        &filter,
                        Some(EventPageCursor {
                            snapshot_high_water: first.snapshot_high_water,
                            boundary: page.rows.last().unwrap().seq,
                            direction: EventPageDirection::Older,
                        }),
                    )
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(
            older_pages
                .iter()
                .map(|page| page.rows.len())
                .collect::<Vec<_>>(),
            vec![200, 200, 111]
        );
        let all_sequences = older_pages
            .iter()
            .flat_map(|page| page.rows.iter().map(|row| row.seq))
            .collect::<Vec<_>>();
        assert_eq!(all_sequences.len(), first.matching_count as usize);
        assert!(all_sequences.windows(2).all(|pair| pair[0] - pair[1] == 1));
        assert_eq!(
            all_sequences.iter().copied().collect::<BTreeSet<_>>().len(),
            all_sequences.len()
        );

        let mut newer_pages = vec![older_pages.last().unwrap().clone()];
        while newer_pages.last().unwrap().has_newer {
            let page = newer_pages.last().unwrap();
            newer_pages.push(
                reader
                    .event_history_page(
                        &filter,
                        Some(EventPageCursor {
                            snapshot_high_water: first.snapshot_high_water,
                            boundary: page.rows.first().unwrap().seq,
                            direction: EventPageDirection::Newer,
                        }),
                    )
                    .await
                    .unwrap(),
            );
        }
        newer_pages.reverse();
        assert_eq!(
            newer_pages
                .iter()
                .flat_map(|page| page.rows.iter().map(|row| row.seq))
                .collect::<Vec<_>>(),
            all_sequences
        );

        let bounded = reader
            .event_history_page(
                &EventHistoryFilter {
                    occurred_after: Some(grammar_base + chrono::Duration::seconds(1)),
                    occurred_before: Some(grammar_base + chrono::Duration::seconds(3)),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bounded
                .rows
                .iter()
                .map(|row| row.id)
                .collect::<BTreeSet<_>>(),
            [Uuid::from_u128(91_001), Uuid::from_u128(91_002)]
                .into_iter()
                .collect()
        );

        let grammar_range = (
            Some(grammar_base),
            Some(grammar_base + chrono::Duration::seconds(6)),
        );
        let category_or = reader
            .event_history_page(
                &EventHistoryFilter {
                    occurred_after: grammar_range.0,
                    occurred_before: grammar_range.1,
                    categories: vec![EventCategory::Task, EventCategory::Gate],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            category_or
                .rows
                .iter()
                .map(|row| row.id)
                .collect::<BTreeSet<_>>(),
            [
                Uuid::from_u128(91_001),
                Uuid::from_u128(91_002),
                Uuid::from_u128(91_004),
            ]
            .into_iter()
            .collect()
        );
        let event_type_or = reader
            .event_history_page(
                &EventHistoryFilter {
                    occurred_after: grammar_range.0,
                    occurred_before: grammar_range.1,
                    event_types: vec!["WorkflowFailed".to_owned(), "TaskParked".to_owned()],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            event_type_or
                .rows
                .iter()
                .map(|row| row.id)
                .collect::<BTreeSet<_>>(),
            [Uuid::from_u128(91_000), Uuid::from_u128(91_001)]
                .into_iter()
                .collect()
        );
        let attention_or = reader
            .event_history_page(
                &EventHistoryFilter {
                    occurred_after: grammar_range.0,
                    occurred_before: grammar_range.1,
                    attention: vec![EventAttention::Failure, EventAttention::Waiting],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            attention_or
                .rows
                .iter()
                .map(|row| row.id)
                .collect::<BTreeSet<_>>(),
            [
                Uuid::from_u128(91_000),
                Uuid::from_u128(91_001),
                Uuid::from_u128(91_002),
            ]
            .into_iter()
            .collect()
        );

        let all_dimensions = EventHistoryFilter {
            occurred_after: grammar_range.0,
            occurred_before: grammar_range.1,
            categories: vec![EventCategory::Workflow, EventCategory::Task],
            event_types: vec!["WorkflowFailed".to_owned(), "TaskParked".to_owned()],
            attention: vec![EventAttention::Failure],
            workflow_id: Some(target_workflow_id),
            workflow_instance_id: Some(target_workflow_instance_id),
            task_instance_id: Some(target_task_instance_id),
            edge_id: Some(target_edge_id),
            signal_id: Some(target_signal_id),
            patch_id: Some(target_patch_id),
        };
        let combined = reader
            .event_history_page(&all_dimensions, None)
            .await
            .unwrap();
        assert_eq!(combined.matching_count, 1);
        assert_eq!(combined.rows[0].id, Uuid::from_u128(91_000));
        for filter in [
            EventHistoryFilter {
                workflow_id: Some(target_workflow_id),
                ..Default::default()
            },
            EventHistoryFilter {
                workflow_instance_id: Some(target_workflow_instance_id),
                ..Default::default()
            },
            EventHistoryFilter {
                task_instance_id: Some(target_task_instance_id),
                ..Default::default()
            },
            EventHistoryFilter {
                edge_id: Some(target_edge_id),
                ..Default::default()
            },
            EventHistoryFilter {
                signal_id: Some(target_signal_id),
                ..Default::default()
            },
            EventHistoryFilter {
                patch_id: Some(target_patch_id),
                ..Default::default()
            },
        ] {
            let exact = reader.event_history_page(&filter, None).await.unwrap();
            assert_eq!(exact.matching_count, 1);
            assert_eq!(exact.rows[0].id, Uuid::from_u128(91_000));
        }

        let stable_cursor = EventPageCursor {
            snapshot_high_water: first.snapshot_high_water,
            boundary: first.rows.last().unwrap().seq,
            direction: EventPageDirection::Older,
        };
        let stable_older = reader
            .event_history_page(&filter, Some(stable_cursor))
            .await
            .unwrap();
        let arrivals = (0..2)
            .map(|index| {
                EventProjectionInput {
                    id: Uuid::from_u128(92_000 + index),
                    ts: grammar_base + chrono::Duration::seconds(100 + index as i64),
                    event_type: "WorkflowCompleted".to_owned(),
                    payload: serde_json::json!({"WorkflowCompleted": {
                        "workflow_id": Uuid::from_u128(92_100 + index)
                    }}),
                    archived_at: grammar_base + chrono::Duration::seconds(100 + index as i64),
                }
                .with_derived_context()
            })
            .collect::<Vec<_>>();
        assert_eq!(writer.insert_event_page(&arrivals).await.unwrap(), 2);
        assert_eq!(
            reader
                .event_history_page(&filter, Some(stable_cursor))
                .await
                .unwrap(),
            stable_older
        );
        let refreshed = reader.event_history_page(&filter, None).await.unwrap();
        assert_eq!(refreshed.matching_count, 513);
        assert_eq!(refreshed.snapshot_high_water, first.snapshot_high_water + 2);

        match &writer.pool {
            BackendPool::Postgres(pool) => {
                sqlx::query("DELETE FROM event_context")
                    .execute(pool)
                    .await
                    .unwrap();
                sqlx::query(
                    "UPDATE event_context_backfill_state SET status = 'Pending', archived_at = NULL, event_id = NULL WHERE singleton = 1",
                )
                .execute(pool)
                .await
                .unwrap();
            }
            BackendPool::Sqlite(pool) => {
                sqlx::query("DELETE FROM event_context")
                    .execute(pool)
                    .await
                    .unwrap();
                sqlx::query(
                    "UPDATE event_context_backfill_state SET status = 'Pending', archived_at = NULL, event_id = NULL WHERE singleton = 1",
                )
                .execute(pool)
                .await
                .unwrap();
            }
        }
        assert_eq!(
            reader
                .event_history_page(&filter, None)
                .await
                .unwrap_err()
                .kind(),
            RepositoryErrorKind::Unavailable
        );

        let first_chunk = writer.event_context_backfill_page().await.unwrap().unwrap();
        assert_eq!(first_chunk.events.len(), 500);
        assert_eq!(first_chunk.checkpoint, None);
        let first_resolved = first_chunk
            .events
            .iter()
            .cloned()
            .map(EventProjectionInput::with_derived_context)
            .collect::<Vec<_>>();
        writer
            .commit_event_context_backfill_page(&first_chunk, &first_resolved)
            .await
            .unwrap();

        let failed_chunk = writer.event_context_backfill_page().await.unwrap().unwrap();
        assert_eq!(failed_chunk.events.len(), 13);
        assert!(failed_chunk.checkpoint.is_some());
        let mut incomplete = failed_chunk
            .events
            .iter()
            .cloned()
            .map(EventProjectionInput::with_derived_context)
            .collect::<Vec<_>>();
        incomplete.pop();
        assert_eq!(
            writer
                .commit_event_context_backfill_page(&failed_chunk, &incomplete)
                .await
                .unwrap_err()
                .kind(),
            RepositoryErrorKind::CorruptStoredValue
        );
        assert_eq!(
            writer.event_context_backfill_page().await.unwrap().unwrap(),
            failed_chunk
        );

        writer.close().await;
        let resumed_writer = factory.open_writer().await.unwrap();
        let resumed_chunk = resumed_writer
            .event_context_backfill_page()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed_chunk, failed_chunk);
        let resumed = resumed_chunk
            .events
            .iter()
            .cloned()
            .map(EventProjectionInput::with_derived_context)
            .collect::<Vec<_>>();
        resumed_writer
            .commit_event_context_backfill_page(&resumed_chunk, &resumed)
            .await
            .unwrap();
        let completion = resumed_writer
            .event_context_backfill_page()
            .await
            .unwrap()
            .unwrap();
        assert!(completion.events.is_empty());
        resumed_writer
            .commit_event_context_backfill_page(&completion, &[])
            .await
            .unwrap();
        assert!(resumed_writer
            .event_context_backfill_page()
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            reader
                .event_history_page(&filter, None)
                .await
                .unwrap()
                .matching_count,
            513
        );
        reader.close().await;
        resumed_writer.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn loop_event_projection_filters_and_paginates_all_variants() {
        let directory = TempDir::new().unwrap();
        let url = sqlite_url(&directory.path().join("loop-events.db"));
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
        let workflow_instance_id = Uuid::from_u128(70_000);
        let loop_id = Uuid::from_u128(70_001);
        let activation_id = Uuid::from_u128(70_002);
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
        let base = instant("2026-08-26T10:00:00Z");
        let events = (0..201)
            .map(|index| {
                let event_type = event_types[index % event_types.len()];
                EventProjectionInput {
                    id: Uuid::from_u128(71_000 + index as u128),
                    ts: base + chrono::Duration::milliseconds(index as i64),
                    event_type: event_type.to_owned(),
                    payload: serde_json::json!({
                        "workflow_instance_id": workflow_instance_id,
                        "loop_id": loop_id,
                        "loop_name": "review",
                        "activation_id": activation_id,
                        "iteration": 1,
                    }),
                    archived_at: base + chrono::Duration::milliseconds(index as i64),
                }
                .with_derived_context()
            })
            .collect::<Vec<_>>();
        assert_eq!(writer.insert_event_page(&events).await.unwrap(), 201);

        let filter = EventHistoryFilter {
            categories: vec![EventCategory::Loop],
            ..Default::default()
        };
        let first = reader.event_history_page(&filter, None).await.unwrap();
        assert_eq!(first.matching_count, 201);
        assert_eq!(first.rows.len(), 200);
        assert!(first.has_older);
        assert!(first.rows.iter().all(|row| {
            event_types.contains(&row.event_type.as_str())
                && row.payload["loop_id"] == serde_json::json!(loop_id)
        }));

        let second = reader
            .event_history_page(
                &filter,
                Some(EventPageCursor {
                    snapshot_high_water: first.snapshot_high_water,
                    boundary: first.rows.last().unwrap().seq,
                    direction: EventPageDirection::Older,
                }),
            )
            .await
            .unwrap();
        assert_eq!(second.matching_count, 201);
        assert_eq!(second.rows.len(), 1);
        assert!(!first.rows.iter().any(|row| row.id == second.rows[0].id));

        let all_types = reader
            .event_history_page(
                &EventHistoryFilter {
                    categories: vec![EventCategory::Loop],
                    event_types: event_types
                        .iter()
                        .map(|value| (*value).to_owned())
                        .collect(),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(all_types.matching_count, 201);

        reader.close().await;
        writer.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn postgres_event_projection_repository_laws() {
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
        let migration_pool = PgPoolOptions::new().connect(&url).await.unwrap();
        apply_target(MigrationTarget::Conductor, &migration_pool)
            .await
            .unwrap();
        migration_pool.close().await;
        run_laws(DataPlaneSql::Postgres { url: url.clone() }).await;
        run_decoration_laws(DataPlaneSql::Postgres { url: url.clone() }).await;
        run_history_laws(DataPlaneSql::Postgres { url }).await;
    }

    fn sqlite_url(path: &Path) -> String {
        format!("sqlite://{}", path.display())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn file_backed_sqlite_event_projection_repository_laws() {
        let directory = TempDir::new().unwrap();
        let url = sqlite_url(&directory.path().join("events.db"));
        let migration_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &migration_pool)
            .await
            .unwrap();
        migration_pool.close().await;
        run_laws(DataPlaneSql::Sqlite { url: url.clone() }).await;
        run_decoration_laws(DataPlaneSql::Sqlite { url: url.clone() }).await;
        run_history_laws(DataPlaneSql::Sqlite { url }).await;
    }
}
