#![cfg(not(madsim))]

use chrono::{TimeZone, Utc};
use sqlx::sqlite::SqlitePoolOptions;
use tickr_migrations::backend::RepositoryFactory;
use tickr_migrations::compaction_quarantine_repository::{
    CompactionQuarantineState, CompactionRedriveRequestOutcome, QuarantineCompactionInput,
    RecordCompactionFailureInput,
};
use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
use tickr_proto::{config::DataPlaneSql, TenantId};
use uuid::Uuid;

async fn repositories() -> (
    tempfile::TempDir,
    tickr_migrations::backend::WriterRepositoryBundle,
    tickr_migrations::backend::ReadOnlyRepositoryBundle,
) {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", directory.path().join("tickr.db").display());
    let migration_pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(sqlite_writer_options(&url, true).unwrap())
        .await
        .unwrap();
    apply_sqlite(MigrationTarget::Conductor, &migration_pool)
        .await
        .unwrap();
    migration_pool.close().await;
    let selection = DataPlaneSql::Sqlite { url };
    let writer = RepositoryFactory::new(selection.clone())
        .open_writer()
        .await
        .unwrap();
    let reader = RepositoryFactory::new(selection)
        .open_read_only()
        .await
        .unwrap();
    (directory, writer, reader)
}

#[tokio::test]
async fn quarantine_redrive_lifecycle_is_tenant_scoped_paginated_and_idempotent() {
    let (_directory, repositories, reader) = repositories().await;
    let tenant_id = TenantId::from_slug("operator-tenant");
    let other_tenant = TenantId::from_slug("other-tenant");
    let workflow_instance_id = Uuid::new_v4();
    let first_seen = Utc.with_ymd_and_hms(2026, 8, 23, 10, 0, 0).unwrap();

    let mut quarantined = Vec::new();
    for index in 0..3 {
        quarantined.push(
            repositories
                .quarantine_compaction(QuarantineCompactionInput {
                    tenant_id,
                    workflow_instance_id: Some(workflow_instance_id),
                    payload: format!("exact-compaction-envelope-{index}").as_bytes(),
                    source: "all-redis",
                    source_reference: &format!("stream={index}-0;identity=test"),
                    failure_class: "decode",
                    reason: "decode failed",
                    attempts: index + 1,
                    now: first_seen + chrono::Duration::seconds(index as i64),
                })
                .await
                .unwrap(),
        );
    }
    repositories
        .quarantine_compaction(QuarantineCompactionInput {
            tenant_id: other_tenant,
            workflow_instance_id: Some(workflow_instance_id),
            payload: b"other-tenant-envelope",
            source: "all-redis",
            source_reference: "stream=other;identity=test",
            failure_class: "decode",
            reason: "decode failed",
            attempts: 1,
            now: first_seen,
        })
        .await
        .unwrap();

    let first_page = reader
        .list_compaction_quarantine(
            tenant_id,
            Some(CompactionQuarantineState::Quarantined),
            None,
            2,
        )
        .await
        .unwrap();
    assert_eq!(first_page.records.len(), 2);
    let cursor = first_page.next_cursor.expect("second page cursor");
    let second_page = reader
        .list_compaction_quarantine(
            tenant_id,
            Some(CompactionQuarantineState::Quarantined),
            Some(cursor),
            2,
        )
        .await
        .unwrap();
    assert_eq!(second_page.records.len(), 1);
    assert!(second_page.next_cursor.is_none());

    let target = quarantined.remove(0);
    assert_eq!(target.state, CompactionQuarantineState::Quarantined);
    assert_eq!(
        reader
            .compaction_quarantine_history(tenant_id, target.id)
            .await
            .unwrap()
            .iter()
            .map(|event| event.state)
            .collect::<Vec<_>>(),
        vec![CompactionQuarantineState::Quarantined]
    );

    let requested_at = Utc.with_ymd_and_hms(2026, 8, 23, 10, 1, 0).unwrap();
    let requested = repositories
        .request_compaction_redrive(tenant_id, target.id, "incident-13", requested_at)
        .await
        .unwrap();
    let CompactionRedriveRequestOutcome::Requested(requested) = requested else {
        panic!("first redrive must be requested");
    };
    let redrive_id = requested.redrive_id.expect("durable redrive identity");
    assert_eq!(requested.state, CompactionQuarantineState::RedrivePending);

    assert!(matches!(
        repositories
            .request_compaction_redrive(tenant_id, target.id, "incident-13", requested_at)
            .await
            .unwrap(),
        CompactionRedriveRequestOutcome::Idempotent(record)
            if record.redrive_id == Some(redrive_id)
                && record.state == CompactionQuarantineState::RedrivePending
    ));
    assert_eq!(
        repositories
            .request_compaction_redrive(tenant_id, target.id, "different-key", requested_at)
            .await
            .unwrap(),
        CompactionRedriveRequestOutcome::Conflict
    );
    assert_eq!(
        repositories
            .request_compaction_redrive(other_tenant, target.id, "incident-13", requested_at)
            .await
            .unwrap(),
        CompactionRedriveRequestOutcome::NotFound
    );

    let pending = repositories
        .requested_compaction_redrives(tenant_id, 10)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].payload, target.payload);

    let started_at = requested_at + chrono::Duration::seconds(1);
    assert!(repositories
        .claim_compaction_redrive(tenant_id, target.id, redrive_id, started_at)
        .await
        .unwrap());
    assert!(!repositories
        .claim_compaction_redrive(
            tenant_id,
            target.id,
            redrive_id,
            started_at + chrono::Duration::seconds(119),
        )
        .await
        .unwrap());
    let reclaimed_at = started_at + chrono::Duration::seconds(121);
    assert!(repositories
        .claim_compaction_redrive(tenant_id, target.id, redrive_id, reclaimed_at)
        .await
        .unwrap());
    let recovered_at = reclaimed_at + chrono::Duration::seconds(1);
    assert!(repositories
        .mark_compaction_recovered(tenant_id, target.id, redrive_id, recovered_at)
        .await
        .unwrap());
    assert!(repositories
        .requested_compaction_redrives(tenant_id, 10)
        .await
        .unwrap()
        .is_empty());
    let recovered = reader
        .list_compaction_quarantine(
            tenant_id,
            Some(CompactionQuarantineState::Recovered),
            None,
            10,
        )
        .await
        .unwrap();
    assert_eq!(recovered.records.len(), 1);
    assert_eq!(
        recovered.records[0].redrive_completed_at,
        Some(recovered_at)
    );
    assert_eq!(
        reader
            .compaction_quarantine_history(tenant_id, target.id)
            .await
            .unwrap()
            .iter()
            .map(|event| event.state)
            .collect::<Vec<_>>(),
        vec![
            CompactionQuarantineState::Quarantined,
            CompactionQuarantineState::RedrivePending,
            CompactionQuarantineState::Redriving,
            CompactionQuarantineState::Recovered,
        ]
    );

    let reentered = repositories
        .quarantine_compaction(QuarantineCompactionInput {
            tenant_id,
            workflow_instance_id: Some(workflow_instance_id),
            payload: b"exact-compaction-envelope-0",
            source: "all-nats",
            source_reference: "sequence=99",
            failure_class: "archive",
            reason: "recovered payload failed again",
            attempts: 5,
            now: recovered_at + chrono::Duration::seconds(1),
        })
        .await
        .unwrap();
    assert_eq!(reentered.id, target.id);
    assert_eq!(reentered.state, CompactionQuarantineState::RedriveFailed);

    let next = repositories
        .request_compaction_redrive(
            tenant_id,
            target.id,
            "incident-13-second",
            recovered_at + chrono::Duration::seconds(2),
        )
        .await
        .unwrap();
    let CompactionRedriveRequestOutcome::Requested(next) = next else {
        panic!("a new key may start a later attempt after redrive failure");
    };
    assert_ne!(next.redrive_id, Some(redrive_id));
    assert_eq!(next.state, CompactionQuarantineState::RedrivePending);
}

#[tokio::test]
async fn repeated_failures_are_aggregated_and_cleared_without_losing_fingerprint_history() {
    let (_directory, repositories, _reader) = repositories().await;
    let tenant_id = TenantId::from_slug("failure-tenant");
    let now = Utc.with_ymd_and_hms(2026, 8, 23, 11, 0, 0).unwrap();
    let payload_digest = "a".repeat(64);

    let first = repositories
        .record_compaction_failure(RecordCompactionFailureInput {
            tenant_id,
            workflow_instance_id: None,
            payload_digest: &payload_digest,
            source: "all-nats",
            source_reference: "sequence=13",
            failure_class: "unknown",
            reason: "opaque failure",
            now,
        })
        .await
        .unwrap();
    assert_eq!(first.attempts, 1);
    assert!(first.should_log);

    let second = repositories
        .record_compaction_failure(RecordCompactionFailureInput {
            tenant_id,
            workflow_instance_id: None,
            payload_digest: &payload_digest,
            source: "all-nats",
            source_reference: "sequence=13",
            failure_class: "unknown",
            reason: "opaque failure",
            now: now + chrono::Duration::seconds(1),
        })
        .await
        .unwrap();
    assert_eq!(second.attempts, 2);
    assert!(second.should_log);
    assert_eq!(second.error_fingerprint, first.error_fingerprint);

    repositories
        .clear_compaction_failure(tenant_id, &payload_digest, "all-nats", "sequence=13")
        .await
        .unwrap();
    let restarted = repositories
        .record_compaction_failure(RecordCompactionFailureInput {
            tenant_id,
            workflow_instance_id: None,
            payload_digest: &payload_digest,
            source: "all-nats",
            source_reference: "sequence=13",
            failure_class: "unknown",
            reason: "new failure",
            now: now + chrono::Duration::seconds(2),
        })
        .await
        .unwrap();
    assert_eq!(restarted.attempts, 1);
}
