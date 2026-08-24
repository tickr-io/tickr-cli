#![cfg(not(madsim))]

use std::error::Error;

use chrono::{Duration, Utc};
use sqlx::postgres::PgPoolOptions;
use sqlx::sqlite::SqlitePoolOptions;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::{runners::AsyncRunner, ImageExt};
use tickr_migrations::activity_repository::{
    ActivityEffectKind, ActivityEffectTargetKind, ActivityEventFilter, ActivitySignalFilter,
    HttpActivityAcceptedInput, IngressActivityInput, PlannedActivityEffectInput,
    StandaloneActivitySignalInput,
};
use tickr_migrations::backend::{
    ReadOnlyRepositoryBundle, RepositoryFactory, WriterRepositoryBundle,
};
use tickr_migrations::event_repository::EventProjectionInput;
use tickr_migrations::{apply_sqlite, apply_target, sqlite_writer_options, MigrationTarget};
use tickr_proto::config::DataPlaneSql;
use uuid::Uuid;

async fn sqlite_repositories() -> Result<
    (
        tempfile::TempDir,
        WriterRepositoryBundle,
        ReadOnlyRepositoryBundle,
    ),
    Box<dyn Error>,
> {
    let directory = tempfile::tempdir()?;
    let url = format!(
        "sqlite://{}",
        directory.path().join("activity.db").display()
    );
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(sqlite_writer_options(&url, true)?)
        .await?;
    apply_sqlite(MigrationTarget::Conductor, &pool).await?;
    pool.close().await;
    let selection = DataPlaneSql::Sqlite { url };
    let writer = RepositoryFactory::new(selection.clone())
        .open_writer()
        .await?;
    let reader = RepositoryFactory::new(selection).open_read_only().await?;
    Ok((directory, writer, reader))
}

fn planned_effect(
    signal_id: Uuid,
    kind: ActivityEffectKind,
    target_kind: ActivityEffectTargetKind,
    target_id: Uuid,
    workflow_id: Option<Uuid>,
    workflow_instance_id: Option<Uuid>,
    edge_id: Option<Uuid>,
) -> PlannedActivityEffectInput {
    PlannedActivityEffectInput {
        signal_id,
        kind,
        target_kind: Some(target_kind),
        target_id: Some(target_id),
        workflow_id,
        workflow_instance_id,
        edge_id,
    }
}

async fn activity_repository_law(
    writer: &WriterRepositoryBundle,
    reader: &ReadOnlyRepositoryBundle,
) -> Result<(), Box<dyn Error>> {
    let history_boundary = reader.activity_history_started_at().await?;
    let base = Utc::now();
    let workflow_id = Uuid::new_v4();

    let second_workflow_id = Uuid::new_v4();
    let http_event_id = Uuid::new_v4();
    let http_signal_id = Uuid::new_v4();
    writer
        .record_http_activity_accepted(&HttpActivityAcceptedInput {
            event_id: http_event_id,
            signal_id: http_signal_id,
            received_at: base,
            workflow_id,
            workflow_version: Some(7),
            trigger_name: Some("http trigger".to_owned()),
            idempotency_key: Some("http-key".to_owned()),
            captures: serde_json::json!([]),
        })
        .await?;

    let nats_event_id = Uuid::new_v4();
    let nats_signal_id = Uuid::new_v4();
    let nats_trigger = IngressActivityInput {
        event_id: nats_event_id,
        signal_id: nats_signal_id,
        occurred_at: base + Duration::seconds(1),
        transport: "Nats",
        variant: "Trigger",
        workflow_id: Some(workflow_id),
        name: Some("nats trigger".to_owned()),
        idempotency_key: Some("nats-key".to_owned()),
    };
    writer
        .record_ingress_activity_received(&nats_trigger)
        .await?;
    let received = reader.activity_event(nats_event_id).await?.unwrap();
    assert_eq!(received.state, "Received");
    assert_eq!(received.result, None);
    assert!(reader
        .activity_signals_for_event(nats_event_id)
        .await?
        .is_empty());
    writer
        .mark_ingress_activity_translating(nats_event_id)
        .await?;
    let translating = reader.activity_event(nats_event_id).await?.unwrap();
    assert_eq!(translating.state, "Translating");
    assert_eq!(translating.result, None);
    writer
        .mark_ingress_activity_translating(nats_event_id)
        .await?;
    assert_eq!(
        reader.activity_event(nats_event_id).await?.unwrap().state,
        "Translating",
        "transient abandon/reclaim gap must not settle or reopen the Event"
    );
    let first_workflow_instance_id = Uuid::new_v4();
    let second_workflow_instance_id = Uuid::new_v4();
    let nats_effects = [
        planned_effect(
            nats_signal_id,
            ActivityEffectKind::Trigger,
            ActivityEffectTargetKind::Workflow,
            workflow_id,
            Some(workflow_id),
            Some(first_workflow_instance_id),
            None,
        ),
        planned_effect(
            nats_signal_id,
            ActivityEffectKind::Trigger,
            ActivityEffectTargetKind::Workflow,
            second_workflow_id,
            Some(second_workflow_id),
            Some(second_workflow_instance_id),
            None,
        ),
    ];
    writer
        .settle_ingress_activity_translated(&nats_trigger, &nats_effects)
        .await?;

    // A delivery reclaim/redelivery must not remint or rewrite the authoritative row.
    let conflicting_redelivery = IngressActivityInput {
        signal_id: nats_signal_id,
        transport: "Redis",
        variant: "Cancel",
        name: Some("must not replace persisted facts".to_owned()),
        ..nats_trigger.clone()
    };
    writer
        .record_ingress_activity_received(&conflicting_redelivery)
        .await?;
    let conflicting_effect = planned_effect(
        conflicting_redelivery.signal_id,
        ActivityEffectKind::Cancel,
        ActivityEffectTargetKind::WorkflowInstance,
        Uuid::new_v4(),
        None,
        None,
        None,
    );
    writer
        .settle_ingress_activity_translated(
            &conflicting_redelivery,
            std::slice::from_ref(&conflicting_effect),
        )
        .await?;

    let redis_wakeup_event_id = Uuid::new_v4();
    let redis_wakeup_signal_id = Uuid::new_v4();
    let redis_wakeup = IngressActivityInput {
        event_id: redis_wakeup_event_id,
        signal_id: redis_wakeup_signal_id,
        occurred_at: base + Duration::seconds(2),
        transport: "Redis",
        variant: "Wakeup",
        workflow_id: None,
        name: Some("cache-ready".to_owned()),
        idempotency_key: Some("redis-wakeup-key".to_owned()),
    };
    writer
        .record_ingress_activity_received(&redis_wakeup)
        .await?;
    writer
        .mark_ingress_activity_translating(redis_wakeup_event_id)
        .await?;
    writer
        .settle_ingress_activity_translated(&redis_wakeup, &[])
        .await?;

    let rejected_event_id = Uuid::new_v4();
    let rejected_signal_id = Uuid::new_v4();
    let rejected = IngressActivityInput {
        event_id: rejected_event_id,
        signal_id: rejected_signal_id,
        occurred_at: base + Duration::seconds(3),
        transport: "Redis",
        variant: "Cancel",
        workflow_id: None,
        name: None,
        idempotency_key: Some("redis-rejected-key".to_owned()),
    };
    writer.record_ingress_activity_received(&rejected).await?;
    writer
        .mark_ingress_activity_translating(rejected_event_id)
        .await?;
    writer
        .settle_ingress_activity_rejected(rejected_event_id, "InputValidation")
        .await?;

    let operator_wakeup_id = Uuid::new_v4();
    let operator_cancel_id = Uuid::new_v4();
    let replay_trigger_id = Uuid::new_v4();
    let replay_resume_id = Uuid::new_v4();
    let operator_cancel_effects = [
        planned_effect(
            operator_cancel_id,
            ActivityEffectKind::Cancel,
            ActivityEffectTargetKind::WorkflowInstance,
            Uuid::new_v4(),
            None,
            None,
            None,
        ),
        planned_effect(
            operator_cancel_id,
            ActivityEffectKind::Cancel,
            ActivityEffectTargetKind::ByTag,
            Uuid::new_v4(),
            None,
            None,
            None,
        ),
    ];
    let replay_trigger_effect = planned_effect(
        replay_trigger_id,
        ActivityEffectKind::ReplayTrigger,
        ActivityEffectTargetKind::ReplayRun,
        Uuid::new_v4(),
        Some(workflow_id),
        None,
        None,
    );
    let replay_resume_effect = planned_effect(
        replay_resume_id,
        ActivityEffectKind::ReplayResume,
        ActivityEffectTargetKind::ReplayRun,
        replay_trigger_effect.target_id.unwrap(),
        Some(workflow_id),
        None,
        None,
    );
    let standalone = [
        (
            StandaloneActivitySignalInput {
                signal_id: operator_wakeup_id,
                minted_at: base + Duration::seconds(4),
                variant: "Wakeup",
                source_kind: "OperatorCommand",
            },
            Vec::new(),
        ),
        (
            StandaloneActivitySignalInput {
                signal_id: operator_cancel_id,
                minted_at: base + Duration::seconds(5),
                variant: "Cancel",
                source_kind: "OperatorCommand",
            },
            operator_cancel_effects.to_vec(),
        ),
        (
            StandaloneActivitySignalInput {
                signal_id: replay_trigger_id,
                minted_at: base + Duration::seconds(6),
                variant: "Trigger",
                source_kind: "OperatorCommand",
            },
            vec![replay_trigger_effect],
        ),
        (
            StandaloneActivitySignalInput {
                signal_id: replay_resume_id,
                minted_at: base + Duration::seconds(7),
                variant: "Resume",
                source_kind: "Internal",
            },
            vec![replay_resume_effect],
        ),
    ];
    for (input, effects) in standalone {
        writer
            .record_standalone_activity_signal(&input, &effects)
            .await?;
        writer
            .record_standalone_activity_signal(&input, &effects)
            .await?;
    }
    let by_tag_zero_id = Uuid::new_v4();
    let by_tag_applied_id = Uuid::new_v4();
    for (signal_id, matched_count, seconds) in [(by_tag_zero_id, 0, 30), (by_tag_applied_id, 4, 31)]
    {
        let effect = PlannedActivityEffectInput {
            signal_id,
            kind: ActivityEffectKind::Cancel,
            target_kind: Some(ActivityEffectTargetKind::ByTag),
            target_id: None,
            workflow_id: None,
            workflow_instance_id: None,
            edge_id: None,
        };
        writer
            .record_standalone_activity_signal(
                &StandaloneActivitySignalInput {
                    signal_id,
                    minted_at: base + Duration::seconds(seconds),
                    variant: "Cancel",
                    source_kind: "OperatorCommand",
                },
                &[effect],
            )
            .await?;
        assert!(writer.mark_activity_signal_dispatching(signal_id).await?);
        assert!(
            writer
                .settle_activity_signal_from_authoritative_count(signal_id, matched_count)
                .await?
        );
    }
    let by_tag_zero = reader.activity_signal(by_tag_zero_id).await?.unwrap();
    assert_eq!(by_tag_zero.state, "Settled");
    assert_eq!(by_tag_zero.result.as_deref(), Some("NoEffect"));
    assert_eq!(by_tag_zero.applied_effect_count, 0);
    let by_tag_applied = reader.activity_signal(by_tag_applied_id).await?.unwrap();
    assert_eq!(by_tag_applied.state, "Settled");
    assert_eq!(by_tag_applied.result.as_deref(), Some("Applied"));
    assert_eq!(by_tag_applied.applied_effect_count, 1);
    let by_tag_effect = reader
        .activity_effects(by_tag_applied_id)
        .await?
        .pop()
        .unwrap();
    assert_eq!(by_tag_effect.kind, "Cancel");
    assert_eq!(by_tag_effect.target_kind.as_deref(), Some("ByTag"));
    assert_eq!(by_tag_effect.authoritative_evidence_count, Some(4));
    assert!(
        writer
            .mark_activity_signal_dispatching(nats_signal_id)
            .await?
    );
    let first_server_event_id = Uuid::new_v4();
    let second_server_event_id = Uuid::new_v4();
    let applying_event = |id: Uuid, workflow_instance_id: Uuid, seconds: i64| {
        EventProjectionInput {
            id,
            ts: base + Duration::seconds(seconds),
            event_type: "WorkflowInstanceCreated".to_owned(),
            payload: serde_json::json!({
                "WorkflowInstanceCreated": {
                    "originating_signal_id": nats_signal_id,
                    "workflow_instance_id": workflow_instance_id,
                }
            }),
            archived_at: base + Duration::seconds(seconds),
        }
        .with_derived_context()
    };
    let unrelated_server_event_id = Uuid::new_v4();
    assert_eq!(
        writer
            .insert_event_page(&[applying_event(
                unrelated_server_event_id,
                Uuid::new_v4(),
                19,
            )])
            .await?,
        1
    );
    assert!(
        reader
            .activity_event(unrelated_server_event_id)
            .await?
            .is_none(),
        "pre-feature Server Events remain absent from Activity"
    );
    let unmatched_evidence = reader.activity_signal(nats_signal_id).await?.unwrap();
    assert_eq!(unmatched_evidence.state, "Dispatching");
    assert_eq!(unmatched_evidence.applied_effect_count, 0);
    assert!(reader
        .activity_effects(nats_signal_id)
        .await?
        .iter()
        .all(|effect| effect.server_event_id.is_none()));
    let first_evidence = applying_event(first_server_event_id, first_workflow_instance_id, 20);
    assert_eq!(
        writer.insert_event_page(&[first_evidence.clone()]).await?,
        1
    );
    assert_eq!(writer.insert_event_page(&[first_evidence]).await?, 0);
    let partially_evidenced = reader.activity_signal(nats_signal_id).await?.unwrap();
    assert_eq!(partially_evidenced.state, "Dispatching");
    assert_eq!(partially_evidenced.result, None);
    assert_eq!(partially_evidenced.applied_effect_count, 1);
    assert_eq!(
        writer
            .insert_event_page(&[applying_event(
                second_server_event_id,
                second_workflow_instance_id,
                21,
            )])
            .await?,
        1
    );
    assert!(
        writer
            .mark_activity_signal_dispatching(operator_cancel_id)
            .await?
    );
    assert!(
        !writer
            .mark_activity_signal_dispatching(operator_cancel_id)
            .await?
    );
    assert!(
        writer
            .mark_activity_signal_dispatching(replay_trigger_id)
            .await?
    );
    assert!(
        writer
            .mark_activity_signal_dispatching(replay_resume_id)
            .await?
    );

    let nats_event = reader.activity_event(nats_event_id).await?.unwrap();
    assert_eq!(nats_event.transport, "Nats");
    assert_eq!(nats_event.trigger_name.as_deref(), Some("nats trigger"));
    assert_eq!(nats_event.state, "Settled");
    assert_eq!(nats_event.result.as_deref(), Some("Translated"));
    let nats_signal = reader.activity_signal(nats_signal_id).await?.unwrap();
    assert_eq!(nats_signal.event_id, Some(nats_event_id));
    assert_eq!(nats_signal.variant, "Trigger");
    assert_eq!(nats_signal.source_kind, "ExternalEvent");
    assert_eq!(nats_signal.expected_effect_count, Some(2));
    assert_eq!(nats_signal.state, "Settled");
    assert_eq!(nats_signal.result.as_deref(), Some("Applied"));
    assert_eq!(nats_signal.applied_effect_count, 2);
    let applied_effects = reader.activity_effects(nats_signal_id).await?;
    assert_eq!(applied_effects.len(), 2);
    assert_eq!(
        applied_effects
            .iter()
            .filter_map(|effect| effect.workflow_instance_id)
            .collect::<std::collections::HashSet<_>>(),
        std::collections::HashSet::from([first_workflow_instance_id, second_workflow_instance_id,])
    );
    assert_eq!(
        applied_effects
            .iter()
            .filter_map(|effect| effect.server_event_id)
            .collect::<std::collections::HashSet<_>>(),
        std::collections::HashSet::from([first_server_event_id, second_server_event_id])
    );
    assert!(applied_effects.iter().all(|effect| effect.kind == "Trigger"
        && effect.target_kind.as_deref() == Some("Workflow")
        && effect.server_event_occurred_at.is_some()
        && effect.authoritative_evidence_count == Some(1)));

    let zero_effect_signal = reader
        .activity_signal(redis_wakeup_signal_id)
        .await?
        .unwrap();
    assert_eq!(zero_effect_signal.variant, "Wakeup");
    assert_eq!(zero_effect_signal.state, "Settled");
    assert_eq!(zero_effect_signal.result.as_deref(), Some("NoEffect"));
    assert_eq!(zero_effect_signal.expected_effect_count, Some(0));
    assert_eq!(zero_effect_signal.applied_effect_count, 0);

    let rejected_event = reader.activity_event(rejected_event_id).await?.unwrap();
    assert_eq!(rejected_event.state, "Settled");
    assert_eq!(rejected_event.result.as_deref(), Some("Rejected"));
    assert_eq!(
        rejected_event.rejection_reason.as_deref(),
        Some("InputValidation")
    );
    assert!(reader.activity_signal(rejected_signal_id).await?.is_none());
    assert!(reader
        .activity_signals_for_event(rejected_event_id)
        .await?
        .is_empty());

    let operator_wakeup = reader.activity_signal(operator_wakeup_id).await?.unwrap();
    assert_eq!(operator_wakeup.event_id, None);
    assert_eq!(operator_wakeup.source_kind, "OperatorCommand");
    assert_eq!(operator_wakeup.state, "Settled");
    assert_eq!(operator_wakeup.result.as_deref(), Some("NoEffect"));
    let resume = reader.activity_signal(replay_resume_id).await?.unwrap();
    assert_eq!(resume.event_id, None);
    assert_eq!(resume.variant, "Resume");
    assert_eq!(resume.source_kind, "Internal");
    assert_eq!(resume.state, "Dispatching");
    assert_eq!(resume.result, None);

    // Repeated values are OR within a dimension; dimensions and time bounds are AND.
    let events = reader
        .activity_events_page_filtered(
            &ActivityEventFilter {
                occurred_after: Some(base),
                occurred_before: Some(base + Duration::seconds(4)),
                states: vec!["Settled".to_owned()],
                results: vec!["Translated".to_owned(), "Rejected".to_owned()],
                transports: vec!["Nats".to_owned(), "Redis".to_owned()],
            },
            None,
            None,
            200,
        )
        .await?;
    assert_eq!(events.matching_count, 3);
    assert_eq!(events.items.len(), 3);
    assert!(events.items.iter().all(|event| event.transport != "Http"));

    let signals = reader
        .activity_signals_page_filtered(
            &ActivitySignalFilter {
                occurred_after: Some(base + Duration::seconds(1)),
                occurred_before: Some(base + Duration::seconds(6)),
                states: vec!["Settled".to_owned(), "Dispatching".to_owned()],
                results: Vec::new(),
                variants: vec!["Wakeup".to_owned(), "Cancel".to_owned()],
                source_kinds: vec!["ExternalEvent".to_owned(), "OperatorCommand".to_owned()],
            },
            None,
            None,
            200,
        )
        .await?;
    assert_eq!(signals.matching_count, 3);
    assert!(signals
        .items
        .iter()
        .all(|signal| signal.variant != "Trigger"));

    // Forward-compatible results are valid filters, but current writers never fabricate them.
    for result in ["Unmatched", "PartiallyTranslated"] {
        let page = reader
            .activity_events_page_filtered(
                &ActivityEventFilter {
                    results: vec![result.to_owned()],
                    ..ActivityEventFilter::default()
                },
                None,
                None,
                200,
            )
            .await?;
        assert_eq!(page.matching_count, 0, "unexpected persisted {result}");
        assert!(page.items.is_empty());
    }
    for result in ["PartiallyApplied", "Failed"] {
        let page = reader
            .activity_signals_page_filtered(
                &ActivitySignalFilter {
                    results: vec![result.to_owned()],
                    ..ActivitySignalFilter::default()
                },
                None,
                None,
                200,
            )
            .await?;
        assert_eq!(page.matching_count, 0, "unexpected persisted {result}");
        assert!(page.items.is_empty());
    }

    // Snapshot count and high-water stay fixed while a new matching row arrives.
    let first = reader.activity_signals_page(None, None, 2).await?;
    assert_eq!(first.items.len(), 2);
    let original_count = first.matching_count;
    let before = first.items.last().unwrap().seq;
    let snapshot_signal_id = Uuid::new_v4();
    writer
        .record_standalone_activity_signal(
            &StandaloneActivitySignalInput {
                signal_id: snapshot_signal_id,
                minted_at: base + Duration::seconds(8),
                variant: "Cancel",
                source_kind: "OperatorCommand",
            },
            &[],
        )
        .await?;
    let older = reader
        .activity_signals_page(first.high_water, Some(before), 200)
        .await?;
    assert_eq!(older.matching_count, original_count);
    assert!(older.items.iter().all(|row| row.seq < before));
    assert_eq!(
        reader.activity_history_started_at().await?,
        history_boundary
    );

    Ok(())
}

#[tokio::test]
async fn sqlite_activity_repository_obeys_complete_coverage_law() -> Result<(), Box<dyn Error>> {
    let (_directory, writer, reader) = sqlite_repositories().await?;
    activity_repository_law(&writer, &reader).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_activity_repository_obeys_complete_coverage_law() -> Result<(), Box<dyn Error>> {
    let container = match Postgres::default()
        .with_env_var("POSTGRES_HOST_AUTH_METHOD", "trust")
        .start()
        .await
    {
        Ok(container) => container,
        Err(error) => {
            eprintln!("skipping: testcontainers Postgres unavailable: {error}");
            return Ok(());
        }
    };
    let port = container.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres@127.0.0.1:{port}/postgres");
    let pool = PgPoolOptions::new().connect(&url).await?;
    apply_target(MigrationTarget::Conductor, &pool).await?;
    pool.close().await;
    let selection = DataPlaneSql::Postgres { url };
    let writer = RepositoryFactory::new(selection.clone())
        .open_writer()
        .await?;
    let reader = RepositoryFactory::new(selection).open_read_only().await?;

    activity_repository_law(&writer, &reader).await
}
