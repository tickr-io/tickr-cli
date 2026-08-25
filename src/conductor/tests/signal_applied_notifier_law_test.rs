//! SignalAppliedNotifier laws shared by fresh all-NATS and Tickr Lite.

#![cfg(not(madsim))]

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use sqlx::sqlite::SqlitePoolOptions;
use tempfile::TempDir;
use testcontainers_modules::nats::{Nats, NatsServerCmd};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::ImageExt;
use tickr_conductor::cancel_pipeline::{
    process_cancel, process_cancel_local, CancelOutcome, CancelRequest, CancelTargetBody,
};
use tickr_conductor::signal_applied_notifier::{
    all_nats_signal_applied_notifications, signal_applied_notifications,
    SharedSignalAppliedReconciliationStream, SignalAppliedNotificationRoles,
};
use tickr_migrations::activity_repository::{
    ActivityEffectKind, ActivityEffectTargetKind, PlannedActivityEffectInput,
    StandaloneActivitySignalInput,
};
use tickr_migrations::backend::{
    ReadOnlyRepositoryBundle, RepositoryFactory, WriterRepositoryBundle,
};
use tickr_proto::codec::signal::decode_signal;
use tickr_proto::config::DataPlaneSql;
use tickr_proto::signal as sp;
use tickr_proto::{ConductorRelayMessage, EntityType, RelayDelivery};
use tokio::sync::mpsc;
use uuid::Uuid;

mod common;

#[derive(Clone, Copy, Debug)]
enum BackendKind {
    AllNats,
    Lite,
}

enum LawBackend {
    AllNats {
        writer: Arc<WriterRepositoryBundle>,
        reader: Arc<ReadOnlyRepositoryBundle>,
        nats: async_nats::Client,
        notifications: SharedSignalAppliedReconciliationStream,
        _roles: SignalAppliedNotificationRoles,
        _container: testcontainers_modules::testcontainers::ContainerAsync<Nats>,
        _database: common::DbGuard,
    },
    Lite {
        writer: Arc<WriterRepositoryBundle>,
        reader: Arc<ReadOnlyRepositoryBundle>,
        notifications: SharedSignalAppliedReconciliationStream,
        _roles: SignalAppliedNotificationRoles,
        _directory: TempDir,
    },
}

impl LawBackend {
    async fn start(kind: BackendKind) -> Option<Self> {
        match kind {
            BackendKind::AllNats => {
                let (database, pool) = common::test_db().await?;
                let command = NatsServerCmd::default().with_jetstream();
                let container = match Nats::default().with_cmd(&command).start().await {
                    Ok(container) => container,
                    Err(error) => {
                        eprintln!("skipping fresh all-NATS Signal notifier laws: {error}");
                        return None;
                    }
                };
                let port = container.get_host_port_ipv4(4222).await.ok()?;
                let nats = async_nats::connect(format!("nats://127.0.0.1:{port}"))
                    .await
                    .ok()?;
                let roles = all_nats_signal_applied_notifications(nats.clone())
                    .await
                    .ok()?;
                Some(Self::AllNats {
                    writer: Arc::new(WriterRepositoryBundle::from_postgres_pool(pool.clone())),
                    reader: Arc::new(ReadOnlyRepositoryBundle::from_postgres_pool(pool)),
                    nats,
                    notifications: roles.reconciliation(),
                    _roles: roles,
                    _container: container,
                    _database: database,
                })
            }
            BackendKind::Lite => {
                let directory = TempDir::new().unwrap();
                let url = format!(
                    "sqlite://{}",
                    directory.path().join("signal-notifier-law.db").display()
                );
                let pool = SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect_with(tickr_migrations::sqlite_writer_options(&url, true).unwrap())
                    .await
                    .unwrap();
                tickr_migrations::apply_sqlite(tickr_migrations::MigrationTarget::Conductor, &pool)
                    .await
                    .unwrap();
                pool.close().await;
                let factory = RepositoryFactory::new(DataPlaneSql::Sqlite { url });
                let writer = factory.open_writer().await.unwrap();
                let reader = factory.open_read_only().await.unwrap();
                let (notifier, notifications) =
                    signal_applied_notifications(NonZeroUsize::new(1).unwrap());
                let roles = SignalAppliedNotificationRoles::new(notifier, notifications);
                Some(Self::Lite {
                    writer: Arc::new(writer),
                    reader: Arc::new(reader),
                    notifications: roles.reconciliation(),
                    _roles: roles,
                    _directory: directory,
                })
            }
        }
    }

    fn writer(&self) -> Arc<WriterRepositoryBundle> {
        match self {
            Self::AllNats { writer, .. } | Self::Lite { writer, .. } => Arc::clone(writer),
        }
    }

    fn reader(&self) -> Arc<ReadOnlyRepositoryBundle> {
        match self {
            Self::AllNats { reader, .. } | Self::Lite { reader, .. } => Arc::clone(reader),
        }
    }

    async fn cancel(&self, request: CancelRequest) -> Result<CancelOutcome, String> {
        match self {
            Self::AllNats {
                writer,
                nats,
                notifications,
                ..
            } => process_cancel(writer, nats, notifications.as_ref(), request)
                .await
                .map_err(|error| error.to_string()),
            Self::Lite {
                writer,
                notifications,
                ..
            } => process_cancel_local(writer, notifications.as_ref(), request)
                .await
                .map_err(|error| error.to_string()),
        }
    }
}

async fn exercise_backend(kind: BackendKind) {
    let Some(backend) = LawBackend::start(kind).await else {
        return;
    };
    let (relay_tx, mut relay_rx) = mpsc::channel::<ConductorRelayMessage>(1);
    tickr_conductor::relay::init_relay_tx(relay_tx).await;

    let materialization_repository = backend.writer();
    let backend_activity_reader = backend.reader();
    let persist_evidence = tokio::spawn(async move {
        let message = tokio::time::timeout(Duration::from_secs(2), relay_rx.recv())
            .await
            .expect("cancel reaches relay")
            .expect("relay remains open");
        assert_eq!(message.entity_type, EntityType::RelayDelivery as i32);
        let delivery =
            RelayDelivery::decode(message.payload.as_slice()).expect("decode RelayDelivery");
        assert_eq!(delivery.effect_kind, EntityType::Signal as i32);
        let signal = decode_signal(&delivery.payload).expect("decode Cancel Signal");
        let signal_id = Uuid::parse_str(&signal.signal_id).expect("Signal identity is a UUID");
        let activity_reader = backend_activity_reader;
        let activity = activity_reader
            .activity_signal(signal_id)
            .await
            .expect("read planned Cancel Activity")
            .expect("Cancel Activity exists before application");
        assert_eq!(activity.state, "Dispatching");
        assert_eq!(activity.result, None);
        assert_eq!(activity.expected_effect_count, Some(1));
        let planned = activity_reader
            .activity_effects(signal_id)
            .await
            .expect("read planned Cancel effect");
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].kind, "Cancel");
        assert_eq!(planned[0].target_kind.as_deref(), Some("ByTag"));
        assert_eq!(planned[0].authoritative_evidence_count, None);

        let applied = sp::SignalApplied {
            signal_id: signal_id.to_string(),
            matched_count: 7,
            workflow_instance_id: None,
            instance_admission_rejection: None,
        };
        assert_eq!(
            tickr_conductor::relay::persist_signal_applied_evidence(
                materialization_repository.as_ref(),
                &applied,
            )
            .await
            .expect("persist authoritative SignalApplied evidence"),
            signal_id
        );
        assert_eq!(
            tickr_conductor::relay::persist_signal_applied_evidence(
                materialization_repository.as_ref(),
                &applied,
            )
            .await
            .expect("duplicate SignalApplied evidence converges"),
            signal_id
        );
        signal_id
    });

    let started = tokio::time::Instant::now();
    let outcome = backend
        .cancel(CancelRequest {
            target: CancelTargetBody::ByTag {
                filter: HashMap::from([("env".to_owned(), "prod".to_owned())]),
            },
            note: Some("role law".to_owned()),
            idempotency_key: None,
        })
        .await
        .unwrap_or_else(|error| panic!("{kind:?} cancel failed: {error}"));
    let signal_id = persist_evidence
        .await
        .expect("SignalApplied evidence worker");

    match outcome {
        CancelOutcome::ByTag {
            signal_id: outcome_id,
            instances_matched,
        } => {
            assert_eq!(outcome_id, signal_id);
            assert_eq!(instances_matched, 7);
        }
        _ => panic!("{kind:?} returned the wrong cancel outcome"),
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{kind:?} waited for a suppressed notification instead of bounded reconciliation"
    );
    assert_eq!(
        tickr_conductor::signal_cancels::materialized_count(backend.writer().as_ref(), signal_id,)
            .await
            .expect("read durable materialization"),
        Some(7)
    );
    let settled = backend
        .reader()
        .activity_signal(signal_id)
        .await
        .expect("read settled Cancel Activity")
        .expect("Cancel Activity remains durable");
    assert_eq!(settled.state, "Settled");
    assert_eq!(settled.result.as_deref(), Some("Applied"));
    assert_eq!(settled.expected_effect_count, Some(1));
    assert_eq!(settled.applied_effect_count, 1);
    let effects = backend
        .reader()
        .activity_effects(signal_id)
        .await
        .expect("read evidenced Cancel effect");
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].authoritative_evidence_count, Some(7));
    assert_authoritative_settlement_without_legacy_row(&backend, 0).await;
    assert_authoritative_settlement_without_legacy_row(&backend, 11).await;
    assert_instance_admission_settlement(&backend).await;
}

async fn assert_authoritative_settlement_without_legacy_row(
    backend: &LawBackend,
    matched_count: u32,
) {
    let signal_id = Uuid::new_v4();
    let writer = backend.writer();
    let reader = backend.reader();
    let effects = [PlannedActivityEffectInput {
        signal_id,
        kind: ActivityEffectKind::Cancel,
        target_kind: Some(ActivityEffectTargetKind::ByTag),
        target_id: None,
        workflow_id: None,
        workflow_instance_id: None,
        edge_id: None,
    }];
    writer
        .record_standalone_activity_signal(
            &StandaloneActivitySignalInput {
                signal_id,
                minted_at: chrono::Utc::now(),
                variant: "Cancel",
                source_kind: "OperatorCommand",
            },
            &effects,
        )
        .await
        .expect("record standalone ByTag Cancel Activity");
    assert!(writer
        .mark_activity_signal_dispatching(signal_id)
        .await
        .expect("mark ByTag Cancel Activity Dispatching"));

    assert_eq!(
        tickr_conductor::signal_cancels::materialized_count(writer.as_ref(), signal_id)
            .await
            .expect("confirm legacy Signal Cancel is absent"),
        None
    );
    let planned_signal = reader
        .activity_signal(signal_id)
        .await
        .expect("read planned ByTag Cancel Activity")
        .expect("planned ByTag Cancel Activity exists");
    assert_eq!(planned_signal.state, "Dispatching");
    assert_eq!(planned_signal.result, None);
    assert_eq!(planned_signal.expected_effect_count, Some(1));
    let planned_effects = reader
        .activity_effects(signal_id)
        .await
        .expect("read planned ByTag Cancel effect");
    assert_eq!(planned_effects.len(), 1);
    assert_eq!(planned_effects[0].signal_id, signal_id);
    assert_eq!(planned_effects[0].kind, "Cancel");
    assert_eq!(planned_effects[0].target_kind.as_deref(), Some("ByTag"));
    assert_eq!(planned_effects[0].authoritative_evidence_count, None);
    let planned_signal_seq = planned_signal.seq;
    let planned_effect_observed_at = planned_effects[0].observed_at;

    let applied = sp::SignalApplied {
        signal_id: signal_id.to_string(),
        matched_count,
        workflow_instance_id: None,
        instance_admission_rejection: None,
    };
    let persisted_signal_id =
        tickr_conductor::relay::persist_signal_applied_evidence(writer.as_ref(), &applied)
            .await
            .expect("persist authoritative Activity evidence without legacy row");
    let duplicate_signal_id =
        tickr_conductor::relay::persist_signal_applied_evidence(writer.as_ref(), &applied)
            .await
            .expect("duplicate authoritative Activity evidence converges");
    assert_eq!(persisted_signal_id, signal_id);
    assert_eq!(duplicate_signal_id, signal_id);
    assert_eq!(
        tickr_conductor::signal_cancels::materialized_count(writer.as_ref(), signal_id)
            .await
            .expect("legacy Signal Cancel remains absent"),
        None
    );

    let settled_signal = reader
        .activity_signal(signal_id)
        .await
        .expect("read settled ByTag Cancel Activity")
        .expect("settled ByTag Cancel Activity remains durable");
    assert_eq!(settled_signal.seq, planned_signal_seq);
    assert_eq!(settled_signal.signal_id, signal_id);
    assert_eq!(settled_signal.state, "Settled");
    assert_eq!(
        settled_signal.result.as_deref(),
        Some(if matched_count == 0 {
            "NoEffect"
        } else {
            "Applied"
        })
    );
    assert_eq!(settled_signal.expected_effect_count, Some(1));
    assert_eq!(
        settled_signal.applied_effect_count,
        if matched_count == 0 { 0 } else { 1 }
    );
    let settled_effects = reader
        .activity_effects(signal_id)
        .await
        .expect("read settled ByTag Cancel effect");
    assert_eq!(settled_effects.len(), 1);
    assert_eq!(settled_effects[0].signal_id, signal_id);
    assert_eq!(settled_effects[0].kind, "Cancel");
    assert_eq!(settled_effects[0].target_kind.as_deref(), Some("ByTag"));
    assert_eq!(
        settled_effects[0].authoritative_evidence_count,
        Some(i64::from(matched_count))
    );
    assert_eq!(settled_effects[0].observed_at, planned_effect_observed_at);
}

async fn assert_instance_admission_settlement(backend: &LawBackend) {
    use tickr_migrations::activity_repository::InstanceAdmissionResult;

    let signal_id = Uuid::new_v4();
    let workflow_id = Uuid::new_v4();
    backend
        .writer()
        .record_standalone_activity_signal(
            &StandaloneActivitySignalInput {
                signal_id,
                minted_at: chrono::Utc::now(),
                variant: "Trigger",
                source_kind: "OperatorCommand",
            },
            &[PlannedActivityEffectInput {
                signal_id,
                kind: ActivityEffectKind::Trigger,
                target_kind: Some(ActivityEffectTargetKind::Workflow),
                target_id: Some(workflow_id),
                workflow_id: Some(workflow_id),
                workflow_instance_id: None,
                edge_id: None,
            }],
        )
        .await
        .expect("record Trigger Activity");
    assert!(backend
        .writer()
        .mark_activity_signal_dispatching(signal_id)
        .await
        .unwrap());

    let applied = sp::SignalApplied {
        signal_id: signal_id.to_string(),
        matched_count: 0,
        workflow_instance_id: None,
        instance_admission_rejection: Some(sp::InstanceAdmissionRejection {
            reason: sp::InstanceAdmissionRejectionReason::WorkflowConcurrencyLimit as i32,
            lease_deadline: None,
            tenant_lifecycle: None,
            workflow_version: None,
            limit: Some(10),
        }),
    };
    tickr_conductor::relay::persist_signal_applied_evidence(backend.writer().as_ref(), &applied)
        .await
        .expect("persist typed instance admission rejection");
    tickr_conductor::relay::persist_signal_applied_evidence(backend.writer().as_ref(), &applied)
        .await
        .expect("duplicate typed rejection converges");

    let stored = backend
        .writer()
        .instance_admission_result(signal_id)
        .await
        .unwrap()
        .expect("typed admission rejection remains durable");
    let InstanceAdmissionResult::Rejected(rejection) = stored else {
        panic!("expected rejected instance admission");
    };
    assert_eq!(rejection.code, "WORKFLOW_CONCURRENCY_LIMIT");
    assert_eq!(rejection.limit, Some(10));
    let signal = backend
        .reader()
        .activity_signal(signal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(signal.state, "Settled");
    assert_eq!(signal.result.as_deref(), Some("Failed"));
    assert_eq!(signal.applied_effect_count, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signal_applied_evidence_and_suppressed_notifications_obey_every_backend() {
    for kind in [BackendKind::AllNats, BackendKind::Lite] {
        exercise_backend(kind).await;
    }
}
