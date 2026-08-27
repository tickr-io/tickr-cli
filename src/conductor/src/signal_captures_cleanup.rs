//! Terminal-state cleanup and grace-window sweep for `signal_captures`.
//!
//! Compaction marks linked rows terminal, then deletes their transient
//! tickr-ctx values through the admitted formation-specific cleaner. The
//! periodic sweep retries failed value cleanup before removing the SQL audit
//! row after its grace window.

use anyhow::{bail, Context, Result};
use async_nats::{jetstream, Client as NatsClient};
use async_trait::async_trait;
use chrono::Utc;
use std::{sync::Arc, time::Duration};
use tickr_migrations::{
    backend::WriterRepositoryBundle,
    scope_repository::{DeleteTickrCtxScopeInput, ScopeDeleteOutcome, ScopeStore},
};
use uuid::Uuid;

/// Per-tenant tickr-ctx bucket namespace. Mirrors the HTTP handler's value
/// so deletes target the same bucket the writes landed in.
const DEFAULT_CTX_NAMESPACE: &str = "default";

/// Default time a terminal row remains queryable before the repository sweep
/// deletes it. Keeps the audit trail visible long enough for post-mortem inspection
/// without indefinite storage growth.
pub const DEFAULT_GRACE: Duration = Duration::from_secs(24 * 60 * 60);

/// Default cadence for the sweep task.
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Formation-specific deletion boundary for transient Signal capture values.
#[async_trait]
pub trait SignalCaptureScopeCleaner: Send + Sync {
    async fn delete_captures(&self, signal_id: Uuid, capture_names: &[&str]) -> Result<()>;
}

/// Fresh all-NATS capture cleanup adapter.
pub struct NatsSignalCaptureScopeCleaner {
    nats: NatsClient,
}

impl NatsSignalCaptureScopeCleaner {
    pub fn new(nats: NatsClient) -> Self {
        Self { nats }
    }
}

#[async_trait]
impl SignalCaptureScopeCleaner for NatsSignalCaptureScopeCleaner {
    async fn delete_captures(&self, signal_id: Uuid, capture_names: &[&str]) -> Result<()> {
        let js = jetstream::new(self.nats.clone());
        let bucket_name = tickr_ctx::scope::bucket_for_namespace(DEFAULT_CTX_NAMESPACE);
        let Ok(kv) = js.get_key_value(&bucket_name).await else {
            return Ok(());
        };
        let signal_prefix = sanitize_segment(&signal_id.to_string());
        for name in capture_names {
            let key = format!("{}/{}", signal_prefix, sanitize_segment(name));
            kv.delete(&key)
                .await
                .with_context(|| format!("delete all-NATS Signal capture `{key}`"))?;
        }
        Ok(())
    }
}

/// Capture cleanup adapter backed only by the admitted ScopeStore role.
pub struct ScopeStoreSignalCaptureScopeCleaner {
    scope_store: Arc<dyn ScopeStore>,
}

impl ScopeStoreSignalCaptureScopeCleaner {
    pub fn new(scope_store: Arc<dyn ScopeStore>) -> Self {
        Self { scope_store }
    }
}

#[async_trait]
impl SignalCaptureScopeCleaner for ScopeStoreSignalCaptureScopeCleaner {
    async fn delete_captures(&self, signal_id: Uuid, capture_names: &[&str]) -> Result<()> {
        let signal_prefix = sanitize_segment(&signal_id.to_string());
        for name in capture_names {
            let key = format!("{}/{}", signal_prefix, sanitize_segment(name));
            let claim_id = Uuid::new_v5(
                &signal_id,
                format!("tickr-signal-capture-cleanup-v1\0{key}").as_bytes(),
            );
            let outcome = self
                .scope_store
                .delete_tickr_ctx_scope_value(DeleteTickrCtxScopeInput {
                    scope_id: signal_id,
                    claim_id,
                    key: &key,
                    now: Utc::now(),
                })
                .await
                .map_err(|error| {
                    anyhow::anyhow!("delete selected Signal capture `{key}`: {error}")
                })?;
            match outcome {
                ScopeDeleteOutcome::Deleted
                | ScopeDeleteOutcome::MissingKey
                | ScopeDeleteOutcome::Idempotent
                | ScopeDeleteOutcome::Missing => {}
                other => bail!("selected Signal capture cleanup rejected `{key}`: {other:?}"),
            }
        }
        Ok(())
    }
}

/// Terminal-state cleanup hook. Runs alongside the existing Compaction archive
/// write. Every linked row is marked terminal before its transient values are
/// deleted through the selected cleaner. Failed value deletion is retried by
/// the grace-window sweep.
pub async fn on_workflow_terminal(
    repositories: &WriterRepositoryBundle,
    cleaner: &dyn SignalCaptureScopeCleaner,
    workflow_instance_id: Uuid,
) -> Result<Vec<Uuid>> {
    let rows = repositories
        .mark_signal_captures_terminal(workflow_instance_id)
        .await
        .context("settle Trigger-derived Event variables for terminal run")?;

    let mut touched = Vec::with_capacity(rows.len());
    for row in rows {
        let capture_names = row.capture_names();
        if let Err(error) = cleaner.delete_captures(row.signal_id, &capture_names).await {
            eprintln!(
                "signal_captures_cleanup: transient value cleanup failed for {}: {} (sweep will retry)",
                row.signal_id, error
            );
        }
        touched.push(row.signal_id);
    }
    Ok(touched)
}

/// Grace-window sweep. Deletes expired SQL rows only after their transient
/// values have been deleted through the selected cleaner.
pub async fn sweep_expired(
    repositories: &WriterRepositoryBundle,
    cleaner: &dyn SignalCaptureScopeCleaner,
    grace: chrono::Duration,
) -> Result<usize> {
    let cutoff = Utc::now() - grace;
    let expired = repositories
        .expired_signal_captures(cutoff)
        .await
        .context("list expired Trigger-derived Event variables")?;
    let mut deleted = 0;
    for row in expired {
        let capture_names = row.capture_names();
        cleaner
            .delete_captures(row.signal_id, &capture_names)
            .await
            .with_context(|| format!("clean expired Signal capture scope {}", row.signal_id))?;
        if repositories
            .delete_expired_signal_captures(row.signal_id, cutoff)
            .await
            .context("delete expired Trigger-derived Event variables")?
        {
            deleted += 1;
        }
    }
    Ok(deleted)
}

/// Spawn the periodic sweep as a long-running task. Honors `interval` for
/// cadence and `grace` for the per-row age cutoff. The sweep continues
/// until `shutdown` flips to `true`.
pub fn spawn_periodic_sweep(
    repositories: Arc<WriterRepositoryBundle>,
    cleaner: Arc<dyn SignalCaptureScopeCleaner>,
    interval: Duration,
    grace: chrono::Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match sweep_expired(repositories.as_ref(), cleaner.as_ref(), grace).await {
                        Ok(0) => {}
                        Ok(n) => println!("signal_captures sweep: deleted {} expired rows", n),
                        Err(e) => eprintln!("signal_captures sweep: error: {}", e),
                    }
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

/// Mirror of `tickr_ctx::scope::sanitize_segment`. Inline rather than
/// dependency-injected for the same reason it lives inline in
/// `instance_creation_linkage` — one tiny character-class function.
fn sanitize_segment(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            'A'..='Z' | 'a'..='z' | '0'..='9' | '_' | '=' | '.' | '-' => c,
            _ => '_',
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use tickr_ctx::envelope::{Envelope, Producer, SignalSource};
    use tickr_migrations::backend::RepositoryFactory;
    use tickr_migrations::scope_repository::ScopeReadOutcome;
    use tickr_migrations::{apply_sqlite, sqlite_writer_options, MigrationTarget};
    use tickr_proto::config::DataPlaneSql;

    #[test]
    fn default_grace_is_24_hours() {
        assert_eq!(DEFAULT_GRACE, Duration::from_secs(24 * 60 * 60));
    }

    #[test]
    fn default_sweep_interval_is_one_hour() {
        assert_eq!(DEFAULT_SWEEP_INTERVAL, Duration::from_secs(60 * 60));
    }

    #[test]
    fn sanitize_segment_admits_uuid_shape() {
        let s = "11111111-2222-3333-4444-555555555555";
        assert_eq!(sanitize_segment(s), s);
    }

    #[test]
    fn sanitize_segment_replaces_illegal_chars() {
        assert_eq!(sanitize_segment("a/b c"), "a_b_c");
    }

    #[tokio::test]
    async fn selected_scope_cleaner_deletes_capture_values_without_nats() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("scope.db").display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_writer_options(&url, true).unwrap())
            .await
            .unwrap();
        apply_sqlite(MigrationTarget::Conductor, &pool)
            .await
            .unwrap();
        pool.close().await;
        let writer = Arc::new(
            RepositoryFactory::new(DataPlaneSql::Sqlite { url })
                .open_writer()
                .await
                .unwrap(),
        );
        let signal_id = Uuid::new_v4();
        let capture_name = "capture/name";
        crate::scope_working_set::write_event_captures(
            writer.as_ref(),
            DEFAULT_CTX_NAMESPACE,
            signal_id,
            &signal_id.to_string(),
            signal_id,
            &[crate::captures_extractor::NamedEnvelope {
                name: capture_name.to_owned(),
                envelope: Envelope::new(
                    "string",
                    serde_json::json!("value"),
                    false,
                    Producer::Signal {
                        signal_id,
                        source: SignalSource::Manual,
                    },
                ),
            }],
        )
        .await
        .unwrap();

        let cleaner = ScopeStoreSignalCaptureScopeCleaner::new(writer.clone());
        cleaner
            .delete_captures(signal_id, &[capture_name])
            .await
            .unwrap();
        assert_eq!(
            writer
                .read_tickr_ctx_scope(signal_id, Utc::now())
                .await
                .unwrap(),
            ScopeReadOutcome::Present(Vec::new())
        );
    }
}
