//! System tasks module for handling background tasks in the conductor

pub mod compaction_drain;
pub mod compaction_receiver;
pub mod events_pull;
pub mod log_uploader;

pub use compaction_drain::{
    run_compaction_drain, run_selected_compaction_drain, stage_compaction_payload,
    CompactionLogStaging,
};
pub use compaction_receiver::{build_ack, persist_compaction_projection};
pub use events_pull::{
    backfill_event_contexts, events_pull_health_channel, pull_once, resolve_event_contexts,
    run_events_pull, EventsPullClient, EventsPullConfigError, EventsPullError,
    EventsPullFailureClass, EventsPullHealth, PullOutcome, PulledEvent,
};
pub use log_uploader::{production_log_storage, purge_task_log_subject, upload_task_logs};
