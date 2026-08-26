//! Relay module for handling conductor relay communications

pub mod dispatch_gates;
mod service;

pub use service::authoritative_guest_admission;
pub use service::await_relay_settlement;
pub use service::cancel_ack_consumer;
pub use service::cancel_relay_settlement;
pub use service::drain_attempt_outcomes;
pub use service::drain_attempt_outcomes_with_writer;
pub use service::drain_cancel_acks;
pub use service::drain_task_event_source;
pub use service::drain_task_events;
pub use service::ensure_liveness_bucket;
pub use service::ensure_task_dispatch_stream;
pub use service::forward_workflow_registration_bytes;
pub use service::gate_outcome_effect_id;
pub use service::init_relay_tx;
pub use service::liveness_marker_consumer;
pub use service::persist_signal_applied_evidence;
pub use service::probe_relay_admission;
pub use service::publish_dispatch_and_deliver;
pub use service::record_relay_settlement;
pub use service::request_loop_control;
pub use service::run_streaming;
pub use service::run_streaming_with_roles;
pub use service::run_streaming_with_task_events;
pub use service::send_compaction_ack;
pub use service::send_gate_outcome;
pub use service::send_patch_workflow_instance;
pub use service::send_signal;
pub use service::send_workflow_registration;
pub use service::signal_effect_id;
#[cfg(test)]
pub(crate) use service::stage_compaction;
pub use service::task_event_consumer;
pub use service::tracked_task_event_delivery_message;
pub use service::try_send_gate_outcome;
pub use service::try_send_signal;
pub use service::LivenessDeadlineSelection;
pub use service::NatsTaskDispatchPublisher;
pub use service::TrySendOutcome;
pub use service::{run_streaming_lite, LiteRelayRoles};
pub use service::{NatsTaskEventConsumer, NatsTaskEventWriter};
pub use service::{TaskEventProjection, TaskEventProjector};
