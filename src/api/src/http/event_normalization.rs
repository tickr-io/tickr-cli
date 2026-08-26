//! Presentation-neutral normalization of retained Tenant Event payloads.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventEntityKind {
    Tenant,
    Workflow,
    WorkflowInstance,
    Task,
    TaskInstance,
    Edge,
    Signal,
    Executor,
    Patch,
    ExternalEvent,
    Loop,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq, Eq)]
pub struct EventSubject {
    pub kind: EventEntityKind,
    pub id: Uuid,
    pub code: Option<String>,
    pub name: Option<String>,
    pub workflow_id: Option<Uuid>,
    pub workflow_instance_id: Option<Uuid>,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq, Eq)]
pub struct EventReference {
    pub kind: EventEntityKind,
    pub id: Uuid,
    pub code: Option<String>,
    pub name: Option<String>,
    pub workflow_id: Option<Uuid>,
    pub workflow_instance_id: Option<Uuid>,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventTriggerProvenance {
    Cron,
    Manual {
        signal_id: Uuid,
    },
    External {
        signal_id: Uuid,
    },
    Wakeup {
        signal_id: Uuid,
        name: String,
    },
    Replay {
        signal_id: Uuid,
        source_instance_id: Uuid,
        resume_from: Vec<Uuid>,
        pre_grounded: Vec<Uuid>,
    },
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventCancelReason {
    User,
    Timeout,
    External,
    Dependency,
    Executor,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventTaskFailureReason {
    ExecutorReported,
    ExecutionTimeout,
    LivenessTimeout,
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventFacts {
    CreateWorkflowInstance {
        workflow_id: Uuid,
        scheduled_at: Option<DateTime<Utc>>,
        trigger_provenance: EventTriggerProvenance,
        requested_workflow_instance_id: Option<Uuid>,
        replay_seed_present: bool,
    },
    CancelWorkflowInstance {
        workflow_instance_id: Uuid,
        node_id: Option<Uuid>,
        reason: EventCancelReason,
    },
    WorkflowSubmitted {
        workflow_id: Uuid,
        workflow_version: i64,
    },
    WorkflowActive {
        workflow_id: Uuid,
        workflow_version: i64,
    },
    WorkflowInactive {
        workflow_id: Uuid,
        workflow_version: i64,
    },
    WorkflowInstanceCreated {
        workflow_instance_id: Uuid,
        originating_signal_id: Option<Uuid>,
    },
    WorkflowTriggered {
        workflow_instance_id: Uuid,
    },
    WorkflowCompleted {
        workflow_instance_id: Uuid,
    },
    WorkflowFailed {
        workflow_instance_id: Uuid,
    },
    WorkflowCancelled {
        workflow_instance_id: Uuid,
    },
    WorkflowInstancePatched {
        workflow_instance_id: Uuid,
        patch_id: Uuid,
        resulting_version: u32,
    },
    TaskInstanceCreated {
        task_instance_id: Uuid,
    },
    TaskQueued {
        task_instance_id: Uuid,
    },
    TaskDelivered {
        task_instance_id: Uuid,
        workflow_instance_id: Uuid,
        task_id: Uuid,
    },
    TaskAssigned {
        task_instance_id: Uuid,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        executor_id: Uuid,
    },
    TaskStarted {
        task_instance_id: Uuid,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        executor_id: Uuid,
    },
    TaskCompleted {
        task_instance_id: Uuid,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        executor_id: Uuid,
        routing_variable_names: Vec<String>,
        self_patch_id: Option<Uuid>,
        self_patch_stall_ttl_seconds: Option<i64>,
    },
    TaskFailed {
        task_instance_id: Uuid,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        executor_id: Uuid,
        reason: EventTaskFailureReason,
    },
    TaskParked {
        task_instance_id: Uuid,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        executor_id: Uuid,
        routing_variable_names: Vec<String>,
    },
    TaskCancelled {
        task_instance_id: Option<Uuid>,
        workflow_instance_id: Uuid,
        task_id: Uuid,
        reason: EventCancelReason,
    },
    GateDispatched {
        workflow_instance_id: Uuid,
        edge_id: Uuid,
    },
    GateOutcome {
        workflow_instance_id: Uuid,
        edge_id: Uuid,
        signal_id: Uuid,
    },
    GateTimeoutFired {
        workflow_instance_id: Uuid,
        edge_id: Uuid,
    },
    LoopActivated {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopIterationAdvanced {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopEntryCoalesced {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopSucceeded {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopFailed {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopExhausted {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopCancelled {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    LoopControlIgnored {
        workflow_instance_id: Uuid,
        activation_id: Uuid,
        parent_activation_id: Option<Uuid>,
        iteration: u32,
        command: Option<String>,
        cause: Option<String>,
    },
    Unknown {
        raw_event_type: String,
    },
}

#[derive(Serialize, Deserialize, ToSchema, Debug, Clone, PartialEq, Eq)]
pub struct NormalizedEvent {
    pub subject: Option<EventSubject>,
    pub references: Vec<EventReference>,
    pub facts: EventFacts,
}

#[derive(Debug, thiserror::Error)]
#[error("invalid retained payload for {event_type}: {detail}")]
pub(crate) struct EventNormalizationError {
    event_type: String,
    detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CurrentEventType {
    CreateWorkflowInstance,
    CancelWorkflowInstance,
    WorkflowSubmitted,
    WorkflowActive,
    WorkflowInactive,
    WorkflowInstanceCreated,
    WorkflowTriggered,
    WorkflowCompleted,
    WorkflowFailed,
    WorkflowCancelled,
    WorkflowInstancePatched,
    TaskInstanceCreated,
    TaskQueued,
    TaskDelivered,
    TaskAssigned,
    TaskStarted,
    TaskCompleted,
    TaskFailed,
    TaskParked,
    TaskCancelled,
    GateDispatched,
    GateOutcome,
    GateTimeoutFired,
    LoopActivated,
    LoopIterationAdvanced,
    LoopEntryCoalesced,
    LoopSucceeded,
    LoopFailed,
    LoopExhausted,
    LoopCancelled,
    LoopControlIgnored,
}

impl CurrentEventType {
    #[cfg(test)]
    const ALL: [Self; 31] = [
        Self::CreateWorkflowInstance,
        Self::CancelWorkflowInstance,
        Self::WorkflowSubmitted,
        Self::WorkflowActive,
        Self::WorkflowInactive,
        Self::WorkflowInstanceCreated,
        Self::WorkflowTriggered,
        Self::WorkflowCompleted,
        Self::WorkflowFailed,
        Self::WorkflowCancelled,
        Self::WorkflowInstancePatched,
        Self::TaskInstanceCreated,
        Self::TaskQueued,
        Self::TaskDelivered,
        Self::TaskAssigned,
        Self::TaskStarted,
        Self::TaskCompleted,
        Self::TaskFailed,
        Self::TaskParked,
        Self::TaskCancelled,
        Self::GateDispatched,
        Self::GateOutcome,
        Self::GateTimeoutFired,
        Self::LoopActivated,
        Self::LoopIterationAdvanced,
        Self::LoopEntryCoalesced,
        Self::LoopSucceeded,
        Self::LoopFailed,
        Self::LoopExhausted,
        Self::LoopCancelled,
        Self::LoopControlIgnored,
    ];

    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "CreateWorkflowInstance" => Self::CreateWorkflowInstance,
            "CancelWorkflowInstance" => Self::CancelWorkflowInstance,
            "WorkflowSubmitted" => Self::WorkflowSubmitted,
            "WorkflowActive" => Self::WorkflowActive,
            "WorkflowInactive" => Self::WorkflowInactive,
            "WorkflowInstanceCreated" => Self::WorkflowInstanceCreated,
            "WorkflowTriggered" => Self::WorkflowTriggered,
            "WorkflowCompleted" => Self::WorkflowCompleted,
            "WorkflowFailed" => Self::WorkflowFailed,
            "WorkflowCancelled" => Self::WorkflowCancelled,
            "WorkflowInstancePatched" => Self::WorkflowInstancePatched,
            "TaskInstanceCreated" => Self::TaskInstanceCreated,
            "TaskQueued" => Self::TaskQueued,
            "TaskDelivered" => Self::TaskDelivered,
            "TaskAssigned" => Self::TaskAssigned,
            "TaskStarted" => Self::TaskStarted,
            "TaskCompleted" => Self::TaskCompleted,
            "TaskFailed" => Self::TaskFailed,
            "TaskParked" => Self::TaskParked,
            "TaskCancelled" => Self::TaskCancelled,
            "GateDispatched" => Self::GateDispatched,
            "GateOutcome" => Self::GateOutcome,
            "GateTimeoutFired" => Self::GateTimeoutFired,
            "LoopActivated" => Self::LoopActivated,
            "LoopIterationAdvanced" => Self::LoopIterationAdvanced,
            "LoopEntryCoalesced" => Self::LoopEntryCoalesced,
            "LoopSucceeded" => Self::LoopSucceeded,
            "LoopFailed" => Self::LoopFailed,
            "LoopExhausted" => Self::LoopExhausted,
            "LoopCancelled" => Self::LoopCancelled,
            "LoopControlIgnored" => Self::LoopControlIgnored,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::CreateWorkflowInstance => "CreateWorkflowInstance",
            Self::CancelWorkflowInstance => "CancelWorkflowInstance",
            Self::WorkflowSubmitted => "WorkflowSubmitted",
            Self::WorkflowActive => "WorkflowActive",
            Self::WorkflowInactive => "WorkflowInactive",
            Self::WorkflowInstanceCreated => "WorkflowInstanceCreated",
            Self::WorkflowTriggered => "WorkflowTriggered",
            Self::WorkflowCompleted => "WorkflowCompleted",
            Self::WorkflowFailed => "WorkflowFailed",
            Self::WorkflowCancelled => "WorkflowCancelled",
            Self::WorkflowInstancePatched => "WorkflowInstancePatched",
            Self::TaskInstanceCreated => "TaskInstanceCreated",
            Self::TaskQueued => "TaskQueued",
            Self::TaskDelivered => "TaskDelivered",
            Self::TaskAssigned => "TaskAssigned",
            Self::TaskStarted => "TaskStarted",
            Self::TaskCompleted => "TaskCompleted",
            Self::TaskFailed => "TaskFailed",
            Self::TaskParked => "TaskParked",
            Self::TaskCancelled => "TaskCancelled",
            Self::GateDispatched => "GateDispatched",
            Self::GateOutcome => "GateOutcome",
            Self::GateTimeoutFired => "GateTimeoutFired",
            Self::LoopActivated => "LoopActivated",
            Self::LoopIterationAdvanced => "LoopIterationAdvanced",
            Self::LoopEntryCoalesced => "LoopEntryCoalesced",
            Self::LoopSucceeded => "LoopSucceeded",
            Self::LoopFailed => "LoopFailed",
            Self::LoopExhausted => "LoopExhausted",
            Self::LoopCancelled => "LoopCancelled",
            Self::LoopControlIgnored => "LoopControlIgnored",
        }
    }
}

#[derive(Deserialize)]
enum StoredTriggerProvenance {
    Cron,
    Manual {
        signal_id: Uuid,
    },
    External {
        signal_id: Uuid,
    },
    Wakeup {
        signal_id: Uuid,
        name: String,
    },
    Replay {
        signal_id: Uuid,
        source_instance_id: Uuid,
        resume_from: Vec<Uuid>,
        pre_grounded: Vec<Uuid>,
    },
}

impl From<StoredTriggerProvenance> for EventTriggerProvenance {
    fn from(value: StoredTriggerProvenance) -> Self {
        match value {
            StoredTriggerProvenance::Cron => Self::Cron,
            StoredTriggerProvenance::Manual { signal_id } => Self::Manual { signal_id },
            StoredTriggerProvenance::External { signal_id } => Self::External { signal_id },
            StoredTriggerProvenance::Wakeup { signal_id, name } => Self::Wakeup { signal_id, name },
            StoredTriggerProvenance::Replay {
                signal_id,
                source_instance_id,
                resume_from,
                pre_grounded,
            } => Self::Replay {
                signal_id,
                source_instance_id,
                resume_from,
                pre_grounded,
            },
        }
    }
}

pub(crate) fn normalize_event(
    event_type: &str,
    payload: &Value,
) -> Result<NormalizedEvent, EventNormalizationError> {
    let Some(event_type_kind) = CurrentEventType::parse(event_type) else {
        return Ok(NormalizedEvent {
            subject: None,
            references: Vec::new(),
            facts: EventFacts::Unknown {
                raw_event_type: event_type.to_owned(),
            },
        });
    };
    normalize_known(event_type_kind, payload)
}

fn normalize_known(
    event_type: CurrentEventType,
    payload: &Value,
) -> Result<NormalizedEvent, EventNormalizationError> {
    let fields = payload_fields(payload, event_type)?;
    let normalized = match event_type {
        CurrentEventType::CreateWorkflowInstance => {
            let workflow_id = required_uuid(fields, "workflow_id", event_type)?;
            let requested_workflow_instance_id =
                optional_uuid(fields, "provided_instance_id", event_type)?;
            let stored: StoredTriggerProvenance =
                required_value(fields, "triggered_by", event_type)?;
            let trigger_provenance = EventTriggerProvenance::from(stored);
            let scheduled_at = optional_value(fields, "scheduled_at", event_type)?;
            let replay_seed_present = fields
                .get("replay_seed")
                .is_some_and(|value| !value.is_null());
            let name = optional_string(fields, "name", event_type)?;
            let subject = match requested_workflow_instance_id {
                Some(id) => subject(
                    EventEntityKind::WorkflowInstance,
                    id,
                    name,
                    Some(workflow_id),
                    None,
                ),
                None => subject(EventEntityKind::Workflow, workflow_id, None, None, None),
            };
            let mut references = Vec::new();
            if let Some(signal_id) = provenance_signal_id(&trigger_provenance) {
                references.push(reference(
                    EventEntityKind::Signal,
                    signal_id,
                    None,
                    None,
                    None,
                ));
            }
            if let EventTriggerProvenance::Replay {
                source_instance_id, ..
            } = &trigger_provenance
            {
                references.push(reference(
                    EventEntityKind::WorkflowInstance,
                    *source_instance_id,
                    None,
                    None,
                    None,
                ));
            }
            NormalizedEvent {
                subject: Some(subject),
                references,
                facts: EventFacts::CreateWorkflowInstance {
                    workflow_id,
                    scheduled_at,
                    trigger_provenance,
                    requested_workflow_instance_id,
                    replay_seed_present,
                },
            }
        }
        CurrentEventType::CancelWorkflowInstance => {
            let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
            NormalizedEvent {
                subject: Some(subject(
                    EventEntityKind::WorkflowInstance,
                    workflow_instance_id,
                    None,
                    None,
                    None,
                )),
                references: Vec::new(),
                facts: EventFacts::CancelWorkflowInstance {
                    workflow_instance_id,
                    node_id: optional_uuid(fields, "node_id", event_type)?,
                    reason: required_value(fields, "reason", event_type)?,
                },
            }
        }
        CurrentEventType::WorkflowSubmitted => {
            let workflow = fields
                .get("workflow")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid(event_type, "invalid workflow"))?;
            let workflow_id = required_uuid(workflow, "id", event_type)?;
            let workflow_version = required_value(workflow, "version", event_type)?;
            let name = optional_string(workflow, "name", event_type)?;
            NormalizedEvent {
                subject: Some(subject(
                    EventEntityKind::Workflow,
                    workflow_id,
                    name,
                    None,
                    None,
                )),
                references: Vec::new(),
                facts: EventFacts::WorkflowSubmitted {
                    workflow_id,
                    workflow_version,
                },
            }
        }
        CurrentEventType::WorkflowActive | CurrentEventType::WorkflowInactive => {
            let workflow = fields
                .get("workflow")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid(event_type, "invalid workflow"))?;
            let workflow_id = required_uuid(workflow, "id", event_type)?;
            let workflow_version = required_value(workflow, "version", event_type)?;
            let name = optional_string(workflow, "name", event_type)?;
            let facts = match event_type {
                CurrentEventType::WorkflowActive => EventFacts::WorkflowActive {
                    workflow_id,
                    workflow_version,
                },
                CurrentEventType::WorkflowInactive => EventFacts::WorkflowInactive {
                    workflow_id,
                    workflow_version,
                },
                _ => unreachable!("status arm is exhaustive"),
            };
            NormalizedEvent {
                subject: Some(subject(
                    EventEntityKind::Workflow,
                    workflow_id,
                    name,
                    None,
                    None,
                )),
                references: Vec::new(),
                facts,
            }
        }
        CurrentEventType::WorkflowInstanceCreated => {
            let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
            let originating_signal_id = optional_uuid(fields, "originating_signal_id", event_type)?;
            NormalizedEvent {
                subject: Some(subject(
                    EventEntityKind::WorkflowInstance,
                    workflow_instance_id,
                    None,
                    None,
                    None,
                )),
                references: originating_signal_id
                    .map(|id| reference(EventEntityKind::Signal, id, None, None, None))
                    .into_iter()
                    .collect(),
                facts: EventFacts::WorkflowInstanceCreated {
                    workflow_instance_id,
                    originating_signal_id,
                },
            }
        }
        CurrentEventType::WorkflowTriggered => {
            workflow_milestone(fields, event_type, |workflow_instance_id| {
                EventFacts::WorkflowTriggered {
                    workflow_instance_id,
                }
            })?
        }
        CurrentEventType::WorkflowCompleted => {
            workflow_milestone(fields, event_type, |workflow_instance_id| {
                EventFacts::WorkflowCompleted {
                    workflow_instance_id,
                }
            })?
        }
        CurrentEventType::WorkflowFailed => {
            workflow_milestone(fields, event_type, |workflow_instance_id| {
                EventFacts::WorkflowFailed {
                    workflow_instance_id,
                }
            })?
        }
        CurrentEventType::WorkflowCancelled => {
            workflow_milestone(fields, event_type, |workflow_instance_id| {
                EventFacts::WorkflowCancelled {
                    workflow_instance_id,
                }
            })?
        }
        CurrentEventType::WorkflowInstancePatched => {
            let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
            let patch_id = required_uuid(fields, "patch_key", event_type)?;
            NormalizedEvent {
                subject: Some(subject(
                    EventEntityKind::WorkflowInstance,
                    workflow_instance_id,
                    None,
                    None,
                    None,
                )),
                references: vec![reference(
                    EventEntityKind::Patch,
                    patch_id,
                    None,
                    None,
                    Some(workflow_instance_id),
                )],
                facts: EventFacts::WorkflowInstancePatched {
                    workflow_instance_id,
                    patch_id,
                    resulting_version: required_value(fields, "version", event_type)?,
                },
            }
        }
        CurrentEventType::TaskInstanceCreated => {
            task_instance_milestone(fields, event_type, |task_instance_id| {
                EventFacts::TaskInstanceCreated { task_instance_id }
            })?
        }
        CurrentEventType::TaskQueued => {
            task_instance_milestone(fields, event_type, |task_instance_id| {
                EventFacts::TaskQueued { task_instance_id }
            })?
        }
        CurrentEventType::TaskDelivered => {
            let ids = task_ids(fields, event_type)?;
            task_event(
                ids,
                Vec::new(),
                EventFacts::TaskDelivered {
                    task_instance_id: ids.task_instance_id,
                    workflow_instance_id: ids.workflow_instance_id,
                    task_id: ids.task_id,
                },
            )
        }
        CurrentEventType::TaskAssigned => {
            let ids = task_ids(fields, event_type)?;
            let executor_id = required_uuid(fields, "executor_id", event_type)?;
            task_event(
                ids,
                vec![reference(
                    EventEntityKind::Executor,
                    executor_id,
                    None,
                    None,
                    None,
                )],
                EventFacts::TaskAssigned {
                    task_instance_id: ids.task_instance_id,
                    workflow_instance_id: ids.workflow_instance_id,
                    task_id: ids.task_id,
                    executor_id,
                },
            )
        }
        CurrentEventType::TaskStarted => {
            let ids = task_ids(fields, event_type)?;
            let executor_id = required_uuid(fields, "executor_id", event_type)?;
            task_event(
                ids,
                vec![reference(
                    EventEntityKind::Executor,
                    executor_id,
                    None,
                    None,
                    None,
                )],
                EventFacts::TaskStarted {
                    task_instance_id: ids.task_instance_id,
                    workflow_instance_id: ids.workflow_instance_id,
                    task_id: ids.task_id,
                    executor_id,
                },
            )
        }
        CurrentEventType::TaskCompleted => {
            let ids = task_ids(fields, event_type)?;
            let executor_id = required_uuid(fields, "executor_id", event_type)?;
            let self_patch_id = optional_uuid(fields, "self_patch", event_type)?;
            let mut references = vec![reference(
                EventEntityKind::Executor,
                executor_id,
                None,
                None,
                None,
            )];
            if let Some(patch_id) = self_patch_id {
                references.push(reference(
                    EventEntityKind::Patch,
                    patch_id,
                    None,
                    None,
                    Some(ids.workflow_instance_id),
                ));
            }
            task_event(
                ids,
                references,
                EventFacts::TaskCompleted {
                    task_instance_id: ids.task_instance_id,
                    workflow_instance_id: ids.workflow_instance_id,
                    task_id: ids.task_id,
                    executor_id,
                    routing_variable_names: routing_variable_names(fields, event_type)?,
                    self_patch_id,
                    self_patch_stall_ttl_seconds: optional_value(
                        fields,
                        "self_patch_stall_ttl",
                        event_type,
                    )?,
                },
            )
        }
        CurrentEventType::TaskFailed => {
            let ids = task_ids(fields, event_type)?;
            let executor_id = required_uuid(fields, "executor_id", event_type)?;
            task_event(
                ids,
                vec![reference(
                    EventEntityKind::Executor,
                    executor_id,
                    None,
                    None,
                    None,
                )],
                EventFacts::TaskFailed {
                    task_instance_id: ids.task_instance_id,
                    workflow_instance_id: ids.workflow_instance_id,
                    task_id: ids.task_id,
                    executor_id,
                    reason: required_value(fields, "reason", event_type)?,
                },
            )
        }
        CurrentEventType::TaskParked => {
            let ids = task_ids(fields, event_type)?;
            let executor_id = required_uuid(fields, "executor_id", event_type)?;
            task_event(
                ids,
                vec![reference(
                    EventEntityKind::Executor,
                    executor_id,
                    None,
                    None,
                    None,
                )],
                EventFacts::TaskParked {
                    task_instance_id: ids.task_instance_id,
                    workflow_instance_id: ids.workflow_instance_id,
                    task_id: ids.task_id,
                    executor_id,
                    routing_variable_names: routing_variable_names(fields, event_type)?,
                },
            )
        }
        CurrentEventType::TaskCancelled => {
            let task_instance_id = optional_uuid(fields, "task_instance_id", event_type)?;
            let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
            let task_id = required_uuid(fields, "task_id", event_type)?;
            let subject = task_instance_id.map_or_else(
                || {
                    subject(
                        EventEntityKind::WorkflowInstance,
                        workflow_instance_id,
                        None,
                        None,
                        None,
                    )
                },
                |id| {
                    subject(
                        EventEntityKind::TaskInstance,
                        id,
                        None,
                        None,
                        Some(workflow_instance_id),
                    )
                },
            );
            NormalizedEvent {
                subject: Some(subject),
                references: vec![reference(
                    EventEntityKind::Task,
                    task_id,
                    None,
                    None,
                    Some(workflow_instance_id),
                )],
                facts: EventFacts::TaskCancelled {
                    task_instance_id,
                    workflow_instance_id,
                    task_id,
                    reason: required_value(fields, "reason", event_type)?,
                },
            }
        }
        CurrentEventType::LoopActivated
        | CurrentEventType::LoopIterationAdvanced
        | CurrentEventType::LoopEntryCoalesced
        | CurrentEventType::LoopSucceeded
        | CurrentEventType::LoopFailed
        | CurrentEventType::LoopExhausted
        | CurrentEventType::LoopCancelled
        | CurrentEventType::LoopControlIgnored => loop_event(fields, event_type)?,
        CurrentEventType::GateDispatched => gate_event(fields, event_type, None)?,
        CurrentEventType::GateOutcome => {
            let signal_id = required_uuid(fields, "signal_id", event_type)?;
            gate_event(fields, event_type, Some(signal_id))?
        }
        CurrentEventType::GateTimeoutFired => gate_event(fields, event_type, None)?,
    };
    Ok(normalized)
}

fn loop_event(
    fields: &Map<String, Value>,
    event_type: CurrentEventType,
) -> Result<NormalizedEvent, EventNormalizationError> {
    let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
    let loop_id = required_uuid(fields, "loop_id", event_type)?;
    let loop_name = required_value(fields, "loop_name", event_type)?;
    let activation_id = required_uuid(fields, "activation_id", event_type)?;
    let parent_activation_id = optional_uuid(fields, "parent_activation_id", event_type)?;
    let iteration = required_value(fields, "iteration", event_type)?;
    let command = optional_string(fields, "command", event_type)?;
    let cause = optional_string(fields, "cause", event_type)?;

    macro_rules! facts {
        ($variant:ident) => {
            EventFacts::$variant {
                workflow_instance_id,
                activation_id,
                parent_activation_id,
                iteration,
                command,
                cause,
            }
        };
    }

    let facts = match event_type {
        CurrentEventType::LoopActivated => facts!(LoopActivated),
        CurrentEventType::LoopIterationAdvanced => facts!(LoopIterationAdvanced),
        CurrentEventType::LoopEntryCoalesced => facts!(LoopEntryCoalesced),
        CurrentEventType::LoopSucceeded => facts!(LoopSucceeded),
        CurrentEventType::LoopFailed => facts!(LoopFailed),
        CurrentEventType::LoopExhausted => facts!(LoopExhausted),
        CurrentEventType::LoopCancelled => facts!(LoopCancelled),
        CurrentEventType::LoopControlIgnored => facts!(LoopControlIgnored),
        _ => unreachable!("loop_event only accepts Loop event types"),
    };

    Ok(NormalizedEvent {
        subject: Some(subject(
            EventEntityKind::Loop,
            loop_id,
            Some(loop_name),
            None,
            Some(workflow_instance_id),
        )),
        references: vec![reference(
            EventEntityKind::WorkflowInstance,
            workflow_instance_id,
            None,
            None,
            None,
        )],
        facts,
    })
}

fn workflow_milestone(
    fields: &Map<String, Value>,
    event_type: CurrentEventType,
    facts: fn(Uuid) -> EventFacts,
) -> Result<NormalizedEvent, EventNormalizationError> {
    let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
    Ok(NormalizedEvent {
        subject: Some(subject(
            EventEntityKind::WorkflowInstance,
            workflow_instance_id,
            None,
            None,
            None,
        )),
        references: Vec::new(),
        facts: facts(workflow_instance_id),
    })
}

fn task_instance_milestone(
    fields: &Map<String, Value>,
    event_type: CurrentEventType,
    facts: fn(Uuid) -> EventFacts,
) -> Result<NormalizedEvent, EventNormalizationError> {
    let task_instance_id = required_uuid(fields, "task_instance_id", event_type)?;
    Ok(NormalizedEvent {
        subject: Some(subject(
            EventEntityKind::TaskInstance,
            task_instance_id,
            None,
            None,
            None,
        )),
        references: Vec::new(),
        facts: facts(task_instance_id),
    })
}

#[derive(Clone, Copy)]
struct TaskIds {
    task_instance_id: Uuid,
    workflow_instance_id: Uuid,
    task_id: Uuid,
}

fn task_ids(
    fields: &Map<String, Value>,
    event_type: CurrentEventType,
) -> Result<TaskIds, EventNormalizationError> {
    Ok(TaskIds {
        task_instance_id: required_uuid(fields, "task_instance_id", event_type)?,
        workflow_instance_id: required_uuid(fields, "workflow_instance_id", event_type)?,
        task_id: required_uuid(fields, "task_id", event_type)?,
    })
}

fn task_event(
    ids: TaskIds,
    mut references: Vec<EventReference>,
    facts: EventFacts,
) -> NormalizedEvent {
    references.insert(
        0,
        reference(
            EventEntityKind::WorkflowInstance,
            ids.workflow_instance_id,
            None,
            None,
            None,
        ),
    );
    references.insert(
        1,
        reference(
            EventEntityKind::Task,
            ids.task_id,
            None,
            None,
            Some(ids.workflow_instance_id),
        ),
    );
    NormalizedEvent {
        subject: Some(subject(
            EventEntityKind::TaskInstance,
            ids.task_instance_id,
            None,
            None,
            Some(ids.workflow_instance_id),
        )),
        references,
        facts,
    }
}

fn gate_event(
    fields: &Map<String, Value>,
    event_type: CurrentEventType,
    signal_id: Option<Uuid>,
) -> Result<NormalizedEvent, EventNormalizationError> {
    let workflow_instance_id = required_uuid(fields, "workflow_instance_id", event_type)?;
    let edge_id = required_uuid(fields, "edge_id", event_type)?;
    let mut references = vec![reference(
        EventEntityKind::WorkflowInstance,
        workflow_instance_id,
        None,
        None,
        None,
    )];
    if let Some(signal_id) = signal_id {
        references.push(reference(
            EventEntityKind::Signal,
            signal_id,
            None,
            None,
            None,
        ));
    }
    let facts = match event_type {
        CurrentEventType::GateDispatched => EventFacts::GateDispatched {
            workflow_instance_id,
            edge_id,
        },
        CurrentEventType::GateOutcome => EventFacts::GateOutcome {
            workflow_instance_id,
            edge_id,
            signal_id: signal_id.expect("GateOutcome supplies a Signal"),
        },
        CurrentEventType::GateTimeoutFired => EventFacts::GateTimeoutFired {
            workflow_instance_id,
            edge_id,
        },
        _ => unreachable!("gate_event is called only for gate variants"),
    };
    Ok(NormalizedEvent {
        subject: Some(subject(
            EventEntityKind::Edge,
            edge_id,
            None,
            None,
            Some(workflow_instance_id),
        )),
        references,
        facts,
    })
}

fn subject(
    kind: EventEntityKind,
    id: Uuid,
    name: Option<String>,
    workflow_id: Option<Uuid>,
    workflow_instance_id: Option<Uuid>,
) -> EventSubject {
    EventSubject {
        kind,
        id,
        code: entity_code(kind, id),
        name,
        workflow_id,
        workflow_instance_id,
    }
}

fn reference(
    kind: EventEntityKind,
    id: Uuid,
    name: Option<String>,
    workflow_id: Option<Uuid>,
    workflow_instance_id: Option<Uuid>,
) -> EventReference {
    EventReference {
        kind,
        id,
        code: entity_code(kind, id),
        name,
        workflow_id,
        workflow_instance_id,
    }
}

pub(crate) fn entity_code(kind: EventEntityKind, id: Uuid) -> Option<String> {
    match kind {
        EventEntityKind::Tenant => Some(format!("TN-{}", tickr_proto::operator_code(&id))),
        EventEntityKind::WorkflowInstance => {
            Some(format!("WI-{}", tickr_proto::operator_code(&id)))
        }
        EventEntityKind::TaskInstance => Some(format!("TI-{}", tickr_proto::operator_code(&id))),
        EventEntityKind::Signal => Some(format!("SG-{}", tickr_proto::operator_code(&id))),
        EventEntityKind::ExternalEvent => Some(format!("EV-{}", tickr_proto::operator_code(&id))),
        EventEntityKind::Task | EventEntityKind::Edge | EventEntityKind::Loop => {
            Some(tickr_proto::identity_code(&id))
        }
        EventEntityKind::Workflow | EventEntityKind::Executor | EventEntityKind::Patch => None,
    }
}

fn provenance_signal_id(value: &EventTriggerProvenance) -> Option<Uuid> {
    match value {
        EventTriggerProvenance::Cron => None,
        EventTriggerProvenance::Manual { signal_id }
        | EventTriggerProvenance::External { signal_id }
        | EventTriggerProvenance::Wakeup { signal_id, .. }
        | EventTriggerProvenance::Replay { signal_id, .. } => Some(*signal_id),
    }
}

fn payload_fields(
    payload: &Value,
    event_type: CurrentEventType,
) -> Result<&Map<String, Value>, EventNormalizationError> {
    let outer = payload
        .as_object()
        .ok_or_else(|| invalid(event_type, "expected object payload"))?;
    if let Some(fields) = outer.get(event_type.name()).and_then(Value::as_object) {
        return Ok(fields);
    }
    if matches!(
        event_type,
        CurrentEventType::LoopActivated
            | CurrentEventType::LoopIterationAdvanced
            | CurrentEventType::LoopEntryCoalesced
            | CurrentEventType::LoopSucceeded
            | CurrentEventType::LoopFailed
            | CurrentEventType::LoopExhausted
            | CurrentEventType::LoopCancelled
            | CurrentEventType::LoopControlIgnored
    ) {
        return Ok(outer);
    }
    Err(invalid(
        event_type,
        "expected externally tagged object payload",
    ))
}

fn required_uuid(
    fields: &Map<String, Value>,
    field: &str,
    event_type: CurrentEventType,
) -> Result<Uuid, EventNormalizationError> {
    required_value(fields, field, event_type)
}

fn optional_uuid(
    fields: &Map<String, Value>,
    field: &str,
    event_type: CurrentEventType,
) -> Result<Option<Uuid>, EventNormalizationError> {
    optional_value(fields, field, event_type)
}

fn optional_string(
    fields: &Map<String, Value>,
    field: &str,
    event_type: CurrentEventType,
) -> Result<Option<String>, EventNormalizationError> {
    optional_value(fields, field, event_type)
}

fn required_value<T: serde::de::DeserializeOwned>(
    fields: &Map<String, Value>,
    field: &str,
    event_type: CurrentEventType,
) -> Result<T, EventNormalizationError> {
    let value = fields
        .get(field)
        .ok_or_else(|| invalid(event_type, format!("missing {field}")))?;
    serde_json::from_value(value.clone())
        .map_err(|error| invalid(event_type, format!("invalid {field}: {error}")))
}

fn optional_value<T: serde::de::DeserializeOwned>(
    fields: &Map<String, Value>,
    field: &str,
    event_type: CurrentEventType,
) -> Result<Option<T>, EventNormalizationError> {
    let Some(value) = fields.get(field) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    serde_json::from_value(value.clone())
        .map(Some)
        .map_err(|error| invalid(event_type, format!("invalid {field}: {error}")))
}

fn routing_variable_names(
    fields: &Map<String, Value>,
    event_type: CurrentEventType,
) -> Result<Vec<String>, EventNormalizationError> {
    let routing_variables = fields
        .get("routing_variables")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid(event_type, "invalid routing_variables"))?;
    let mut names = routing_variables.keys().cloned().collect::<Vec<_>>();
    names.sort();
    Ok(names)
}

fn invalid(event_type: CurrentEventType, detail: impl Into<String>) -> EventNormalizationError {
    EventNormalizationError {
        event_type: event_type.name().to_owned(),
        detail: detail.into(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn id(value: u128) -> Uuid {
        Uuid::from_u128(value)
    }

    fn payload(event_type: &str, fields: Value) -> Value {
        json!({ event_type: fields })
    }

    fn expected_subject(
        kind: EventEntityKind,
        id: Uuid,
        name: Option<&str>,
        workflow_id: Option<Uuid>,
        workflow_instance_id: Option<Uuid>,
    ) -> EventSubject {
        EventSubject {
            kind,
            id,
            code: entity_code(kind, id),
            name: name.map(str::to_owned),
            workflow_id,
            workflow_instance_id,
        }
    }

    fn expected_reference(
        kind: EventEntityKind,
        id: Uuid,
        workflow_instance_id: Option<Uuid>,
    ) -> EventReference {
        EventReference {
            kind,
            id,
            code: entity_code(kind, id),
            name: None,
            workflow_id: None,
            workflow_instance_id,
        }
    }

    #[test]
    fn current_event_type_parser_and_normalizer_cover_the_thirty_one_type_matrix() {
        assert_eq!(CurrentEventType::ALL.len(), 31);
        for event_type in CurrentEventType::ALL {
            assert_eq!(CurrentEventType::parse(event_type.name()), Some(event_type));
        }
        assert_eq!(CurrentEventType::parse("SomeFutureEvent"), None);
    }

    #[test]
    fn create_workflow_provenance_shapes_have_exact_envelopes_and_references() {
        let signal = id(2);
        let source_instance = id(3);
        let cases = [
            (json!("Cron"), EventTriggerProvenance::Cron, vec![]),
            (
                json!({"Manual": {"signal_id": signal}}),
                EventTriggerProvenance::Manual { signal_id: signal },
                vec![expected_reference(EventEntityKind::Signal, signal, None)],
            ),
            (
                json!({"External": {"signal_id": signal}}),
                EventTriggerProvenance::External { signal_id: signal },
                vec![expected_reference(EventEntityKind::Signal, signal, None)],
            ),
            (
                json!({"Wakeup": {"signal_id": signal, "name": "ready"}}),
                EventTriggerProvenance::Wakeup {
                    signal_id: signal,
                    name: "ready".to_owned(),
                },
                vec![expected_reference(EventEntityKind::Signal, signal, None)],
            ),
            (
                json!({"Replay": {
                    "signal_id": signal,
                    "source_instance_id": source_instance,
                    "resume_from": [id(4)],
                    "pre_grounded": [id(5)]
                }}),
                EventTriggerProvenance::Replay {
                    signal_id: signal,
                    source_instance_id: source_instance,
                    resume_from: vec![id(4)],
                    pre_grounded: vec![id(5)],
                },
                vec![
                    expected_reference(EventEntityKind::Signal, signal, None),
                    expected_reference(EventEntityKind::WorkflowInstance, source_instance, None),
                ],
            ),
        ];
        for (triggered_by, trigger_provenance, references) in cases {
            let raw = payload(
                "CreateWorkflowInstance",
                json!({
                    "workflow_id": id(1), "scheduled_at": null,
                    "triggered_by": triggered_by, "name": null,
                    "provided_instance_id": null, "replay_seed": null
                }),
            );
            assert_eq!(
                normalize_event("CreateWorkflowInstance", &raw).unwrap(),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Workflow,
                        id(1),
                        None,
                        None,
                        None,
                    )),
                    references,
                    facts: EventFacts::CreateWorkflowInstance {
                        workflow_id: id(1),
                        scheduled_at: None,
                        trigger_provenance,
                        requested_workflow_instance_id: None,
                        replay_seed_present: false,
                    },
                }
            );
        }
    }

    #[test]
    fn every_non_loop_variant_has_an_exact_normalized_envelope() {
        let ti = id(10);
        let wi = id(11);
        let task = id(12);
        let executor = id(13);
        let edge = id(14);
        let signal = id(15);
        let workflow = id(16);
        let patch = id(17);
        let workflow_subject =
            || expected_subject(EventEntityKind::WorkflowInstance, wi, None, None, None);
        let task_subject =
            || expected_subject(EventEntityKind::TaskInstance, ti, None, None, Some(wi));
        let task_references = || {
            vec![
                expected_reference(EventEntityKind::WorkflowInstance, wi, None),
                expected_reference(EventEntityKind::Task, task, Some(wi)),
            ]
        };
        let executor_reference = || expected_reference(EventEntityKind::Executor, executor, None);
        let fixtures = vec![
            (
                "CreateWorkflowInstance",
                json!({"workflow_id": workflow, "scheduled_at": null, "triggered_by": "Cron", "name": null, "provided_instance_id": null, "replay_seed": null}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Workflow,
                        workflow,
                        None,
                        None,
                        None,
                    )),
                    references: vec![],
                    facts: EventFacts::CreateWorkflowInstance {
                        workflow_id: workflow,
                        scheduled_at: None,
                        trigger_provenance: EventTriggerProvenance::Cron,
                        requested_workflow_instance_id: None,
                        replay_seed_present: false,
                    },
                },
            ),
            (
                "CancelWorkflowInstance",
                json!({"workflow_instance_id": wi, "node_id": null, "reason": "User"}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![],
                    facts: EventFacts::CancelWorkflowInstance {
                        workflow_instance_id: wi,
                        node_id: None,
                        reason: EventCancelReason::User,
                    },
                },
            ),
            (
                "WorkflowSubmitted",
                json!({"workflow": {"id": workflow, "version": 7, "name": "orders"}}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Workflow,
                        workflow,
                        Some("orders"),
                        None,
                        None,
                    )),
                    references: vec![],
                    facts: EventFacts::WorkflowSubmitted {
                        workflow_id: workflow,
                        workflow_version: 7,
                    },
                },
            ),
            (
                "WorkflowActive",
                json!({"workflow": {"id": workflow, "version": 8, "name": "orders"}}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Workflow,
                        workflow,
                        Some("orders"),
                        None,
                        None,
                    )),
                    references: vec![],
                    facts: EventFacts::WorkflowActive {
                        workflow_id: workflow,
                        workflow_version: 8,
                    },
                },
            ),
            (
                "WorkflowInactive",
                json!({"workflow": {"id": workflow, "version": 9, "name": "orders"}}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Workflow,
                        workflow,
                        Some("orders"),
                        None,
                        None,
                    )),
                    references: vec![],
                    facts: EventFacts::WorkflowInactive {
                        workflow_id: workflow,
                        workflow_version: 9,
                    },
                },
            ),
            (
                "WorkflowInstanceCreated",
                json!({"workflow_instance_id": wi, "originating_signal_id": signal}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![expected_reference(EventEntityKind::Signal, signal, None)],
                    facts: EventFacts::WorkflowInstanceCreated {
                        workflow_instance_id: wi,
                        originating_signal_id: Some(signal),
                    },
                },
            ),
            (
                "WorkflowTriggered",
                json!({"workflow_instance_id": wi}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![],
                    facts: EventFacts::WorkflowTriggered {
                        workflow_instance_id: wi,
                    },
                },
            ),
            (
                "WorkflowCompleted",
                json!({"workflow_instance_id": wi}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![],
                    facts: EventFacts::WorkflowCompleted {
                        workflow_instance_id: wi,
                    },
                },
            ),
            (
                "WorkflowFailed",
                json!({"workflow_instance_id": wi}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![],
                    facts: EventFacts::WorkflowFailed {
                        workflow_instance_id: wi,
                    },
                },
            ),
            (
                "WorkflowCancelled",
                json!({"workflow_instance_id": wi}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![],
                    facts: EventFacts::WorkflowCancelled {
                        workflow_instance_id: wi,
                    },
                },
            ),
            (
                "WorkflowInstancePatched",
                json!({"workflow_instance_id": wi, "patch_key": patch, "version": 2}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![expected_reference(EventEntityKind::Patch, patch, Some(wi))],
                    facts: EventFacts::WorkflowInstancePatched {
                        workflow_instance_id: wi,
                        patch_id: patch,
                        resulting_version: 2,
                    },
                },
            ),
            (
                "TaskInstanceCreated",
                json!({"task_instance_id": ti}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::TaskInstance,
                        ti,
                        None,
                        None,
                        None,
                    )),
                    references: vec![],
                    facts: EventFacts::TaskInstanceCreated {
                        task_instance_id: ti,
                    },
                },
            ),
            (
                "TaskQueued",
                json!({"task_instance_id": ti}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::TaskInstance,
                        ti,
                        None,
                        None,
                        None,
                    )),
                    references: vec![],
                    facts: EventFacts::TaskQueued {
                        task_instance_id: ti,
                    },
                },
            ),
            (
                "TaskDelivered",
                json!({"task_instance_id": ti, "workflow_instance_id": wi, "task_id": task}),
                NormalizedEvent {
                    subject: Some(task_subject()),
                    references: task_references(),
                    facts: EventFacts::TaskDelivered {
                        task_instance_id: ti,
                        workflow_instance_id: wi,
                        task_id: task,
                    },
                },
            ),
            (
                "TaskAssigned",
                json!({"task_instance_id": ti, "workflow_instance_id": wi, "task_id": task, "executor_id": executor}),
                NormalizedEvent {
                    subject: Some(task_subject()),
                    references: {
                        let mut references = task_references();
                        references.push(executor_reference());
                        references
                    },
                    facts: EventFacts::TaskAssigned {
                        task_instance_id: ti,
                        workflow_instance_id: wi,
                        task_id: task,
                        executor_id: executor,
                    },
                },
            ),
            (
                "TaskStarted",
                json!({"task_instance_id": ti, "workflow_instance_id": wi, "task_id": task, "executor_id": executor}),
                NormalizedEvent {
                    subject: Some(task_subject()),
                    references: {
                        let mut references = task_references();
                        references.push(executor_reference());
                        references
                    },
                    facts: EventFacts::TaskStarted {
                        task_instance_id: ti,
                        workflow_instance_id: wi,
                        task_id: task,
                        executor_id: executor,
                    },
                },
            ),
            (
                "TaskCompleted",
                json!({"task_instance_id": ti, "workflow_instance_id": wi, "task_id": task, "executor_id": executor, "routing_variables": {"z": 1, "a": {"large": true}}, "self_patch": patch, "self_patch_stall_ttl": 45}),
                NormalizedEvent {
                    subject: Some(task_subject()),
                    references: {
                        let mut references = task_references();
                        references.push(executor_reference());
                        references.push(expected_reference(
                            EventEntityKind::Patch,
                            patch,
                            Some(wi),
                        ));
                        references
                    },
                    facts: EventFacts::TaskCompleted {
                        task_instance_id: ti,
                        workflow_instance_id: wi,
                        task_id: task,
                        executor_id: executor,
                        routing_variable_names: vec!["a".to_owned(), "z".to_owned()],
                        self_patch_id: Some(patch),
                        self_patch_stall_ttl_seconds: Some(45),
                    },
                },
            ),
            (
                "TaskFailed",
                json!({"task_instance_id": ti, "workflow_instance_id": wi, "task_id": task, "executor_id": executor, "reason": "LivenessTimeout"}),
                NormalizedEvent {
                    subject: Some(task_subject()),
                    references: {
                        let mut references = task_references();
                        references.push(executor_reference());
                        references
                    },
                    facts: EventFacts::TaskFailed {
                        task_instance_id: ti,
                        workflow_instance_id: wi,
                        task_id: task,
                        executor_id: executor,
                        reason: EventTaskFailureReason::LivenessTimeout,
                    },
                },
            ),
            (
                "TaskParked",
                json!({"task_instance_id": ti, "workflow_instance_id": wi, "task_id": task, "executor_id": executor, "routing_variables": {"loop_control": "continue"}}),
                NormalizedEvent {
                    subject: Some(task_subject()),
                    references: {
                        let mut references = task_references();
                        references.push(executor_reference());
                        references
                    },
                    facts: EventFacts::TaskParked {
                        task_instance_id: ti,
                        workflow_instance_id: wi,
                        task_id: task,
                        executor_id: executor,
                        routing_variable_names: vec!["loop_control".to_owned()],
                    },
                },
            ),
            (
                "TaskCancelled",
                json!({"task_instance_id": null, "workflow_instance_id": wi, "task_id": task, "reason": "Dependency"}),
                NormalizedEvent {
                    subject: Some(workflow_subject()),
                    references: vec![expected_reference(EventEntityKind::Task, task, Some(wi))],
                    facts: EventFacts::TaskCancelled {
                        task_instance_id: None,
                        workflow_instance_id: wi,
                        task_id: task,
                        reason: EventCancelReason::Dependency,
                    },
                },
            ),
            (
                "GateDispatched",
                json!({"workflow_instance_id": wi, "edge_id": edge}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Edge,
                        edge,
                        None,
                        None,
                        Some(wi),
                    )),
                    references: vec![expected_reference(
                        EventEntityKind::WorkflowInstance,
                        wi,
                        None,
                    )],
                    facts: EventFacts::GateDispatched {
                        workflow_instance_id: wi,
                        edge_id: edge,
                    },
                },
            ),
            (
                "GateOutcome",
                json!({"workflow_instance_id": wi, "edge_id": edge, "signal_id": signal}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Edge,
                        edge,
                        None,
                        None,
                        Some(wi),
                    )),
                    references: vec![
                        expected_reference(EventEntityKind::WorkflowInstance, wi, None),
                        expected_reference(EventEntityKind::Signal, signal, None),
                    ],
                    facts: EventFacts::GateOutcome {
                        workflow_instance_id: wi,
                        edge_id: edge,
                        signal_id: signal,
                    },
                },
            ),
            (
                "GateTimeoutFired",
                json!({"workflow_instance_id": wi, "edge_id": edge}),
                NormalizedEvent {
                    subject: Some(expected_subject(
                        EventEntityKind::Edge,
                        edge,
                        None,
                        None,
                        Some(wi),
                    )),
                    references: vec![expected_reference(
                        EventEntityKind::WorkflowInstance,
                        wi,
                        None,
                    )],
                    facts: EventFacts::GateTimeoutFired {
                        workflow_instance_id: wi,
                        edge_id: edge,
                    },
                },
            ),
        ];
        assert_eq!(fixtures.len() + 8, CurrentEventType::ALL.len());
        for (event_type, fields, expected) in fixtures {
            assert_eq!(
                normalize_event(event_type, &payload(event_type, fields)).unwrap(),
                expected,
                "{event_type}"
            );
        }
    }

    #[test]
    fn every_loop_variant_has_an_exact_normalized_envelope() {
        let workflow_instance_id = id(20);
        let loop_id = id(21);
        let activation_id = id(22);
        let parent_activation_id = id(23);
        let cases = [
            ("LoopActivated", "loop_activated"),
            ("LoopIterationAdvanced", "loop_iteration_advanced"),
            ("LoopEntryCoalesced", "loop_entry_coalesced"),
            ("LoopSucceeded", "loop_succeeded"),
            ("LoopFailed", "loop_failed"),
            ("LoopExhausted", "loop_exhausted"),
            ("LoopCancelled", "loop_cancelled"),
            ("LoopControlIgnored", "loop_control_ignored"),
        ];

        for (event_type, fact_kind) in cases {
            let raw = json!({
                "workflow_instance_id": workflow_instance_id,
                "loop_id": loop_id,
                "loop_name": "review",
                "activation_id": activation_id,
                "parent_activation_id": parent_activation_id,
                "iteration": 3,
                "command": "done",
                "cause": "Timeout",
            });
            let normalized = normalize_event(event_type, &raw).unwrap();

            assert_eq!(
                normalized.subject,
                Some(expected_subject(
                    EventEntityKind::Loop,
                    loop_id,
                    Some("review"),
                    None,
                    Some(workflow_instance_id),
                )),
                "{event_type}"
            );
            assert_eq!(
                normalized.references,
                vec![expected_reference(
                    EventEntityKind::WorkflowInstance,
                    workflow_instance_id,
                    None,
                )],
                "{event_type}"
            );
            let facts = serde_json::to_value(normalized.facts).unwrap();
            assert_eq!(facts["kind"], fact_kind, "{event_type}");
            assert_eq!(
                facts["workflow_instance_id"],
                workflow_instance_id.to_string()
            );
            assert_eq!(facts["activation_id"], activation_id.to_string());
            assert_eq!(
                facts["parent_activation_id"],
                parent_activation_id.to_string()
            );
            assert_eq!(facts["iteration"], 3);
            assert_eq!(facts["command"], "done");
            assert_eq!(facts["cause"], "Timeout");
        }
    }

    #[test]
    fn routing_values_stay_only_in_raw_payload_and_names_are_sorted() {
        let raw = payload(
            "TaskCompleted",
            json!({
                "task_instance_id": id(1), "workflow_instance_id": id(2),
                "task_id": id(3), "executor_id": id(4),
                "routing_variables": {"z": {"secret": [1,2,3]}, "a": "value"}
            }),
        );
        let normalized = normalize_event("TaskCompleted", &raw).unwrap();
        let value = serde_json::to_value(&normalized).unwrap();
        assert_eq!(value["facts"]["routing_variable_names"], json!(["a", "z"]));
        assert!(!value.to_string().contains("secret"));
        assert_eq!(
            raw["TaskCompleted"]["routing_variables"]["z"]["secret"],
            json!([1, 2, 3])
        );
    }

    #[test]
    fn unknown_event_is_neutral_and_preserves_raw_evidence_outside_normalization() {
        let raw = json!({"SomeFutureEvent": {"large": [1, 2, 3]}});
        let normalized = normalize_event("SomeFutureEvent", &raw).unwrap();
        assert_eq!(normalized.subject, None);
        assert!(normalized.references.is_empty());
        assert_eq!(
            normalized.facts,
            EventFacts::Unknown {
                raw_event_type: "SomeFutureEvent".to_owned()
            }
        );
        assert_eq!(raw, json!({"SomeFutureEvent": {"large": [1, 2, 3]}}));
    }

    #[test]
    fn missing_decoration_keeps_codes_and_null_names_without_guessing() {
        let task_instance_id = id(20);
        let normalized = normalize_event(
            "TaskInstanceCreated",
            &payload(
                "TaskInstanceCreated",
                json!({"task_instance_id": task_instance_id}),
            ),
        )
        .unwrap();
        let subject = normalized.subject.unwrap();
        assert_eq!(subject.kind, EventEntityKind::TaskInstance);
        assert_eq!(
            subject.code,
            entity_code(EventEntityKind::TaskInstance, task_instance_id)
        );
        assert_eq!(subject.name, None);
        assert_eq!(subject.workflow_id, None);
        assert_eq!(subject.workflow_instance_id, None);
    }

    #[test]
    fn signal_and_graph_identity_codes_keep_their_distinct_contracts() {
        let workflow_instance_id = id(30);
        let edge_id = id(31);
        let signal_id = id(32);
        let normalized = normalize_event(
            "GateOutcome",
            &payload(
                "GateOutcome",
                json!({
                    "workflow_instance_id": workflow_instance_id,
                    "edge_id": edge_id,
                    "signal_id": signal_id
                }),
            ),
        )
        .unwrap();
        assert_eq!(
            normalized.subject.unwrap().code,
            Some(tickr_proto::identity_code(&edge_id))
        );
        assert_eq!(
            normalized
                .references
                .iter()
                .find(|reference| reference.kind == EventEntityKind::Signal)
                .unwrap()
                .code,
            Some(format!("SG-{}", tickr_proto::operator_code(&signal_id)))
        );
    }

    #[test]
    fn malformed_known_payload_is_not_relabelled_as_an_unknown_event() {
        let error = normalize_event(
            "WorkflowCompleted",
            &payload("WorkflowCompleted", json!({})),
        )
        .unwrap_err();
        assert!(error.to_string().contains("missing workflow_instance_id"));
    }
}
