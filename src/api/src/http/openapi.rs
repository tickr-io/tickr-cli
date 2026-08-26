//! API-owned documentation models for protobuf responses.
//!
//! These mirror the JSON projection served by the API without adding an HTTP
//! documentation dependency to the published `tickr_proto` boundary.

#![allow(dead_code)]

use std::collections::HashMap;
use utoipa::ToSchema;

#[derive(ToSchema)]
#[schema(as = InstanceSnapshot)]
pub(crate) struct InstanceSnapshotDoc {
    id: String,
    workflow_instance_code: String,
    workflow_id: String,
    name: String,
    workflow_name: String,
    workflow_version: i64,
    state: String,
    scheduled_at: Option<String>,
    triggered_at: Option<String>,
    started_at: Option<String>,
    completed_at: Option<String>,
    transitions: Vec<StateTransitionViewDoc>,
    triggered_by: Option<TriggerProvenanceViewDoc>,
    tags: HashMap<String, String>,
    storage: String,
    task_count: u64,
    completed_tasks: u64,
    tasks: Vec<SnapshotTaskDefDoc>,
    task_instances: Vec<SnapshotTaskInstanceDoc>,
    graph: SnapshotGraphDoc,
    routing_variables: HashMap<String, RoutingValueViewDoc>,
    version: Option<u32>,
    applied_patches: Option<Vec<AppliedPatchViewDoc>>,
    version_snapshots: Option<HashMap<u32, SnapshotGraphDoc>>,
    version_closures: Option<HashMap<u32, InstanceVersionClosureDoc>>,
    lifetime_evidence_availability: Option<String>,
    loop_history: Option<LoopHistoryDoc>,
}

#[derive(ToSchema)]
pub(crate) struct StateTransitionViewDoc {
    from: String,
    to: String,
    at: String,
}

#[derive(ToSchema)]
#[schema(as = TriggerProvenanceView)]
pub(crate) struct TriggerProvenanceViewDoc {
    kind: String,
    signal_id: Option<String>,
    signal_code: Option<String>,
    name: Option<String>,
    source_instance: Option<WorkflowInstanceIdentityRefDoc>,
    resume_from: Option<Vec<IdentityRefDoc>>,
}

#[derive(ToSchema)]
pub(crate) struct IdentityRefDoc {
    id: String,
    code: String,
}

#[derive(ToSchema)]
#[schema(as = WorkflowInstanceIdentityRef)]
pub(crate) struct WorkflowInstanceIdentityRefDoc {
    id: String,
    code: String,
}

#[derive(ToSchema)]
#[schema(as = SnapshotTaskDef)]
pub(crate) struct SnapshotTaskDefDoc {
    id: String,
    name: String,
    task_type: String,
    max_attempts: u32,
    timeout_secs: Option<u64>,
    nix_expression_path: String,
    inputs: Vec<TaskInputViewDoc>,
    outputs: Vec<String>,
    secrets: Vec<String>,
    routing_vars: Vec<RoutingVarDeclViewDoc>,
    emits: Vec<TaskEmitViewDoc>,
}

#[derive(ToSchema)]
pub(crate) struct TaskInputViewDoc {
    name: String,
    source: Option<InputSourceViewDoc>,
}
#[derive(ToSchema)]
pub(crate) struct InputSourceViewDoc {
    kind: String,
    task: Option<String>,
    signal_name: Option<String>,
    gate_edge_id: Option<String>,
}
#[derive(ToSchema)]
pub(crate) struct RoutingVarDeclViewDoc {
    name: String,
    var_type: Option<String>,
}
#[derive(ToSchema)]
pub(crate) struct TaskEmitViewDoc {
    kind: String,
    signal_name: String,
    from_routing_var: Option<String>,
}

#[derive(ToSchema)]
#[schema(as = SnapshotTaskInstance)]
pub(crate) struct SnapshotTaskInstanceDoc {
    id: String,
    task_instance_code: String,
    task_id: String,
    name: String,
    task_type: String,
    state: String,
    executor_id: Option<String>,
    attempt: u32,
    started_at: Option<String>,
    completed_at: Option<String>,
    cancel_reason: Option<String>,
    kill_confirmation: Option<String>,
    transitions: Vec<StateTransitionViewDoc>,
}

#[derive(ToSchema)]
#[schema(as = SnapshotGraph)]
pub(crate) struct SnapshotGraphDoc {
    start: String,
    end: String,
    nodes: Vec<SnapshotNodeDoc>,
    edges: Vec<SnapshotEdgeDoc>,
}
#[derive(ToSchema)]
pub(crate) struct SnapshotNodeDoc {
    code: String,
    id: String,
    kind: String,
    ground: String,
    grounded_at: Option<String>,
    ghost: Option<bool>,
    pre_grounded: Option<bool>,
}
#[derive(ToSchema)]
pub(crate) struct SnapshotEdgeDoc {
    code: String,
    id: String,
    sources: Vec<String>,
    targets: Vec<String>,
    kind: String,
    gates: Vec<GateViewDoc>,
}

#[derive(ToSchema)]
#[schema(as = GateView)]
pub(crate) struct GateViewDoc {
    kind: String,
    state: String,
    signal_id: Option<String>,
    signal_code: Option<String>,
    signal_name: Option<String>,
    predicate: Option<String>,
    captures: Vec<String>,
    routing_var: Option<String>,
    op: Option<String>,
    value: Option<RoutingValueViewDoc>,
    timeout_secs: Option<u64>,
    duration_secs: Option<u64>,
    transitions: Vec<StateTransitionViewDoc>,
}

#[derive(ToSchema)]
#[schema(as = RoutingValueView)]
pub(crate) struct RoutingValueViewDoc {
    kind: String,
    value: serde_json::Value,
}

#[derive(ToSchema)]
#[schema(as = AppliedPatchView)]
pub(crate) struct AppliedPatchViewDoc {
    patch_key: String,
    prior_version: u32,
    version: u32,
    reason: Option<String>,
    provenance: String,
    applied_at: String,
    ops: Vec<PatchOpViewDoc>,
    minted_map: HashMap<String, String>,
}

#[derive(ToSchema)]
#[schema(as = InstanceVersionClosure)]
pub(crate) struct InstanceVersionClosureDoc {
    graph: SnapshotGraphDoc,
    patch_key: String,
    resulting_version: u32,
    applied_at: String,
    task_transition_boundaries: HashMap<String, u32>,
}

#[derive(ToSchema)]
#[schema(as = PatchOpView)]
pub(crate) struct PatchOpViewDoc {
    op: String,
    node_id: Option<String>,
    edge_id: Option<String>,
    sources: Vec<String>,
    targets: Vec<String>,
}

#[derive(ToSchema)]
#[schema(as = PatchSource)]
pub(crate) struct PatchSourceDoc {
    patch_key: String,
    workflow_instance_id: String,
    workflow_instance_code: String,
    source: Option<String>,
    source_format: Option<String>,
    applied_version: Option<i64>,
}

#[derive(ToSchema)]
#[schema(as = ReplayResult)]
pub(crate) struct ReplayResultDoc {
    replay_instance_id: String,
    replay_instance_code: String,
    deduplicated: Option<bool>,
    doomed: Vec<String>,
}

#[derive(ToSchema)]
#[serde(untagged)]
pub(crate) enum TaskLogsDocument {
    Full(super::dto::TaskLogResponse),
    Batch(super::dto::TaskLogBatchResponse),
}

#[derive(ToSchema)]
#[schema(as = LoopHistoryPage)]
pub(crate) struct LoopHistoryPageDoc {
    history: LoopHistoryDoc,
    storage: String,
    next_cursor: Option<String>,
}

#[derive(ToSchema)]
#[schema(as = LoopHistory)]
pub(crate) struct LoopHistoryDoc {
    definitions: Vec<LoopRegionDefinitionDoc>,
    activations: Vec<LoopActivationSummaryDoc>,
    turns: Vec<LoopTurnRecordDoc>,
    ignored_events: Vec<IgnoredLoopExecutionEventDoc>,
    command_outcomes: Vec<LoopCommandOutcomeDoc>,
    activations_truncated: bool,
    records_truncated: bool,
}

#[derive(ToSchema)]
pub(crate) struct LoopRegionDefinitionDoc {
    loop_id: String,
    name: String,
    parent_loop_id: Option<String>,
    members: Vec<LoopMemberDoc>,
    entries: Vec<LoopEntryDefinitionDoc>,
    max_iterations: u64,
    exit_to: Option<LoopMemberDoc>,
    exhausted_to: Option<LoopMemberDoc>,
    legacy_control_task_id: String,
}

#[derive(ToSchema)]
pub(crate) struct LoopMemberDoc {
    member: serde_json::Value,
}

#[derive(ToSchema)]
pub(crate) struct LoopEntryDefinitionDoc {
    from_task_id: String,
    to: LoopMemberDoc,
    ordinal: u32,
}

#[derive(ToSchema)]
pub(crate) struct LoopActivationSummaryDoc {
    loop_id: String,
    name: String,
    activation_id: String,
    parent_activation_id: Option<String>,
    replaces_activation_id: Option<String>,
    replaced_by_activation_id: Option<String>,
    entry_member_id: String,
    current_member_id: String,
    iteration: u32,
    max_iterations: u32,
    state: String,
    failure_reason: Option<String>,
    terminal_provenance: Option<String>,
    current_child_activation_id: Option<String>,
    started_at: String,
    ended_at: Option<String>,
}

#[derive(ToSchema)]
pub(crate) struct LoopTurnRecordDoc {
    turn_id: String,
    completion_id: String,
    loop_id: String,
    activation_id: String,
    parent_activation_id: Option<String>,
    iteration: u32,
    member_id: String,
    member_kind: String,
    task_instance_id: String,
    attempt: u32,
    started_at: String,
    ended_at: String,
    outcome: String,
    emitted_control: String,
}

#[derive(ToSchema)]
pub(crate) struct LoopExecutionCoordinateDoc {
    loop_id: String,
    activation_id: String,
    iteration: u32,
}

#[derive(ToSchema)]
pub(crate) struct IgnoredLoopExecutionEventDoc {
    audit_id: String,
    task_instance_id: String,
    event_kind: String,
    received: Option<LoopExecutionCoordinateDoc>,
    current: Option<LoopExecutionCoordinateDoc>,
    reason: String,
    received_at: String,
}

#[derive(ToSchema)]
pub(crate) struct LoopCommandOutcomeDoc {
    idempotency_key: String,
    requested_loop_id: String,
    expected_activation_id: String,
    command: String,
    status: String,
    command_id: String,
    loop_id: String,
    activation_id: String,
    activation_state: String,
    reason: Option<String>,
}
