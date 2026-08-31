//! The executor's view of the published **task-coordination contract**
//! ([`tickr_proto::task`]). The executor decodes the dispatch and cancel-request
//! protobuf messages it receives into execution-slice structs and encodes task
//! events and cancellation acknowledgements against the same contract.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;

use anyhow::{anyhow, Result};
use prost::Message;
use tickr_proto::task as tc;
use uuid::Uuid;

fn parse_uuid(s: &str, field: &str) -> Result<Uuid> {
    Uuid::parse_str(s).map_err(|e| anyhow!("{field} `{s}`: {e}"))
}

/// Immutable coordinate fencing one Loop-owned task execution turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LoopExecutionContext {
    pub loop_id: Uuid,
    pub activation_id: Uuid,
    pub iteration: NonZeroU32,
    pub turn_id: Uuid,
    pub execution_id: Uuid,
}

/// Active same-workflow Loop captured when the task was dispatched.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveLoopTarget {
    pub name: String,
    pub loop_id: Uuid,
    pub activation_id: Uuid,
}

pub(crate) fn execution_context_to_proto(
    context: &LoopExecutionContext,
) -> tc::LoopExecutionContext {
    tc::LoopExecutionContext {
        loop_id: context.loop_id.to_string(),
        activation_id: context.activation_id.to_string(),
        iteration: context.iteration.get(),
        turn_id: context.turn_id.to_string(),
        execution_id: context.execution_id.to_string(),
    }
}

pub(crate) fn execution_context_from_proto(
    context: tc::LoopExecutionContext,
    field: &str,
) -> Result<LoopExecutionContext> {
    Ok(LoopExecutionContext {
        loop_id: parse_uuid(&context.loop_id, &format!("{field} loop_id"))?,
        activation_id: parse_uuid(&context.activation_id, &format!("{field} activation_id"))?,
        iteration: NonZeroU32::new(context.iteration)
            .ok_or_else(|| anyhow!("{field} iteration must be positive"))?,
        turn_id: parse_uuid(&context.turn_id, &format!("{field} turn_id"))?,
        execution_id: parse_uuid(&context.execution_id, &format!("{field} execution_id"))?,
    })
}

/// Runtime execution inputs reconstructed from a `TaskDispatch`.
#[derive(Clone, Debug)]
pub struct DispatchedTask {
    pub task_instance_id: Uuid,
    pub task_id: Uuid,
    pub workflow_instance_id: Uuid,
    pub workflow_id: Uuid,
    pub name: String,
    pub nix_expression_path: String,
    pub nix_args: Vec<String>,
    pub outputs: Vec<String>,
    pub inputs: Vec<String>,
    pub secrets: Vec<String>,
    /// Conductor-minted signal id of the wire `Signal::Trigger` whose dispatch
    /// produced this task; `None` for cron-fired instances. Routes
    /// `from.trigger` reads to `<signal_id>/<name>`.
    pub originating_signal_id: Option<Uuid>,
    /// Per-input-name → gate wakeup signal id, populated for `from.signal`
    /// inputs. Routes `from.signal` reads to `<gate_signal_id>/<name>`.
    pub gate_signal_ids: HashMap<String, Uuid>,
    /// Satisfied gate signal ids on every edge incident to this task — the
    /// ambient resolver set (order is never consulted, so a set).
    pub gate_signal_ids_ambient: HashSet<Uuid>,
    /// Direct owning Loop coordinate, absent for non-Loop tasks.
    pub loop_execution_context: Option<LoopExecutionContext>,
    /// Active same-instance targets captured with dispatch.
    pub active_loop_targets: Vec<ActiveLoopTarget>,
}

/// Encode the execution slice onto the published dispatch contract.
///
/// The local relay normally stages server-authored bytes verbatim. This inverse
/// keeps durable recovery and crash-law tests on the production wire shape.
pub fn encode_dispatch(task: &DispatchedTask) -> Vec<u8> {
    tc::TaskDispatch {
        task_instance_id: task.task_instance_id.to_string(),
        task_id: task.task_id.to_string(),
        workflow_instance_id: task.workflow_instance_id.to_string(),
        workflow_id: task.workflow_id.to_string(),
        name: task.name.clone(),
        nix_expression_path: task.nix_expression_path.clone(),
        nix_args: task.nix_args.clone(),
        outputs: task.outputs.clone(),
        inputs: task.inputs.clone(),
        secrets: task.secrets.clone(),
        originating_signal_id: task.originating_signal_id.map(|id| id.to_string()),
        gate_signal_ids: task
            .gate_signal_ids
            .iter()
            .map(|(name, id)| (name.clone(), id.to_string()))
            .collect(),
        gate_signal_ids_ambient: task
            .gate_signal_ids_ambient
            .iter()
            .map(Uuid::to_string)
            .collect(),
        active_loop_targets: task
            .active_loop_targets
            .iter()
            .map(|target| tc::ActiveLoopTarget {
                name: target.name.clone(),
                loop_id: target.loop_id.to_string(),
                activation_id: target.activation_id.to_string(),
            })
            .collect(),
        loop_execution_context: task
            .loop_execution_context
            .as_ref()
            .map(execution_context_to_proto),
        loop_capability: task
            .loop_execution_context
            .as_ref()
            .map(|_| tc::canonical_loop_capability()),
        ..Default::default()
    }
    .encode_to_vec()
}

/// Decode a dispatched task off the published `TaskDispatch` contract. The
/// conductor republishes the server-authored bytes verbatim onto the dispatch
/// work queue; the executor reconstructs the execution slice here.
pub fn decode_dispatch(bytes: &[u8]) -> Result<DispatchedTask> {
    let p = tc::TaskDispatch::decode(bytes).map_err(|e| anyhow!("decode TaskDispatch: {e}"))?;

    let mut gate_signal_ids = HashMap::with_capacity(p.gate_signal_ids.len());
    for (name, id) in p.gate_signal_ids {
        gate_signal_ids.insert(name, parse_uuid(&id, "TaskDispatch gate_signal_id")?);
    }
    let mut gate_signal_ids_ambient = HashSet::with_capacity(p.gate_signal_ids_ambient.len());
    for id in p.gate_signal_ids_ambient {
        gate_signal_ids_ambient.insert(parse_uuid(&id, "TaskDispatch gate_signal_ids_ambient")?);
    }
    let originating_signal_id = match p.originating_signal_id {
        Some(s) => Some(parse_uuid(&s, "TaskDispatch originating_signal_id")?),
        None => None,
    };
    let loop_execution_context = p
        .loop_execution_context
        .map(|context| execution_context_from_proto(context, "TaskDispatch"))
        .transpose()?;
    if loop_execution_context.is_some() {
        tc::validate_loop_capability(p.loop_capability.as_ref())
            .map_err(|error| anyhow!("TaskDispatch Loop capability rejected: {error}"))?;
    }
    let mut target_names = HashSet::with_capacity(p.active_loop_targets.len());
    let mut active_loop_targets = Vec::with_capacity(p.active_loop_targets.len());
    for target in p.active_loop_targets {
        if target.name.trim().is_empty() {
            return Err(anyhow!("TaskDispatch active Loop target name is empty"));
        }
        if !target_names.insert(target.name.clone()) {
            return Err(anyhow!(
                "TaskDispatch active Loop target name `{}` is duplicated",
                target.name
            ));
        }
        active_loop_targets.push(ActiveLoopTarget {
            name: target.name,
            loop_id: parse_uuid(&target.loop_id, "TaskDispatch active target loop_id")?,
            activation_id: parse_uuid(
                &target.activation_id,
                "TaskDispatch active target activation_id",
            )?,
        });
    }
    if let Some(context) = loop_execution_context {
        if !active_loop_targets.iter().any(|target| {
            target.loop_id == context.loop_id && target.activation_id == context.activation_id
        }) {
            return Err(anyhow!(
                "TaskDispatch Loop execution context is absent from its active target snapshot"
            ));
        }
    }

    Ok(DispatchedTask {
        task_instance_id: parse_uuid(&p.task_instance_id, "TaskDispatch task_instance_id")?,
        task_id: parse_uuid(&p.task_id, "TaskDispatch task_id")?,
        workflow_instance_id: parse_uuid(
            &p.workflow_instance_id,
            "TaskDispatch workflow_instance_id",
        )?,
        workflow_id: parse_uuid(&p.workflow_id, "TaskDispatch workflow_id")?,
        name: p.name,
        nix_expression_path: p.nix_expression_path,
        nix_args: p.nix_args,
        outputs: p.outputs,
        inputs: p.inputs,
        secrets: p.secrets,
        originating_signal_id,
        gate_signal_ids,
        gate_signal_ids_ambient,
        loop_execution_context,
        active_loop_targets,
    })
}

/// The lifecycle events the executor emits on a task. Its vocabulary is the
/// executor's honest *exit observation* — `Completed` = process exit 0,
/// `Failed` = exit ≠ 0 — never a lifecycle verdict (the server owns the
/// lifecycle). `Completed` is published bare; the conductor's completion drain
/// stamps the declared routing variables (and any self-patch) onto it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmitKind {
    Assigned,
    Started,
    Completed,
    Failed,
}

/// Encode a `TaskEvent` the executor emits onto the published contract, stamping
/// the identity header off the dispatched task and this executor's id.
pub fn encode_task_event(task: &DispatchedTask, executor_id: Uuid, kind: EmitKind) -> Vec<u8> {
    use tc::task_event::{Assigned, Completed, Failed, Kind, Started};
    let kind = match kind {
        EmitKind::Assigned => Kind::Assigned(Assigned {}),
        EmitKind::Started => Kind::Started(Started {}),
        EmitKind::Completed => Kind::Completed(Completed {
            // The executor reports a bare completion; the conductor enriches it.
            routing_variables: HashMap::new(),
            self_patch: None,
            self_patch_stall_ttl: None,
            loop_control: None,
        }),
        EmitKind::Failed => Kind::Failed(Failed {}),
    };
    tc::TaskEvent {
        task_instance_id: task.task_instance_id.to_string(),
        task_id: task.task_id.to_string(),
        workflow_instance_id: task.workflow_instance_id.to_string(),
        workflow_id: task.workflow_id.to_string(),
        executor_id: Some(executor_id.to_string()),
        loop_execution_context: task
            .loop_execution_context
            .as_ref()
            .map(execution_context_to_proto),
        kind: Some(kind),
    }
    .encode_to_vec()
}

/// Encode the Conductor-authored liveness verdict on the unchanged published
/// TaskEvent family. The executor identity is absent because the owner is gone.
pub fn encode_unhealthy_task_event(task: &DispatchedTask) -> Vec<u8> {
    tc::TaskEvent {
        task_instance_id: task.task_instance_id.to_string(),
        task_id: task.task_id.to_string(),
        workflow_instance_id: task.workflow_instance_id.to_string(),
        workflow_id: task.workflow_id.to_string(),
        executor_id: None,
        loop_execution_context: task
            .loop_execution_context
            .as_ref()
            .map(execution_context_to_proto),
        kind: Some(tc::task_event::Kind::Unhealthy(
            tc::task_event::Unhealthy {},
        )),
    }
    .encode_to_vec()
}

/// A cancel-request the executor handles: kill a cancelled task's in-flight
/// process group. Carries the ids the executor needs to find the running task
/// and author its ack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelRequest {
    pub task_instance_id: Uuid,
    pub workflow_instance_id: Uuid,
    pub loop_execution_context: Option<LoopExecutionContext>,
}

/// Decode a cancel-request off the published `CancelTaskRequest` contract.
pub fn decode_cancel_request(bytes: &[u8]) -> Result<CancelRequest> {
    let r = tc::CancelTaskRequest::decode(bytes)
        .map_err(|e| anyhow!("decode CancelTaskRequest: {e}"))?;
    Ok(CancelRequest {
        task_instance_id: parse_uuid(&r.task_instance_id, "CancelTaskRequest task_instance_id")?,
        workflow_instance_id: parse_uuid(
            &r.workflow_instance_id,
            "CancelTaskRequest workflow_instance_id",
        )?,
        loop_execution_context: r
            .loop_execution_context
            .map(|context| execution_context_from_proto(context, "CancelTaskRequest"))
            .transpose()?,
    })
}

/// What the executor found when it handled a cancel-request. Both outcomes are
/// terminal for the kill — there is no surviving process either way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KillOutcome {
    /// The task was running (or caught as it spawned); its group was torn down.
    Killed,
    /// No such task was running here — already finished or never picked up.
    NoSuchTask,
}

/// Encode a `CancelTaskAck` executor emits onto the published contract,
/// preserving the exact request coordinate.
pub fn encode_cancel_ack(request: &CancelRequest, outcome: KillOutcome) -> Vec<u8> {
    let outcome = match outcome {
        KillOutcome::Killed => tc::KillOutcome::Killed,
        KillOutcome::NoSuchTask => tc::KillOutcome::NoSuchTask,
    };
    tc::CancelTaskAck {
        task_instance_id: request.task_instance_id.to_string(),
        workflow_instance_id: request.workflow_instance_id.to_string(),
        outcome: outcome as i32,
        loop_execution_context: request
            .loop_execution_context
            .as_ref()
            .map(execution_context_to_proto),
    }
    .encode_to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A dispatch encoded on the contract round-trips into the execution slice
    /// the executor runs — the same proto the server authors and the conductor
    /// republishes verbatim.
    #[test]
    fn dispatch_round_trips_into_execution_slice() {
        let wf = Uuid::new_v4();
        let wi = Uuid::new_v4();
        let ti = Uuid::new_v4();
        let sig = Uuid::new_v4();
        let gate = Uuid::new_v4();
        let ambient = Uuid::new_v4();

        let mut gate_signal_ids = HashMap::new();
        gate_signal_ids.insert("approver".to_string(), gate.to_string());

        let proto = tc::TaskDispatch {
            task_instance_id: ti.to_string(),
            task_id: Uuid::new_v4().to_string(),
            workflow_instance_id: wi.to_string(),
            workflow_id: wf.to_string(),
            name: "ship".to_string(),
            task_type: 0,
            nix_expression_path: "/p#expr".to_string(),
            nix_args: vec!["--flag".to_string()],
            outputs: vec!["out".to_string()],
            inputs: vec!["in".to_string()],
            secrets: vec!["sec".to_string()],
            tenant_id: "acme".to_string(),
            originating_signal_id: Some(sig.to_string()),
            gate_signal_ids,
            gate_signal_ids_ambient: vec![ambient.to_string()],
            active_loop_targets: Vec::new(),
            loop_execution_context: None,
            loop_capability: None,
        };

        let decoded = decode_dispatch(&proto.encode_to_vec()).expect("decode");
        assert_eq!(decoded.task_instance_id, ti);
        assert_eq!(decoded.workflow_instance_id, wi);
        assert_eq!(decoded.workflow_id, wf);
        assert_eq!(decoded.name, "ship");
        assert_eq!(decoded.nix_expression_path, "/p#expr");
        assert_eq!(decoded.nix_args, vec!["--flag".to_string()]);
        assert_eq!(decoded.originating_signal_id, Some(sig));
        assert_eq!(decoded.gate_signal_ids.get("approver"), Some(&gate));
        assert!(decoded.gate_signal_ids_ambient.contains(&ambient));
    }

    /// A cancel-ack the executor emits decodes on the peer's contract, for both
    /// outcomes.
    #[test]
    fn cancel_ack_round_trips_both_outcomes() {
        for (outcome, want) in [
            (KillOutcome::Killed, tc::KillOutcome::Killed),
            (KillOutcome::NoSuchTask, tc::KillOutcome::NoSuchTask),
        ] {
            let request = CancelRequest {
                task_instance_id: Uuid::new_v4(),
                workflow_instance_id: Uuid::new_v4(),
                loop_execution_context: None,
            };
            let bytes = encode_cancel_ack(&request, outcome);
            let decoded = tc::CancelTaskAck::decode(&bytes[..]).expect("decode ack");
            assert_eq!(
                decoded.task_instance_id,
                request.task_instance_id.to_string()
            );
            assert_eq!(
                decoded.workflow_instance_id,
                request.workflow_instance_id.to_string()
            );
            assert_eq!(decoded.outcome, want as i32);
        }
    }

    /// A task event the executor emits decodes on the peer's contract with the
    /// executor id stamped and the identity header carried through.
    #[test]
    fn task_event_encodes_kind_and_executor_id() {
        let task = DispatchedTask {
            task_instance_id: Uuid::new_v4(),
            task_id: Uuid::new_v4(),
            workflow_instance_id: Uuid::new_v4(),
            workflow_id: Uuid::new_v4(),
            name: "t".to_string(),
            nix_expression_path: "/p".to_string(),
            nix_args: vec![],
            outputs: vec![],
            inputs: vec![],
            secrets: vec![],
            originating_signal_id: None,
            gate_signal_ids: HashMap::new(),
            gate_signal_ids_ambient: HashSet::new(),
            loop_execution_context: None,
            active_loop_targets: Vec::new(),
        };
        let executor_id = Uuid::new_v4();
        let bytes = encode_task_event(&task, executor_id, EmitKind::Completed);
        let decoded = tc::TaskEvent::decode(&bytes[..]).expect("decode event");
        assert_eq!(decoded.task_instance_id, task.task_instance_id.to_string());
        assert_eq!(decoded.executor_id, Some(executor_id.to_string()));
        assert!(matches!(
            decoded.kind,
            Some(tc::task_event::Kind::Completed(_))
        ));
    }

    #[test]
    fn loop_capability_guard_rejects_absent_mixed_and_context_losing_dispatch() {
        let context = tc::LoopExecutionContext {
            loop_id: Uuid::new_v4().to_string(),
            activation_id: Uuid::new_v4().to_string(),
            iteration: 1,
            turn_id: Uuid::new_v4().to_string(),
            execution_id: Uuid::new_v4().to_string(),
        };
        let dispatch = |capability| tc::TaskDispatch {
            task_instance_id: Uuid::new_v4().to_string(),
            task_id: Uuid::new_v4().to_string(),
            workflow_instance_id: Uuid::new_v4().to_string(),
            workflow_id: Uuid::new_v4().to_string(),
            name: "loop-member".to_owned(),
            nix_expression_path: "/p".to_owned(),
            active_loop_targets: vec![tc::ActiveLoopTarget {
                name: "review".to_owned(),
                loop_id: context.loop_id.clone(),
                activation_id: context.activation_id.clone(),
            }],
            loop_execution_context: Some(context.clone()),
            loop_capability: capability,
            ..Default::default()
        };

        let absent = decode_dispatch(&dispatch(None).encode_to_vec())
            .expect_err("missing capability must reject before launch");
        assert!(absent.to_string().contains("descriptor is absent"));

        let mut mixed = tc::canonical_loop_capability();
        mixed.conductor_protocol = "loop-regions-v2".to_owned();
        let mixed = decode_dispatch(&dispatch(Some(mixed)).encode_to_vec())
            .expect_err("mixed Conductor support must reject before launch");
        assert!(mixed.to_string().contains("mixed Conductor version"));

        let mut context_losing = tc::canonical_loop_capability();
        context_losing.coordination_preserves_execution_context = false;
        let context_losing = decode_dispatch(&dispatch(Some(context_losing)).encode_to_vec())
            .expect_err("context-losing coordination must reject before launch");
        assert!(context_losing
            .to_string()
            .contains("coordination execution-context"));

        decode_dispatch(&dispatch(Some(tc::canonical_loop_capability())).encode_to_vec())
            .expect("complete evidence preserves the internal Executor seam");
    }

    #[test]
    fn loop_execution_context_is_preserved_on_every_executor_event_and_cancel_ack() {
        let context = LoopExecutionContext {
            loop_id: Uuid::new_v4(),
            activation_id: Uuid::new_v4(),
            iteration: NonZeroU32::new(4).unwrap(),
            turn_id: Uuid::new_v4(),
            execution_id: Uuid::new_v4(),
        };
        let task = DispatchedTask {
            task_instance_id: Uuid::new_v4(),
            task_id: Uuid::new_v4(),
            workflow_instance_id: Uuid::new_v4(),
            workflow_id: Uuid::new_v4(),
            name: "loop-member".to_owned(),
            nix_expression_path: "/p".to_owned(),
            nix_args: Vec::new(),
            outputs: Vec::new(),
            inputs: Vec::new(),
            secrets: Vec::new(),
            originating_signal_id: None,
            gate_signal_ids: HashMap::new(),
            gate_signal_ids_ambient: HashSet::new(),
            loop_execution_context: Some(context),
            active_loop_targets: vec![ActiveLoopTarget {
                name: "review".to_owned(),
                loop_id: context.loop_id,
                activation_id: context.activation_id,
            }],
        };
        let decoded_dispatch =
            decode_dispatch(&encode_dispatch(&task)).expect("decode Loop dispatch");
        assert_eq!(decoded_dispatch.loop_execution_context, Some(context));

        for kind in [
            EmitKind::Assigned,
            EmitKind::Started,
            EmitKind::Completed,
            EmitKind::Failed,
        ] {
            let event =
                tc::TaskEvent::decode(encode_task_event(&task, Uuid::new_v4(), kind).as_slice())
                    .expect("decode lifecycle event");
            assert_eq!(
                event.loop_execution_context,
                Some(execution_context_to_proto(&context))
            );
            if let Some(tc::task_event::Kind::Completed(completed)) = event.kind {
                assert!(completed.loop_control.is_none());
            }
        }
        let unhealthy = tc::TaskEvent::decode(encode_unhealthy_task_event(&task).as_slice())
            .expect("decode Unhealthy");
        assert_eq!(
            unhealthy.loop_execution_context,
            Some(execution_context_to_proto(&context))
        );

        let request = CancelRequest {
            task_instance_id: task.task_instance_id,
            workflow_instance_id: task.workflow_instance_id,
            loop_execution_context: Some(context),
        };
        let ack =
            tc::CancelTaskAck::decode(encode_cancel_ack(&request, KillOutcome::Killed).as_slice())
                .expect("decode cancellation acknowledgement");
        assert_eq!(
            ack.loop_execution_context,
            Some(execution_context_to_proto(&context))
        );
    }
}
