import { describe, expect, it } from 'vitest';
import type {
  InstanceSnapshot,
  LoopActivationSummary,
  LoopTurnRecord,
  SnapshotTaskInstance,
} from '@/api/client';
import { buildTimelineModel } from './timeline';

const T0 = Date.parse('2026-08-25T10:00:00Z');
const iso = (seconds: number) => new Date(T0 + seconds * 1_000).toISOString();

function taskInstance(
  id: string,
  name: string,
  transitions: SnapshotTaskInstance['transitions'],
): SnapshotTaskInstance {
  return {
    id,
    task_instance_code: `TI-${id}`,
    task_id: `task-${id}`,
    name,
    task_type: 'RegularTask',
    state: 'Parked',
    executor_id: null,
    attempt: 0,
    started_at: iso(0),
    completed_at: null,
    cancel_reason: null,
    kill_confirmation: null,
    transitions,
  };
}

function snapshot(taskInstances: SnapshotTaskInstance[], completedAt = iso(40)): InstanceSnapshot {
  return {
    id: 'instance-1',
    workflow_instance_code: 'WI-LOOP01',
    workflow_id: 'workflow-1',
    name: 'Loop run',
    workflow_name: 'loop-run',
    workflow_version: 1,
    state: 'Completed',
    scheduled_at: iso(0),
    triggered_at: iso(0),
    started_at: iso(0),
    completed_at: completedAt,
    transitions: [],
    triggered_by: { kind: 'Manual', signal_id: null, name: null },
    tags: {},
    storage: 'archived',
    task_count: taskInstances.length,
    completed_tasks: taskInstances.length,
    tasks: [],
    task_instances: taskInstances,
    graph: { start: 'start', end: 'end', nodes: [], edges: [] },
    routing_variables: {},
    version: 0,
    applied_patches: [],
    version_snapshots: {},
    version_closures: {},
    lifetime_evidence_availability: 'available',
    loop_history: null,
  };
}

function activation(endedAt: string | null): LoopActivationSummary {
  return {
    loop_id: 'loop-1',
    name: 'Repair cycle',
    activation_id: 'activation-selected',
    parent_activation_id: null,
    replaces_activation_id: null,
    replaced_by_activation_id: null,
    entry_member_id: 'inspect',
    current_member_id: 'repair',
    iteration: 2,
    max_iterations: 5,
    state: endedAt ? 'Succeeded' : 'Running',
    failure_reason: null,
    terminal_provenance: endedAt ? 'Done' : null,
    current_child_activation_id: null,
    started_at: iso(0),
    ended_at: endedAt,
  };
}

function turn(
  turnId: string,
  taskInstanceId: string,
  startedAt: string,
  endedAt: string,
  activationId = 'activation-selected',
): LoopTurnRecord {
  return {
    turn_id: turnId,
    completion_id: `completion-${turnId}`,
    loop_id: 'loop-1',
    activation_id: activationId,
    parent_activation_id: null,
    iteration: 2,
    member_id: `member-${taskInstanceId}`,
    member_kind: 'task',
    task_instance_id: taskInstanceId,
    attempt: 0,
    started_at: startedAt,
    ended_at: endedAt,
    outcome: 'Completed',
    emitted_control: 'continue',
  };
}

describe('selected Loop activation timeline', () => {
  it('uses turn records and clamps Parked at the earliest next task transition', () => {
    const task = taskInstance('task-a', 'Inspect', [
      { from: 'Assigned', to: 'Running', at: iso(1) },
      { from: 'Running', to: 'Parked', at: iso(10) },
      { from: 'Parked', to: 'Queued', at: iso(20) },
    ]);
    const selectedTurn = turn('turn-a', task.id, iso(2), iso(10));
    const otherActivationTurn = turn(
      'turn-other',
      task.id,
      iso(50),
      iso(60),
      'activation-other',
    );

    const model = buildTimelineModel(snapshot([task]), T0 + 100_000, {
      activation: activation(iso(30)),
      turns: [selectedTurn, otherActivationTurn],
    });

    expect(model.rows).toHaveLength(2);
    expect(model.rows.some((row) => row.key === `task:${task.id}`)).toBe(true);
    const turnRow = model.rows.find((row) => row.key === 'loop-turn:turn-a');
    expect(turnRow?.segments).toEqual([
      expect.objectContaining({ state: 'Running', start: T0 + 2_000, end: T0 + 10_000 }),
      expect.objectContaining({ state: 'Parked', start: T0 + 10_000, end: T0 + 20_000 }),
    ]);
    expect(turnRow?.end).toBe(T0 + 20_000);
    expect(model.max).toBe(T0 + 20_000);
  });

  it('defensively clamps incomplete task history at activation end before workflow end', () => {
    const task = taskInstance('task-b', 'Repair', [
      { from: 'Assigned', to: 'Running', at: iso(4) },
      { from: 'Running', to: 'Parked', at: iso(12) },
    ]);

    const model = buildTimelineModel(snapshot([task], iso(40)), T0 + 100_000, {
      activation: activation(iso(30)),
      turns: [turn('turn-b', task.id, iso(5), iso(12))],
    });

    const turnRow = model.rows.find((row) => row.key === 'loop-turn:turn-b');
    expect(turnRow?.segments?.at(-1)).toEqual(
      expect.objectContaining({ state: 'Parked', end: T0 + 30_000 }),
    );
    expect(turnRow?.end).toBe(T0 + 30_000);
  });

  it('uses workflow terminal time when activation and task closing history are absent', () => {
    const task = taskInstance('task-c', 'Publish', [
      { from: 'Assigned', to: 'Running', at: iso(5) },
      { from: 'Running', to: 'Parked', at: iso(15) },
    ]);

    const model = buildTimelineModel(snapshot([task], iso(40)), T0 + 100_000, {
      activation: activation(null),
      turns: [turn('turn-c', task.id, iso(6), iso(15))],
    });

    const turnRow = model.rows.find((row) => row.key === 'loop-turn:turn-c');
    expect(turnRow?.segments?.at(-1)).toEqual(
      expect.objectContaining({ state: 'Parked', end: T0 + 40_000 }),
    );
    expect(model.max).toBe(T0 + 40_000);
  });
});
