import { describe, it, expect } from 'vitest';
import {
  describeEvent,
  displayOrdered,
  mergeEventPage,
  entityDisplay,
  matchesFilter,
  EVENT_CAT,
  FILTERS,
  EVENT_STATE_PARITY,
  eventToken,
  relTime,
} from './events';
import { STATE_TOKEN } from '@/api/normalize';
import type { Event } from '@/api/client';

describe('normalized Event view model', () => {
  const a = 'aaaaaaaa-1111-2222-3333-444444444444';
  const b = 'bbbbbbbb-1111-2222-3333-444444444444';
  const c = 'cccccccc-1111-2222-3333-444444444444';
  const d = 'dddddddd-1111-2222-3333-444444444444';
  const actions: Array<[Event['normalized']['facts'], string]> = [
    [{ kind: 'create_workflow_instance', workflow_id: a, scheduled_at: null, trigger_provenance: { kind: 'cron' }, requested_workflow_instance_id: null, replay_seed_present: false }, 'workflow instance requested'],
    [{ kind: 'cancel_workflow_instance', workflow_instance_id: a, node_id: null, reason: 'User' }, 'cancel requested'],
    [{ kind: 'workflow_submitted', workflow_id: a, workflow_version: 3 }, 'workflow definition submitted'],
    [{ kind: 'workflow_instance_created', workflow_instance_id: a, originating_signal_id: null }, 'workflow instance created'],
    [{ kind: 'workflow_triggered', workflow_instance_id: a }, 'workflow triggered'],
    [{ kind: 'workflow_completed', workflow_instance_id: a }, 'workflow completed'],
    [{ kind: 'workflow_failed', workflow_instance_id: a }, 'workflow failed'],
    [{ kind: 'workflow_cancelled', workflow_instance_id: a }, 'workflow cancelled'],
    [{ kind: 'workflow_instance_patched', workflow_instance_id: a, patch_id: b, resulting_version: 4 }, 'workflow instance patched'],
    [{ kind: 'task_instance_created', task_instance_id: a }, 'task instance minted'],
    [{ kind: 'task_queued', task_instance_id: a }, 'task queued for execution'],
    [{ kind: 'task_delivered', task_instance_id: a, workflow_instance_id: b, task_id: c }, 'task delivered'],
    [{ kind: 'task_assigned', task_instance_id: a, workflow_instance_id: b, task_id: c, executor_id: d }, 'task assigned to executor'],
    [{ kind: 'task_started', task_instance_id: a, workflow_instance_id: b, task_id: c, executor_id: d }, 'task execution started'],
    [{ kind: 'task_completed', task_instance_id: a, workflow_instance_id: b, task_id: c, executor_id: d, routing_variable_names: ['alpha'], self_patch_id: null, self_patch_stall_ttl_seconds: null }, 'task completed'],
    [{ kind: 'task_failed', task_instance_id: a, workflow_instance_id: b, task_id: c, executor_id: d, reason: 'ExecutionTimeout' }, 'task failed'],
    [{ kind: 'task_parked', task_instance_id: a, workflow_instance_id: b, task_id: c, executor_id: d, routing_variable_names: ['loop_control'] }, 'task parked — loop turn'],
    [{ kind: 'task_cancelled', task_instance_id: null, workflow_instance_id: b, task_id: c, reason: 'Dependency' }, 'task cancelled'],
    [{ kind: 'gate_dispatched', workflow_instance_id: a, edge_id: b }, 'edge gates dispatched'],
    [{ kind: 'gate_outcome', workflow_instance_id: a, edge_id: b, signal_id: c }, 'gate outcome received'],
    [{ kind: 'gate_timeout_fired', workflow_instance_id: a, edge_id: b }, 'edge gates expired — no wakeup in time'],
    [{ kind: 'unknown', raw_event_type: 'SomeFutureEvent' }, 'event recorded'],
  ];

  it.each(actions)('renders exact generated fact action %#', (facts, action) => {
    const described = describeEvent({
      normalized: { subject: null, references: [], facts },
    });
    expect(described.action).toBe(action);
    expect(described.action).not.toMatch(/→| from .* to /);
  });

  it('derives reason, routing names, and provenance context without reading payload values', () => {
    const failed = describeEvent({
      normalized: {
        subject: null,
        references: [],
        facts: {
          kind: 'task_failed',
          task_instance_id: a,
          workflow_instance_id: b,
          task_id: c,
          executor_id: d,
          reason: 'LivenessTimeout',
        },
      },
    });
    expect(failed.context).toContain('reason LivenessTimeout');

    const completed = describeEvent({
      normalized: {
        subject: null,
        references: [],
        facts: {
          kind: 'task_completed',
          task_instance_id: a,
          workflow_instance_id: b,
          task_id: c,
          executor_id: d,
          routing_variable_names: ['alpha', 'omega'],
          self_patch_id: null,
          self_patch_stall_ttl_seconds: null,
        },
      },
    });
    expect(completed.context).toContain('routing alpha, omega');
  });

  it('uses name then typed code then authoritative UUID without fabricated placeholders', () => {
    const base = {
      kind: 'TaskInstance' as const,
      id: a,
      workflow_id: b,
      workflow_instance_id: b,
    };
    expect(entityDisplay({ ...base, name: 'Extract orders', code: 'TI-ABC123' })).toBe('Extract orders');
    expect(entityDisplay({ ...base, name: null, code: 'TI-ABC123' })).toBe('TI-ABC123');
    expect(entityDisplay({ ...base, name: null, code: null })).toBe(a);
    expect(entityDisplay({ ...base, name: null, code: null })).not.toMatch(/unknown/i);
  });
});

describe('filters', () => {
  it('exposes entity-family and every lifecycle/outcome category', () => {
    expect(FILTERS).toEqual([
      'All',
      'Workflow',
      'Task',
      'Gate',
      'Success',
      'Failure',
      'Cancelled',
      'Waiting',
    ]);
    expect(matchesFilter('WorkflowCompleted', 'Workflow')).toBe(true);
    expect(matchesFilter('WorkflowCompleted', 'Success')).toBe(true);
    expect(matchesFilter('TaskCompleted', 'Success')).toBe(true);
    expect(matchesFilter('WorkflowFailed', 'Failure')).toBe(true);
    expect(matchesFilter('TaskFailed', 'Failure')).toBe(true);
    expect(matchesFilter('GateTimeoutFired', 'Failure')).toBe(true);
    expect(matchesFilter('WorkflowCancelled', 'Cancelled')).toBe(true);
    expect(matchesFilter('TaskCancelled', 'Cancelled')).toBe(true);
    expect(matchesFilter('TaskParked', 'Waiting')).toBe(true);
    expect(matchesFilter('GateDispatched', 'Waiting')).toBe(true);
    expect(matchesFilter('GateOutcome', 'Gate')).toBe(true);
    expect(matchesFilter('TaskQueued', 'Workflow')).toBe(false);
    expect(matchesFilter('anything', 'All')).toBe(true);
    expect(matchesFilter('SomeFutureEvent', 'Success')).toBe(false);
  });

  it('covers every categorized Event through its exact category filter', () => {
    const filterForCategory = {
      workflow: 'Workflow',
      task: 'Task',
      gate: 'Gate',
      success: 'Success',
      failure: 'Failure',
      cancel: 'Cancelled',
      waiting: 'Waiting',
    } as const;
    for (const [eventType, category] of Object.entries(EVENT_CAT)) {
      expect(matchesFilter(eventType, filterForCategory[category]), eventType).toBe(true);
    }
  });

  it('has no cluster or timer vocabulary — those never reach the data plane', () => {
    for (const t of ['NodesJoined', 'ArmTimer', 'RemoveTimer', 'OwnershipClaimed']) {
      expect(EVENT_CAT[t]).toBeUndefined();
    }
  });
});

describe('event-type map is pinned to the server tenant-visible set', () => {
  // Twin of the server's `tenant_visible_set_is_pinned` tripwire: the UI map
  // keys must be exactly the server's tenant-visible event types. Reclassifying
  // an event type on the wire (either direction) shows up as a diff here, not
  // as a silently mis-coloured or uncoloured row. `TickReceived` is system-only;
  // current definition-status and run milestones must be present.
  const TENANT_VISIBLE = [
    'CreateWorkflowInstance',
    'CancelWorkflowInstance',
    'WorkflowSubmitted',
    'WorkflowActive',
    'WorkflowInactive',
    'WorkflowInstanceCreated',
    'WorkflowTriggered',
    'WorkflowCompleted',
    'WorkflowFailed',
    'WorkflowCancelled',
    'WorkflowInstancePatched',
    'TaskInstanceCreated',
    'TaskQueued',
    'TaskDelivered',
    'TaskAssigned',
    'TaskStarted',
    'TaskCompleted',
    'TaskFailed',
    'TaskParked',
    'TaskCancelled',
    'GateDispatched',
    'GateOutcome',
    'GateTimeoutFired',
  ];

  it('keys exactly the 23-type tenant-visible set', () => {
    expect(Object.keys(EVENT_CAT).sort()).toEqual([...TENANT_VISIBLE].sort());
  });

  it('drops system-only/invented keys and carries current workflow and task milestones', () => {
    expect(EVENT_CAT.TickReceived).toBeUndefined();
    expect(EVENT_CAT.TaskUpdate).toBeUndefined();
    expect(EVENT_CAT.WorkflowCancelled).toBe('cancel');
    expect(EVENT_CAT.WorkflowInstancePatched).toBe('workflow');
    expect(EVENT_CAT.TaskDelivered).toBe('task');
    expect(EVENT_CAT.TaskAssigned).toBe('task');
    expect(EVENT_CAT.TaskStarted).toBe('task');
  });
});

describe('cross-map palette parity', () => {
  // The event-type map and the state→token table key different spaces, so they
  // cannot share a table — but they MUST resolve shared semantics to the same
  // token. This is the guard the issue's deepening turns on: recolouring one
  // map without the other fails CI here.
  it.each(EVENT_STATE_PARITY)('%s agrees with state %s on its token', (eventType, state) => {
    expect(eventToken(eventType)).toBe(STATE_TOKEN[state]);
  });

  it('maps ordinary cancellation to neutral and timeout cancellation to destructive', () => {
    expect(eventToken('TaskCancelled')).toBe('neutral');
    expect(eventToken('WorkflowCancelled')).toBe('neutral');
    expect(eventToken('TaskCancelled')).toBe(STATE_TOKEN.cancelled);
    expect(
      eventToken('TaskCancelled', {
        kind: 'task_cancelled',
        task_instance_id: null,
        workflow_instance_id: 'aaaaaaaa-1111-2222-3333-444444444444',
        task_id: 'bbbbbbbb-1111-2222-3333-444444444444',
        reason: 'Timeout',
      }),
    ).toBe('destructive');
  });

  it('resolves GateTimeoutFired red under the unified terminal-failure rule', () => {
    expect(eventToken('GateTimeoutFired')).toBe('destructive');
  });

  it('keeps TaskParked off happy-path/neutral colour (amber unresolved)', () => {
    expect(eventToken('TaskParked')).toBe('warning');
    expect(eventToken('TaskParked')).toBe(STATE_TOKEN.parked);
    expect(eventToken('TaskParked')).not.toBe('neutral');
    expect(eventToken('TaskParked')).not.toBe('success');
  });
});

describe('lifecycle colour buckets', () => {
  // The two quiet lifecycle levels read as distinct event-log-local hues, not
  // the shared status tokens: workflow → violet, task → cyan.
  it('resolves workflow-lifecycle events to the violet bucket', () => {
    for (const t of [
      'CreateWorkflowInstance',
      'WorkflowSubmitted',
      'WorkflowActive',
      'WorkflowInactive',
      'WorkflowInstanceCreated',
      'WorkflowTriggered',
      'WorkflowInstancePatched',
    ]) {
      expect(eventToken(t)).toBe('workflow-lifecycle');
    }
  });

  it('resolves the five quiet task-lifecycle events to the cyan bucket', () => {
    for (const t of [
      'TaskInstanceCreated',
      'TaskQueued',
      'TaskDelivered',
      'TaskAssigned',
      'TaskStarted',
    ]) {
      expect(eventToken(t)).toBe('task-lifecycle');
    }
  });

  it('does NOT reuse in-progress blue (info) for workflow lifecycle', () => {
    expect(eventToken('WorkflowTriggered')).not.toBe('info');
  });

  it('splits the fallback: an unknown/unclassified type is neutral grey, not task', () => {
    // Once task lifecycle is a vivid colour, the old default-to-task fallback
    // would paint every unclassified event as a task — so unknown must be grey.
    expect(eventToken('SomeFutureEvent')).toBe('neutral');
    expect(eventToken('SomeFutureEvent')).not.toBe('task-lifecycle');
    expect(eventToken('')).toBe('neutral');
  });
});

describe('arrival buffer merge', () => {
  const ev = (seq: number) => ({ seq });

  it('deduplicates concurrent initial pages and preserves fresh-first arrival order', () => {
    expect(
      mergeEventPage([ev(4), ev(3), ev(3)], [ev(3), ev(2), ev(1)], 200).map(
        (event) => event.seq,
      ),
    ).toEqual([4, 3, 2, 1]);
  });

  it('applies the buffer cap after deduplication', () => {
    expect(mergeEventPage([ev(4), ev(3)], [ev(3), ev(2), ev(1)], 3).map((event) => event.seq)).toEqual([
      4,
      3,
      2,
    ]);
  });
});

describe('display order (occurrence time, arrival tiebreak)', () => {
  const ev = (seq: number, ts: string) => ({ seq, ts });

  it('sorts newest occurrence time first, tiebreaking on arrival seq descending', () => {
    const out = displayOrdered([
      ev(1, '2026-07-09T10:00:00Z'),
      ev(2, '2026-07-09T10:00:05Z'),
      ev(3, '2026-07-09T10:00:05Z'),
    ]);
    // ts desc: the two 10:00:05 rows lead, tiebroken by seq desc (3 before 2),
    // then the older 10:00:00 row.
    expect(out.map((e) => e.seq)).toEqual([3, 2, 1]);
  });

  it('a late-arriving older event lands in occurrence order within the buffer, not at the top', () => {
    // Buffer as arrival order would hold it (newest arrival first): the late
    // event (seq 4) carries an older ts than the rows already shown.
    const arrivalOrder = [
      ev(4, '2026-07-09T10:00:02Z'), // late arrival, older occurrence
      ev(3, '2026-07-09T10:00:06Z'),
      ev(2, '2026-07-09T10:00:04Z'),
      ev(1, '2026-07-09T10:00:00Z'),
    ];
    const out = displayOrdered(arrivalOrder);
    expect(out.map((e) => e.seq)).toEqual([3, 2, 4, 1]);
    // It is NOT at the top even though it arrived most recently.
    expect(out[0].seq).not.toBe(4);
  });

  it('is a pure derived view — does not mutate the input buffer', () => {
    const buf = [ev(1, '2026-07-09T10:00:00Z'), ev(2, '2026-07-09T10:00:05Z')];
    const snapshot = buf.map((e) => e.seq);
    displayOrdered(buf);
    expect(buf.map((e) => e.seq)).toEqual(snapshot);
  });
});

describe('time rendering', () => {
  it('relTime is coarse and monotonic', () => {
    const now = Date.parse('2026-06-12T12:00:00Z');
    expect(relTime('2026-06-12T11:59:56Z', now)).toBe('4s ago');
    expect(relTime('2026-06-12T11:57:00Z', now)).toBe('3m ago');
    expect(relTime('2026-06-12T09:00:00Z', now)).toBe('3h ago');
    expect(relTime('2026-06-10T09:00:00Z', now)).toBe('2d ago');
  });

});
