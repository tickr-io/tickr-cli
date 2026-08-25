// Event log domain mapping: category, filter groups, exact row actions, and
// identity fallback over the generated normalized contract. Raw Event payloads
// remain inspector evidence and are never decoded by presentation code.

import type { Event } from '@/api/client';
import { semanticTokenForState, STATE_TOKEN, type SemanticToken } from '@/api/normalize';

/**
 * Display category — a key-space the event log owns (event-type, not state),
 * but every category resolves into the *same* `SemanticToken` vocabulary the
 * state palette uses (see `EVENT_TOKEN`), so the two surfaces speak one colour
 * language. `waiting` is the unresolved-amber bucket (a parked turn, a gate
 * dispatched and awaiting its signal); `cancel` is terminal-red, aligned with
 * the state map's `cancelled`.
 */
export type EventCat =
  | 'workflow'
  | 'task'
  | 'gate'
  | 'success'
  | 'failure'
  | 'cancel'
  | 'waiting';

/**
 * Category per current Tenant-visible event type. Cluster and timer internals
 * never reach the data plane. A future type is deliberately uncategorized and
 * receives neutral styling without failing the row.
 */
export const EVENT_CAT: Record<string, EventCat> = {
  CreateWorkflowInstance: 'workflow',
  CancelWorkflowInstance: 'cancel',
  WorkflowSubmitted: 'workflow',
  WorkflowActive: 'workflow',
  WorkflowInactive: 'workflow',
  WorkflowInstanceCreated: 'workflow',
  WorkflowTriggered: 'workflow',
  WorkflowCompleted: 'success',
  WorkflowFailed: 'failure',
  WorkflowCancelled: 'cancel',
  WorkflowInstancePatched: 'workflow',
  TaskInstanceCreated: 'task',
  TaskQueued: 'task',
  TaskDelivered: 'task',
  TaskAssigned: 'task',
  TaskStarted: 'task',
  TaskCompleted: 'success',
  TaskFailed: 'failure',
  TaskParked: 'waiting',
  TaskCancelled: 'cancel',
  GateDispatched: 'waiting',
  GateOutcome: 'gate',
  GateTimeoutFired: 'failure',
};

/**
 * The event-log-local colour vocabulary: the five shared `SemanticToken`s PLUS
 * two event-log-only lifecycle hues the shared status palette does not hold —
 * `workflow-lifecycle` (violet/indigo) and `task-lifecycle` (cyan). The event
 * log owns its category key-space, so it widens the token vocabulary *here*
 * without touching the closed shared status union (`SemanticToken`) that the
 * graph node, badge, and timeline all resolve through — those hues would
 * dead-end at the badge variant and pollute the fixed status palette. The
 * outcome and gate buckets still resolve through the shared status tokens, so
 * cross-map parity with the state palette is untouched.
 */
export type EventLogToken = SemanticToken | 'workflow-lifecycle' | 'task-lifecycle';

/**
 * Category → event-log token. Outcome buckets use the shared status palette;
 * workflow/task lifecycle retain their event-log-local hues.
 */
export const EVENT_TOKEN: Record<EventCat, EventLogToken> = {
  workflow: 'workflow-lifecycle',
  task: 'task-lifecycle',
  gate: 'info',
  success: 'success',
  failure: 'destructive',
  cancel: 'neutral',
  waiting: 'warning',
};

type EventFacts = Event['normalized']['facts'];
type EventEntity = NonNullable<Event['normalized']['subject']>;

/** Resolve an event through its canonical category and payload-proven reason. */
export function eventToken(eventType: string, facts?: EventFacts): EventLogToken {
  const cat = EVENT_CAT[eventType];
  if (cat === undefined) return 'neutral';
  if (cat === 'cancel') {
    const reason =
      facts && 'reason' in facts && typeof facts.reason === 'string' ? facts.reason : null;
    return semanticTokenForState('cancelled', reason);
  }
  return EVENT_TOKEN[cat];
}

/**
 * Event types whose colour MUST track a canonical state's colour — the shared
 * semantics across the two key-spaces. The cross-map parity test asserts
 * `eventToken(type)` equals `STATE_TOKEN[state]` for each pair (reading the
 * real state table, not a copy), so recolouring one map without the other
 * fails CI.
 */
export const EVENT_STATE_PARITY: ReadonlyArray<[string, keyof typeof STATE_TOKEN]> = [
  ['WorkflowCompleted', 'completed'],
  ['TaskCompleted', 'completed'],
  ['WorkflowFailed', 'failed'],
  ['TaskFailed', 'failed'],
  ['WorkflowCancelled', 'cancelled'],
  ['TaskCancelled', 'cancelled'],
  ['TaskParked', 'parked'],
];

/**
 * Operator filters include both entity families and every lifecycle/outcome
 * category. Unknown future Events remain visible only under All.
 */
export const FILTERS = [
  'All',
  'Workflow',
  'Task',
  'Gate',
  'Success',
  'Failure',
  'Cancelled',
  'Waiting',
] as const;
export type EventFilter = (typeof FILTERS)[number];
const WORKFLOW_TYPES = new Set([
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
]);
const TASK_TYPES = new Set([
  'TaskInstanceCreated',
  'TaskQueued',
  'TaskDelivered',
  'TaskAssigned',
  'TaskStarted',
  'TaskCompleted',
  'TaskFailed',
  'TaskCancelled',
  'TaskParked',
]);
const GATE_TYPES = new Set(['GateDispatched', 'GateOutcome', 'GateTimeoutFired']);

export function matchesFilter(eventType: string, filter: EventFilter): boolean {
  switch (filter) {
    case 'All':
      return true;
    case 'Workflow':
      return WORKFLOW_TYPES.has(eventType);
    case 'Task':
      return TASK_TYPES.has(eventType);
    case 'Gate':
      return GATE_TYPES.has(eventType);
    case 'Success':
      return EVENT_CAT[eventType] === 'success';
    case 'Failure':
      return EVENT_CAT[eventType] === 'failure';
    case 'Cancelled':
      return EVENT_CAT[eventType] === 'cancel';
    case 'Waiting':
      return EVENT_CAT[eventType] === 'waiting';
  }
}

const ACTION = {
  create_workflow_instance: 'workflow instance requested',
  cancel_workflow_instance: 'cancel requested',
  workflow_submitted: 'workflow definition submitted',
  workflow_active: 'workflow definition activated',
  workflow_inactive: 'workflow definition deactivated',
  workflow_instance_created: 'workflow instance created',
  workflow_triggered: 'workflow triggered',
  workflow_completed: 'workflow completed',
  workflow_failed: 'workflow failed',
  workflow_cancelled: 'workflow cancelled',
  workflow_instance_patched: 'workflow instance patched',
  task_instance_created: 'task instance minted',
  task_queued: 'task queued for execution',
  task_delivered: 'task delivered',
  task_assigned: 'task assigned to executor',
  task_started: 'task execution started',
  task_completed: 'task completed',
  task_failed: 'task failed',
  task_parked: 'task parked — loop turn',
  task_cancelled: 'task cancelled',
  gate_dispatched: 'edge gates dispatched',
  gate_outcome: 'gate outcome received',
  gate_timeout_fired: 'edge gates expired — no wakeup in time',
  unknown: 'event recorded',
} satisfies Record<EventFacts['kind'], string>;

const KIND_LABEL: Record<EventEntity['kind'], string> = {
  Tenant: 'Tenant',
  Workflow: 'Workflow',
  WorkflowInstance: 'Workflow instance',
  Task: 'Task',
  TaskInstance: 'Task instance',
  Edge: 'Edge',
  Signal: 'Signal',
  Executor: 'Executor',
  Patch: 'Patch',
  ExternalEvent: 'External Event',
};

export function entityKindLabel(kind: EventEntity['kind']): string {
  return KIND_LABEL[kind];
}

/** Honest identity fallback: retained name, then typed code, then UUID. */
export function entityDisplay(entity: EventEntity): string {
  return entity.name || entity.code || entity.id;
}

function factContext(facts: EventFacts): string[] {
  const context: string[] = [];
  if ('reason' in facts) context.push(`reason ${facts.reason}`);
  if ('trigger_provenance' in facts) {
    context.push(`trigger ${facts.trigger_provenance.kind}`);
  }
  if ('workflow_version' in facts) context.push(`version ${facts.workflow_version}`);
  if ('resulting_version' in facts) context.push(`version ${facts.resulting_version}`);
  if ('scheduled_at' in facts && facts.scheduled_at) {
    context.push(`scheduled ${facts.scheduled_at}`);
  }
  if ('routing_variable_names' in facts && facts.routing_variable_names.length > 0) {
    context.push(`routing ${facts.routing_variable_names.join(', ')}`);
  }
  if (
    'self_patch_stall_ttl_seconds' in facts &&
    facts.self_patch_stall_ttl_seconds !== null &&
    facts.self_patch_stall_ttl_seconds !== undefined
  ) {
    context.push(`stall TTL ${facts.self_patch_stall_ttl_seconds}s`);
  }
  if ('replay_seed_present' in facts && facts.replay_seed_present) {
    context.push('replay seed retained');
  }
  return context;
}

/**
 * The row view model consumes generated normalized fields only. Raw payload
 * remains evidence for the inspector and is never interpreted by React.
 */
export function describeEvent(ev: Pick<Event, 'normalized'>): {
  action: string;
  subject: EventEntity | null;
  context: string[];
} {
  const subject = ev.normalized.subject ?? null;
  const related = ev.normalized.references
    .filter(
      (reference) =>
        !subject || reference.kind !== subject.kind || reference.id !== subject.id,
    )
    .slice(0, 2)
    .map((reference) => `${entityKindLabel(reference.kind)} ${entityDisplay(reference)}`);
  return {
    action: ACTION[ev.normalized.facts.kind],
    subject,
    context: [...factContext(ev.normalized.facts), ...related],
  };
}

/**
 * Merge a newest-first Event page into the arrival-ordered buffer by `seq`.
 * Concurrent initial polls can return the same page before either advances the
 * cursor, so deduplication belongs at the buffer boundary rather than relying
 * on request timing.
 */
export function mergeEventPage<T extends Pick<Event, 'seq'>>(
  fresh: readonly T[],
  previous: readonly T[],
  cap: number,
): T[] {
  const merged: T[] = [];
  const seen = new Set<number>();
  for (const event of fresh) {
    if (!seen.has(event.seq)) {
      seen.add(event.seq);
      merged.push(event);
      if (merged.length === cap) return merged;
    }
  }
  for (const event of previous) {
    if (!seen.has(event.seq)) {
      seen.add(event.seq);
      merged.push(event);
      if (merged.length === cap) break;
    }
  }
  return merged;
}

/**
 * Display order over the arrival-ordered buffer: newest occurrence time first
 * (`ts` descending), tiebroken by arrival (`seq` descending). A *derived view*
 * only — the poll cursor and buffer retention stay on arrival (`seq`) order, so
 * delivery is unchanged (gap-free, duplicate-free); this client-side sort is
 * what makes the visible rows read in occurrence order while the cursor keeps
 * paging by arrival. Out of scope: an event older than the oldest buffered row
 * sorts to the bottom of the visible window rather than its true global
 * position — this is a live tail, and a reload re-fetches in occurrence order.
 */
export function displayOrdered<T extends Pick<Event, 'ts' | 'seq'>>(events: readonly T[]): T[] {
  return [...events].sort((a, b) => {
    const at = new Date(a.ts).getTime();
    const bt = new Date(b.ts).getTime();
    return bt - at || b.seq - a.seq;
  });
}

/** `14:03:27` wall-clock rendering of an RFC3339 timestamp. */
export function clockTime(ts: string): string {
  const d = new Date(ts);
  const p = (n: number) => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/** Relative age, coarse on purpose: `4s ago`, `3m ago`, `2h ago`. */
export function relTime(ts: string, nowMs: number): string {
  const s = Math.max(0, Math.round((nowMs - new Date(ts).getTime()) / 1000));
  if (s < 60) return `${s}s ago`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.floor(h / 24)}d ago`;
}
