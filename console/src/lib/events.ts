// Event log domain mapping: category, filter groups, exact row actions, and
// identity fallback over the generated normalized contract. Raw Event payloads
// remain inspector evidence and are never decoded by presentation code.

import type { Event, EventCategory, EventType } from '@/api/client';
import { semanticTokenForState, type SemanticToken } from '@/api/normalize';

/**
 * Event-log-local colour vocabulary: the five shared state tokens plus the
 * two lifecycle hues owned by the Event log.
 */
export type EventLogToken = SemanticToken | 'workflow-lifecycle' | 'task-lifecycle';

type EventClassification = {
  category: EventCategory;
  token: EventLogToken;
  action: string;
  reasonAwareCancellation?: true;
};

/**
 * One exhaustive Console classification over the generated server
 * Tenant-Event vocabulary. A server EventType addition fails TypeScript until
 * this map supplies its category, summary, and canonical colour.
 */
export const EVENT_CLASSIFICATION = {
  CreateWorkflowInstance: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow instance requested',
  },
  CancelWorkflowInstance: {
    category: 'Workflow',
    token: 'neutral',
    action: 'cancel requested',
    reasonAwareCancellation: true,
  },
  WorkflowSubmitted: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow definition submitted',
  },
  WorkflowActive: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow definition activated',
  },
  WorkflowInactive: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow definition deactivated',
  },
  WorkflowInstanceCreated: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow instance created',
  },
  WorkflowTriggered: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow triggered',
  },
  WorkflowCompleted: {
    category: 'Workflow',
    token: 'success',
    action: 'workflow completed',
  },
  WorkflowFailed: {
    category: 'Workflow',
    token: 'destructive',
    action: 'workflow failed',
  },
  WorkflowCancelled: {
    category: 'Workflow',
    token: 'neutral',
    action: 'workflow cancelled',
    reasonAwareCancellation: true,
  },
  WorkflowInstancePatched: {
    category: 'Workflow',
    token: 'workflow-lifecycle',
    action: 'workflow instance patched',
  },
  TaskInstanceCreated: {
    category: 'Task',
    token: 'task-lifecycle',
    action: 'task instance minted',
  },
  TaskQueued: {
    category: 'Task',
    token: 'task-lifecycle',
    action: 'task queued for execution',
  },
  TaskDelivered: {
    category: 'Task',
    token: 'task-lifecycle',
    action: 'task delivered',
  },
  TaskAssigned: {
    category: 'Task',
    token: 'task-lifecycle',
    action: 'task assigned to executor',
  },
  TaskStarted: {
    category: 'Task',
    token: 'task-lifecycle',
    action: 'task execution started',
  },
  TaskCompleted: {
    category: 'Task',
    token: 'success',
    action: 'task completed',
  },
  TaskFailed: {
    category: 'Task',
    token: 'destructive',
    action: 'task failed',
  },
  TaskParked: {
    category: 'Task',
    token: 'warning',
    action: 'task parked — loop turn',
  },
  TaskCancelled: {
    category: 'Task',
    token: 'neutral',
    action: 'task cancelled',
    reasonAwareCancellation: true,
  },
  GateDispatched: {
    category: 'Gate',
    token: 'warning',
    action: 'edge gates dispatched',
  },
  GateOutcome: {
    category: 'Gate',
    token: 'info',
    action: 'gate outcome received',
  },
  GateTimeoutFired: {
    category: 'Gate',
    token: 'destructive',
    action: 'edge gates expired — no wakeup in time',
  },
  LoopActivated: {
    category: 'Loop',
    token: 'info',
    action: 'Loop activation started',
  },
  LoopIterationAdvanced: {
    category: 'Loop',
    token: 'info',
    action: 'Loop iteration advanced',
  },
  LoopEntryCoalesced: {
    category: 'Loop',
    token: 'info',
    action: 'Loop entry coalesced',
  },
  LoopSucceeded: {
    category: 'Loop',
    token: 'success',
    action: 'Loop succeeded',
  },
  LoopFailed: {
    category: 'Loop',
    token: 'destructive',
    action: 'Loop failed',
  },
  LoopExhausted: {
    category: 'Loop',
    token: 'warning',
    action: 'Loop exhausted',
  },
  LoopCancelled: {
    category: 'Loop',
    token: 'neutral',
    action: 'Loop cancelled',
    reasonAwareCancellation: true,
  },
  LoopControlIgnored: {
    category: 'Loop',
    token: 'neutral',
    action: 'Loop control ignored',
  },
} satisfies Record<EventType, EventClassification>;

export const TENANT_EVENT_TYPES = Object.keys(EVENT_CLASSIFICATION) as EventType[];
export const EVENT_CATEGORY_OPTIONS = Object.values(EVENT_CLASSIFICATION).reduce<EventCategory[]>(
  (categories, classification) => {
    if (!categories.includes(classification.category)) categories.push(classification.category);
    return categories;
  },
  [],
);

type EventFacts = Event['normalized']['facts'];
type EventEntity = NonNullable<Event['normalized']['subject']>;
const EVENT_ACTION_BY_FACT_KIND: Partial<Record<EventFacts['kind'], string>> =
  Object.fromEntries(
    Object.entries(EVENT_CLASSIFICATION).map(([eventType, classification]) => [
      eventType.replace(/([a-z0-9])([A-Z])/g, '$1_$2').toLowerCase(),
      classification.action,
    ]),
  );


const EVENT_CLASSIFICATION_BY_TYPE: Partial<Record<string, EventClassification>> =
  EVENT_CLASSIFICATION;

/** Resolve cancellations through the shared reason-aware state resolver. */
export function eventToken(eventType: string, facts?: EventFacts): EventLogToken {
  const classification = EVENT_CLASSIFICATION_BY_TYPE[eventType];
  if (!classification) return 'neutral';
  if (!classification.reasonAwareCancellation) return classification.token;

  let reason: string | null = null;
  if (facts && 'reason' in facts && typeof facts.reason === 'string') {
    reason = facts.reason;
  } else if (facts && 'cause' in facts && typeof facts.cause === 'string') {
    reason = facts.cause;
  }
  return semanticTokenForState('cancelled', reason);
}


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
  Loop: 'Loop',
};

export function entityKindLabel(kind: EventEntity['kind']): string {
  return KIND_LABEL[kind];
}

/** Honest identity fallback: retained name, then typed code, then UUID. */
export function entityDisplay(entity: EventEntity): string {
  return entity.name || entity.code || entity.id;
}
export type EventFactChip = {
  label: 'Loop' | 'Activation' | 'Iteration' | 'Command' | 'Cause';
  value: string;
};

function factChips(subject: EventEntity | null, facts: EventFacts): EventFactChip[] {
  if (!('activation_id' in facts) || !('iteration' in facts)) return [];

  const chips: EventFactChip[] = [];
  if (subject?.kind === 'Loop') {
    chips.push({ label: 'Loop', value: entityDisplay(subject) });
  }
  chips.push(
    { label: 'Activation', value: facts.activation_id },
    { label: 'Iteration', value: String(facts.iteration) },
  );
  if (facts.command) chips.push({ label: 'Command', value: facts.command });
  if (facts.cause) chips.push({ label: 'Cause', value: facts.cause });
  return chips;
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
  chips: EventFactChip[];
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
    action: EVENT_ACTION_BY_FACT_KIND[ev.normalized.facts.kind] ?? 'event recorded',
    subject,
    context: [...factContext(ev.normalized.facts), ...related],
    chips: factChips(subject, ev.normalized.facts),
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
