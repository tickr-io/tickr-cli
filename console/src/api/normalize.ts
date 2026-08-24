/**
 * The Tickr backend emits workflow-instance / task state in two different casings depending on
 * the endpoint:
 *   - /api/workflows, /api/workflows/instances/{id}, /api/workflows/instances/{id}/tasks
 *     -> Rust `format!("{:?}", state)` → PascalCase: "InProgress", "Scheduled", ...
 *   - /api/dashboard/stats — workflows[].status
 *     -> string literals: "in-progress", "scheduled", "completed", "failed",
 *        "pending", "queued", "skipped", "killed", "timed-out", "unknown"
 *
 * This normalizer collapses both into a small canonical set the UI can switch on.
 */
export type CanonicalState =
  | 'scheduled'
  | 'pending'
  | 'queued'
  | 'in_progress'
  | 'parked'
  | 'completed'
  | 'failed'
  | 'cancelled'
  | 'killed'
  | 'timed_out'
  | 'skipped'
  | 'unknown';

const MAP: Record<string, CanonicalState> = {
  // PascalCase (WorkflowState / TaskState debug)
  Scheduled: 'scheduled',
  PendingSchedule: 'pending',
  Triggered: 'scheduled',
  Pending: 'pending',
  Queued: 'queued',
  InProgress: 'in_progress',
  Running: 'in_progress',
  Parked: 'parked',
  Completed: 'completed',
  Failed: 'failed',
  Cancelled: 'cancelled',
  Killed: 'killed',
  TimedOut: 'timed_out',
  Skipped: 'skipped',
  // kebab-case (legacy dashboard status strings)
  scheduled: 'scheduled',
  pending: 'pending',
  queued: 'queued',
  'in-progress': 'in_progress',
  parked: 'parked',
  completed: 'completed',
  failed: 'failed',
  cancelled: 'cancelled',
  killed: 'killed',
  'timed-out': 'timed_out',
  skipped: 'skipped',
  unknown: 'unknown',
};

export function normalizeState(raw: string | null | undefined): CanonicalState {
  if (!raw) return 'unknown';
  return MAP[raw] ?? 'unknown';
}

/**
 * The day-clock's five display buckets. Distinct from `normalizeState`, which
 * stays canonical so the workflow detail page can show substrate states
 * verbatim. The substrate's transient-by-construction states
 * (`PendingSchedule`, `Triggered`) fold into `scheduled`; `Killed` and
 * `TimedOut` fold into `failed`; first-class Workflow cancellation remains a
 * distinct `cancelled` outcome. States outside the five families (`Pending`,
 * `Queued`, `Skipped`, `Unknown`) are not bucketed — they return `null`.
 */
export type ClockBucket = 'scheduled' | 'in_progress' | 'completed' | 'failed' | 'cancelled';

const CLOCK_FOLD: Partial<Record<CanonicalState, ClockBucket>> = {
  scheduled: 'scheduled',
  pending: 'scheduled', // PendingSchedule
  in_progress: 'in_progress',
  completed: 'completed',
  failed: 'failed',
  cancelled: 'cancelled',
  killed: 'failed',
  timed_out: 'failed',
};

export function clockBucketForState(raw: string | null | undefined): ClockBucket | null {
  return CLOCK_FOLD[normalizeState(raw)] ?? null;
}

export const STATE_LABEL: Record<CanonicalState, string> = {
  scheduled: 'Scheduled',
  pending: 'Pending',
  queued: 'Queued',
  in_progress: 'In progress',
  parked: 'Parked',
  completed: 'Completed',
  failed: 'Failed',
  cancelled: 'Cancelled',
  killed: 'Killed',
  timed_out: 'Timed out',
  skipped: 'Skipped',
  unknown: 'Unknown',
};

/** Reason-driven label for a cancelled task. Ordinary cancellation is neutral,
 * while `Timeout` canonically projects to the destructive `timed_out` outcome.
 * The label follows the same reason input: user/executor cancellation reads
 * "Cancelled", dependency cancellation reads "Skipped", external cancellation
 * reads "Cancelled (signal)", and timeout reads "Timed out". */
export const CANCEL_REASON_LABEL: Record<string, string> = {
  User: 'Cancelled',
  Dependency: 'Skipped',
  External: 'Cancelled (signal)',
  Executor: 'Cancelled',
  Timeout: 'Timed out',
};

export function cancelledLabel(reason: string | null | undefined): string {
  return (reason ? CANCEL_REASON_LABEL[reason] : undefined) ?? STATE_LABEL.cancelled;
}

/**
 * Human suffix for a cancelled task's kill-confirmation sub-status (distinct
 * from its terminal state). `Confirmed` → "kill confirmed" (the executor acked
 * the process group is gone); `Unconfirmed` → "kill unconfirmed" (the kill was
 * requested but no ack landed — a zombie process may still be alive). `null` /
 * absent → no suffix (no kill was requested for this task). The operator reads
 * this alongside the "Cancelled" label to know whether the work truly stopped.
 */
export function killConfirmationLabel(kc: string | null | undefined): string | null {
  if (kc === 'Confirmed') return 'kill confirmed';
  if (kc === 'Unconfirmed') return 'kill unconfirmed';
  return null;
}

export type BadgeVariant =
  | 'default'
  | 'secondary'
  | 'destructive'
  | 'outline'
  | 'success'
  | 'warning'
  | 'info';

/**
 * `neutral` is the shared slate token; the others map 1:1 to the
 * `--success` / `--info` / `--warning` / `--destructive` CSS tokens.
 */
export type SemanticToken = 'success' | 'info' | 'warning' | 'destructive' | 'neutral';

/**
 * The base canonical state→colour source. Ordinary cancellation is neutral;
 * timeout cancellation is the one reason-aware override applied by
 * `semanticTokenForState`. A never-minted task is not a key here — consumers
 * render that absence explicitly as neutral.
 */
export const STATE_TOKEN: Record<CanonicalState, SemanticToken> = {
  scheduled: 'warning',
  pending: 'neutral',
  queued: 'neutral',
  in_progress: 'info',
  parked: 'warning',
  completed: 'success',
  failed: 'destructive',
  cancelled: 'neutral',
  killed: 'destructive',
  timed_out: 'destructive',
  skipped: 'neutral',
  unknown: 'neutral',
};

/** Resolve reason before any label or semantic-token lookup. */
export function resolveTaskState(
  state: CanonicalState,
  cancelReason?: string | null,
): CanonicalState {
  return state === 'cancelled' && cancelReason === 'Timeout' ? 'timed_out' : state;
}

/** Operator-facing label through the same reason-aware state projection. */
export function labelForTaskState(
  state: CanonicalState,
  cancelReason?: string | null,
): string {
  const resolved = resolveTaskState(state, cancelReason);
  if (resolved === 'cancelled') return cancelledLabel(cancelReason);
  return STATE_LABEL[resolved];
}

/** Resolve semantic token after the sole reason-sensitive state projection. */
export function semanticTokenForState(
  state: CanonicalState,
  cancelReason?: string | null,
): SemanticToken {
  return STATE_TOKEN[resolveTaskState(state, cancelReason)];
}

/** Semantic token → its theme-aware CSS variable. */
export const TOKEN_VAR: Record<SemanticToken, `var(--${string})`> = {
  success: 'var(--success)',
  info: 'var(--info)',
  warning: 'var(--warning)',
  destructive: 'var(--destructive)',
  neutral: 'var(--muted-foreground)',
};

/** The four resolved gate states the live graph colours (a gate that is still
 * `Idle` wears its bare kind hue, with no state swatch). */
export type ResolvedGateState = 'dispatched' | 'satisfied' | 'rejected' | 'cancelled';

export const GATE_STATE_TOKEN: Record<ResolvedGateState, SemanticToken> = {
  dispatched: 'warning',
  satisfied: 'success',
  rejected: 'destructive',
  cancelled: 'neutral',
};

const RESOLVED_GATE_STATES = new Set<string>(['dispatched', 'satisfied', 'rejected', 'cancelled']);

/** Narrow a raw gate state to the resolved set the palette colours, or `null`
 * for `Idle` (kind hue, no state swatch). */
export function resolvedGateState(raw: string): ResolvedGateState | null {
  const st = raw.toLowerCase();
  return RESOLVED_GATE_STATES.has(st) ? (st as ResolvedGateState) : null;
}

/**
 * Semantic token → badge variant. The badge palette resolves through the same
 * token vocabulary as every other status surface; `neutral` renders as the
 * slate `secondary` fill matching `--muted-foreground`.
 */
const TOKEN_BADGE: Record<SemanticToken, BadgeVariant> = {
  success: 'success',
  info: 'info',
  warning: 'warning',
  destructive: 'destructive',
  neutral: 'secondary',
};

/** Resolve a badge through the same reason-aware canonical token path. */
export function badgeVariantForState(
  state: CanonicalState,
  cancelReason?: string | null,
): BadgeVariant {
  return TOKEN_BADGE[semanticTokenForState(state, cancelReason)];
}

/** Base state-only badge map retained for consumers without cancellation reason. */
export const STATE_BADGE: Record<CanonicalState, BadgeVariant> = Object.fromEntries(
  (Object.keys(STATE_TOKEN) as CanonicalState[]).map((state) => [
    state,
    badgeVariantForState(state),
  ]),
) as Record<CanonicalState, BadgeVariant>;
