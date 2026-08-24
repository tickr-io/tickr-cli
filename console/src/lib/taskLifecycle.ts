import {
  TOKEN_VAR,
  labelForTaskState,
  normalizeState,
  resolveTaskState,
  semanticTokenForState,
  type CanonicalState,
  type SemanticToken,
} from '@/api/normalize';

export interface TaskTransitionFact {
  at: string;
  to: string;
}

export interface TaskLifecycleFacts {
  state?: string;
  cancelReason?: string;
  startedAt?: string;
  completedAt?: string;
  transitions?: readonly TaskTransitionFact[];
  ghost?: boolean;
  preGrounded?: boolean;
  ground?: string;
}

export type TaskLifecycleKey = CanonicalState | 'never-minted' | 'ghost' | 'carried';
export type TaskMotion = 'running' | 'none';

export interface TaskLifecyclePaint {
  key: TaskLifecycleKey;
  label: string;
  timeLabel: string | null;
  subline: string;
  token: SemanticToken;
  tokenVar: `var(--${string})`;
  wash: boolean;
  ghost: boolean;
  carried: boolean;
  cancelled: boolean;
  motion: TaskMotion;
}

const TERMINAL_STATES: Partial<Record<CanonicalState, true>> = {
  completed: true,
  failed: true,
  cancelled: true,
  killed: true,
  timed_out: true,
  skipped: true,
};

const WASH_STATES: Partial<Record<CanonicalState, true>> = {
  scheduled: true,
  in_progress: true,
  parked: true,
  completed: true,
  failed: true,
  cancelled: true,
  killed: true,
  timed_out: true,
};

const GROUND_OUTCOME: Record<string, string> = {
  success: 'succeeded',
  succeeded: 'succeeded',
  failed: 'failed',
  cancelled: 'cancelled',
  canceled: 'cancelled',
  killed: 'killed',
  timeout: 'timed out',
  timedout: 'timed out',
};

export function formatTaskDuration(ms: number): string {
  const sec = Math.max(0, Math.floor(ms / 1_000));
  if (sec < 60) return `${sec}s`;
  const minutes = Math.floor(sec / 60);
  if (minutes < 60) return `${minutes}m ${sec % 60}s`;
  return `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
}

function timestampMs(raw: string | undefined): number | null {
  if (!raw) return null;
  const value = new Date(raw).getTime();
  return Number.isNaN(value) ? null : value;
}

function firstTerminalAt(transitions: readonly TaskTransitionFact[] | undefined): number | null {
  let first: number | null = null;
  for (const transition of transitions ?? []) {
    if (!TERMINAL_STATES[normalizeState(transition.to)]) continue;
    const at = timestampMs(transition.at);
    if (at != null && (first == null || at < first)) first = at;
  }
  return first;
}

function elapsedLabel(facts: TaskLifecycleFacts, nowMs: number): string | null {
  const started = timestampMs(facts.startedAt);
  if (started == null) return null;
  return formatTaskDuration(nowMs - started);
}

function settledLabel(facts: TaskLifecycleFacts): string | null {
  const started = timestampMs(facts.startedAt);
  if (started == null) return null;
  const terminal = firstTerminalAt(facts.transitions) ?? timestampMs(facts.completedAt);
  return terminal == null ? null : formatTaskDuration(terminal - started);
}

function ghostOutcome(ground: string | undefined): string {
  if (!ground) return 'unknown';
  const compact = ground.toLowerCase().replaceAll('_', '').replaceAll(' ', '');
  return GROUND_OUTCOME[compact] ?? ground.toLowerCase();
}

function paint(
  key: TaskLifecycleKey,
  label: string,
  timeLabel: string | null,
  token: SemanticToken,
  flags: Pick<TaskLifecyclePaint, 'wash' | 'ghost' | 'carried' | 'cancelled' | 'motion'>,
): TaskLifecyclePaint {
  return {
    key,
    label,
    timeLabel,
    subline: timeLabel ? `${label} · ${timeLabel}` : label,
    token,
    tokenVar: TOKEN_VAR[token],
    ...flags,
  };
}

/**
 * Canonical graph-card lifecycle projection. It consumes the shared
 * reason-aware state resolver and semantic-token table; painters only apply
 * the returned channels and never remap labels, colors, or cancellation.
 */
export function taskLifecyclePaint(
  facts: TaskLifecycleFacts,
  nowMs: number,
  reducedMotion = false,
): TaskLifecyclePaint {
  if (facts.preGrounded) {
    return paint('carried', 'Carried', null, 'neutral', {
      wash: true,
      ghost: false,
      carried: true,
      cancelled: false,
      motion: 'none',
    });
  }

  if (facts.ghost) {
    const outcome = ghostOutcome(facts.ground);
    return paint('ghost', `Ghost · ${outcome}`, null, 'neutral', {
      wash: true,
      ghost: true,
      carried: false,
      cancelled: outcome === 'cancelled',
      motion: 'none',
    });
  }

  if (!facts.state) {
    return paint('never-minted', 'Not started', null, 'neutral', {
      wash: false,
      ghost: false,
      carried: false,
      cancelled: false,
      motion: 'none',
    });
  }

  const rawState = normalizeState(facts.state);
  const state = resolveTaskState(rawState, facts.cancelReason);
  const running = state === 'in_progress';
  const label = labelForTaskState(rawState, facts.cancelReason);
  const timeLabel = running
    ? elapsedLabel(facts, nowMs)
    : TERMINAL_STATES[state]
      ? settledLabel(facts)
      : null;

  return paint(state, running ? 'Running' : label, timeLabel, semanticTokenForState(state), {
    wash: WASH_STATES[state] === true,
    ghost: false,
    carried: false,
    cancelled: rawState === 'cancelled',
    motion: running && !reducedMotion ? 'running' : 'none',
  });
}
