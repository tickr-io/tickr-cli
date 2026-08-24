import { normalizeState } from '@/api/normalize';

export const INSTANCE_SNAPSHOT_POLL_MS = 5_000;

/** A Workflow instance state with no further transitions. */
export function isTerminalInstanceState(state: string | undefined): boolean {
  const normalized = normalizeState(state);
  return normalized === 'completed' || normalized === 'failed' || normalized === 'cancelled';
}

export function instanceSnapshotPollInterval(state: string | undefined): number | false {
  return isTerminalInstanceState(state) ? false : INSTANCE_SNAPSHOT_POLL_MS;
}
