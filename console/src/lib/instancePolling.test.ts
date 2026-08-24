import { describe, expect, it } from 'vitest';
import {
  INSTANCE_SNAPSHOT_POLL_MS,
  instanceSnapshotPollInterval,
  isTerminalInstanceState,
} from './instancePolling';

describe('Instance snapshot polling policy', () => {
  it.each(['Scheduled', 'InProgress', 'Parked', undefined])(
    'polls non-terminal state %s every five seconds',
    (state) => {
      expect(instanceSnapshotPollInterval(state)).toBe(INSTANCE_SNAPSHOT_POLL_MS);
      expect(INSTANCE_SNAPSHOT_POLL_MS).toBe(5_000);
    },
  );

  it.each(['Completed', 'Failed', 'Cancelled'])('stops at terminal state %s', (state) => {
    expect(isTerminalInstanceState(state)).toBe(true);
    expect(instanceSnapshotPollInterval(state)).toBe(false);
  });
});
