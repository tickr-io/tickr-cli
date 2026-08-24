import { describe, expect, it } from 'vitest';
import { taskLifecyclePaint } from './taskLifecycle';

describe('taskLifecyclePaint', () => {
  it.each([
    ['Completed', 'completed', 'success', true, 'Completed'],
    ['Running', 'in_progress', 'info', true, 'Running'],
    ['Parked', 'parked', 'warning', true, 'Parked'],
    ['Scheduled', 'scheduled', 'warning', true, 'Scheduled'],
    ['Failed', 'failed', 'destructive', true, 'Failed'],
    ['Killed', 'killed', 'destructive', true, 'Killed'],
    ['TimedOut', 'timed_out', 'destructive', true, 'Timed out'],
    ['Cancelled', 'cancelled', 'neutral', true, 'Cancelled'],
    ['Pending', 'pending', 'neutral', false, 'Pending'],
  ] as const)(
    'maps %s through the canonical lifecycle family',
    (raw, key, token, wash, label) => {
      const result = taskLifecyclePaint({ state: raw }, 0);
      expect(result).toMatchObject({ key, token, wash, label });
    },
  );

  it('resolves timeout cancellation before label and semantic token selection', () => {
    expect(
      taskLifecyclePaint({ state: 'Cancelled', cancelReason: 'Timeout' }, 0),
    ).toMatchObject({
      key: 'timed_out',
      label: 'Timed out',
      token: 'destructive',
      tokenVar: 'var(--destructive)',
      cancelled: true,
    });
  });

  it('keeps ordinary cancellation neutral with the cancellation channel', () => {
    expect(
      taskLifecyclePaint({ state: 'Cancelled', cancelReason: 'User' }, 0),
    ).toMatchObject({
      key: 'cancelled',
      label: 'Cancelled',
      token: 'neutral',
      tokenVar: 'var(--muted-foreground)',
      wash: true,
      cancelled: true,
    });
  });

  it('keeps every Ghost neutral while preserving exact GroundKind outcome', () => {
    expect(taskLifecyclePaint({ ghost: true, ground: 'Success' }, 0)).toMatchObject({
      key: 'ghost',
      label: 'Ghost · succeeded',
      token: 'neutral',
      wash: true,
      ghost: true,
      cancelled: false,
    });
    expect(taskLifecyclePaint({ ghost: true, ground: 'Cancelled' }, 0)).toMatchObject({
      label: 'Ghost · cancelled',
      token: 'neutral',
      ghost: true,
      cancelled: true,
    });
  });

  it('renders never-minted as explicit unfilled absence', () => {
    expect(taskLifecyclePaint({}, 0)).toMatchObject({
      key: 'never-minted',
      label: 'Not started',
      token: 'neutral',
      wash: false,
      motion: 'none',
    });
  });

  it('gives carried Replay fallback precedence over Ghost without claiming an outcome', () => {
    expect(
      taskLifecyclePaint({ preGrounded: true, ghost: true, ground: 'Success' }, 0),
    ).toMatchObject({
      key: 'carried',
      label: 'Carried',
      subline: 'Carried',
      token: 'neutral',
      wash: true,
      carried: true,
      ghost: false,
    });
  });

  it('ticks running elapsed time from the accepted start timestamp', () => {
    const now = new Date('2026-06-12T10:01:04Z').getTime();
    expect(
      taskLifecyclePaint(
        { state: 'Running', startedAt: '2026-06-12T10:00:00Z' },
        now,
      ),
    ).toMatchObject({
      label: 'Running',
      timeLabel: '1m 4s',
      subline: 'Running · 1m 4s',
      motion: 'running',
    });
  });

  it('settles duration at the first terminal transition', () => {
    expect(
      taskLifecyclePaint(
        {
          state: 'Completed',
          startedAt: '2026-06-12T10:00:00Z',
          completedAt: '2026-06-12T10:03:00Z',
          transitions: [
            { at: '2026-06-12T10:00:01Z', to: 'Running' },
            { at: '2026-06-12T10:01:04Z', to: 'Completed' },
            { at: '2026-06-12T10:02:00Z', to: 'Failed' },
          ],
        },
        0,
      ),
    ).toMatchObject({
      label: 'Completed',
      timeLabel: '1m 4s',
      subline: 'Completed · 1m 4s',
      motion: 'none',
    });
  });

  it('removes running motion under reduced motion without removing exact state or time', () => {
    const now = new Date('2026-06-12T10:00:08Z').getTime();
    expect(
      taskLifecyclePaint(
        { state: 'Running', startedAt: '2026-06-12T10:00:00Z' },
        now,
        true,
      ),
    ).toMatchObject({
      subline: 'Running · 8s',
      tokenVar: 'var(--info)',
      motion: 'none',
    });
  });
});
