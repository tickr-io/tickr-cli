import { Badge } from './ui/badge';
import { badgeVariantForState, cancelledLabel, normalizeState, STATE_LABEL } from '@/api/normalize';

/**
 * `reason` is the task's `cancel_reason` when the state is `Cancelled`.
 * Ordinary cancellation resolves to the neutral canonical token; `Timeout`
 * resolves to the destructive `timed_out` projection. The same reason drives
 * the operator-facing label.
 */
export function StateBadge({
  state,
  reason,
}: {
  state: string | null | undefined;
  reason?: string | null;
}) {
  const c = normalizeState(state);
  const label = c === 'cancelled' ? cancelledLabel(reason) : STATE_LABEL[c];
  return <Badge variant={badgeVariantForState(c, reason)}>{label}</Badge>;
}
