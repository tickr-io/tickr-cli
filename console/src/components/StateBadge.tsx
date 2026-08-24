import { Badge } from './ui/badge';
import {
  badgeVariantForState,
  labelForTaskState,
  normalizeState,
  resolveTaskState,
} from '@/api/normalize';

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
  const rawState = normalizeState(state);
  const canonicalState = resolveTaskState(rawState, reason);
  return (
    <Badge variant={badgeVariantForState(canonicalState)}>
      {labelForTaskState(rawState, reason)}
    </Badge>
  );
}
