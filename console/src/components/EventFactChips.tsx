import type { EventFactChip } from '@/lib/events';
import { cn } from '@/lib/utils';

export function EventFactChips({
  chips,
  className,
}: {
  chips: readonly EventFactChip[];
  className?: string;
}) {
  if (chips.length === 0) return null;

  return (
    <span className={cn('flex min-w-0 flex-wrap gap-1.5', className)} data-testid="event-fact-chips">
      {chips.map((chip) => (
        <span
          key={chip.label}
          className="inline-flex min-w-0 items-center gap-1 rounded-sm border border-border/70 bg-muted/35 px-1.5 py-0.5 font-mono text-[10px] leading-none"
          data-testid="event-fact-chip"
          aria-label={`${chip.label} ${chip.value}`}
          title={`${chip.label}: ${chip.value}`}
        >
          <span className="uppercase tracking-wide text-muted-foreground">{chip.label}</span>
          <span className="max-w-48 truncate text-foreground/80">{chip.value}</span>
        </span>
      ))}
    </span>
  );
}
