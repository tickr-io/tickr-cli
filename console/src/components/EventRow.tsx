// The shared facts-first Event row renderer. It consumes generated normalized
// subjects, references, and facts; raw payload interpretation stays out of
// React and remains available in the evidence inspector.

import type { Event as ApiEvent } from '@/api/client';
import { OperatorCode } from '@/components/OperatorCode';
import { EventFactChips } from '@/components/EventFactChips';
import {
  clockTime,
  describeEvent,
  entityDisplay,
  eventToken,
  relTime,
  type EventLogToken,
} from '@/lib/events';
import { cn } from '@/lib/utils';

/** Tailwind colour classes per event-log token. The five shared tokens use the
 * same status vocabulary the state palette resolves into, so an outcome event
 * and its state read the same hue; the two event-log-local lifecycle hues
 * (workflow-violet / task-cyan) are the event log's own, no status surface
 * resolves them. */
const TOKEN_DOT: Record<EventLogToken, string> = {
  success: 'bg-success',
  info: 'bg-info',
  warning: 'bg-warning',
  destructive: 'bg-destructive',
  neutral: 'bg-muted-foreground',
  'workflow-lifecycle': 'bg-event-workflow',
  'task-lifecycle': 'bg-event-task',
};
const TOKEN_TEXT: Record<EventLogToken, string> = {
  success: 'text-success',
  info: 'text-info',
  warning: 'text-warning',
  destructive: 'text-destructive',
  neutral: 'text-muted-foreground',
  'workflow-lifecycle': 'text-event-workflow',
  'task-lifecycle': 'text-event-task',
};

export function EventRow({
  ev,
  nowMs,
  isNew,
  selected = false,
  onSelect,
  variant = 'compact',
}: {
  ev: ApiEvent;
  nowMs: number;
  isNew: boolean;
  selected?: boolean;
  onSelect?: () => void;
  variant?: 'compact' | 'ledger';
}) {
  const token = eventToken(ev.event_type, ev.normalized.facts);
  const { action, subject, context, chips } = describeEvent(ev);
  const subjectLabel = subject ? entityDisplay(subject) : ev.server_event_code;
  const ledger = variant === 'ledger';
  const taskScoped = subject?.kind === 'Task' || subject?.kind === 'TaskInstance';
  const main = (
    <>
      <span className="block min-w-0 truncate font-medium" title={subjectLabel}>
        {subjectLabel}
      </span>
      <span className="block min-w-0">
        <span className="block truncate">
          <span>{action}</span>
          {context.length > 0 && (
            <span className="ml-2 text-xs text-muted-foreground">{context.join(' · ')}</span>
          )}
        </span>
        <EventFactChips chips={chips} className="mt-1" />
      </span>
    </>
  );
  return (
    <div
      className={cn(
        'grid min-w-0 items-center gap-x-3 gap-y-1 border-b border-border/60 px-4 py-2 text-sm transition-colors',
        ledger
          ? 'grid-cols-[4rem_0.75rem_minmax(0,1fr)_auto] md:grid-cols-[4rem_0.75rem_minmax(12rem,1fr)_minmax(8rem,0.6fr)_auto]'
          : 'grid-cols-[4rem_0.5rem_minmax(0,1fr)_4rem] md:grid-cols-[4rem_0.5rem_minmax(12rem,1fr)_auto_minmax(8rem,0.6fr)_4rem]',
        isNew && 'animate-in fade-in slide-in-from-top-1 duration-300',
        selected && 'bg-primary/5 shadow-[inset_3px_0_hsl(var(--primary))]',
      )}
      data-testid="event-row"
      data-selected={selected || undefined}
    >
      <span className="font-mono text-xs tabular-nums text-muted-foreground">
        <span className="block text-foreground">{clockTime(ev.ts)}</span>
        {ledger && <span className="block text-[10px]">{relTime(ev.ts, nowMs)}</span>}
      </span>
      <span
        className={cn(
          'relative h-2 w-2 rounded-full',
          TOKEN_DOT[token],
          ledger &&
            'self-stretch before:absolute before:bottom-[-0.5rem] before:left-[0.21875rem] before:top-[-0.5rem] before:w-px before:bg-border after:absolute after:left-0 after:top-1/2 after:h-2 after:w-2 after:-translate-y-1/2 after:rounded-full after:bg-inherit',
        )}
        aria-hidden
      />
      {onSelect ? (
        <button
          type="button"
          className={cn(
            'min-w-0 rounded text-left hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
            ledger && taskScoped && 'pl-3',
          )}
          aria-pressed={selected}
          aria-label={`Inspect ${action} for ${subjectLabel}`}
          onClick={onSelect}
        >
          {main}
        </button>
      ) : (
        <span className={cn('min-w-0', ledger && taskScoped && 'pl-3')}>{main}</span>
      )}
      <span
        className={cn(
          ledger
            ? 'col-start-3 row-start-2 md:col-start-5 md:row-start-auto md:justify-self-end'
            : 'col-start-3 row-start-2 md:col-start-auto md:row-auto',
        )}
      >
        {subject?.code ? (
          <OperatorCode
            code={subject.code}
            uuid={subject.id}
            label={`${subject.kind} subject`}
            className="shrink-0"
          />
        ) : (
          <OperatorCode
            code={ev.server_event_code}
            uuid={ev.id}
            label={`Server Event ${ev.seq}`}
            className="shrink-0"
          />
        )}
      </span>
      <span
        className={cn(
          'min-w-0 truncate font-mono text-[11px]',
          ledger
            ? 'col-start-3 row-start-3 md:col-start-4 md:row-start-auto'
            : 'col-start-3 row-start-3 md:col-start-auto md:row-auto',
          TOKEN_TEXT[token],
        )}
        title={ev.event_type}
      >
        {ev.event_type}
      </span>
      {!ledger && (
        <span className="col-start-4 row-start-1 text-right text-xs tabular-nums text-muted-foreground md:col-start-auto md:row-auto">
          {relTime(ev.ts, nowMs)}
        </span>
      )}
    </div>
  );
}
