// The shared facts-first Event row renderer. It consumes generated normalized
// subjects, references, and facts; raw payload interpretation stays out of
// React and remains available in the evidence inspector.

import type { Event as ApiEvent } from '@/api/client';
import { OperatorCode } from '@/components/OperatorCode';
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
}: {
  ev: ApiEvent;
  nowMs: number;
  isNew: boolean;
  selected?: boolean;
  onSelect?: () => void;
}) {
  const token = eventToken(ev.event_type, ev.normalized.facts);
  const { action, subject, context } = describeEvent(ev);
  const subjectLabel = subject ? entityDisplay(subject) : ev.server_event_code;
  const main = (
    <>
      <span className="block min-w-0 truncate font-medium" title={subjectLabel}>
        {subjectLabel}
      </span>
      <span className="block min-w-0 truncate">
        <span>{action}</span>
        {context.length > 0 && (
          <span className="ml-2 text-xs text-muted-foreground">{context.join(' · ')}</span>
        )}
      </span>
    </>
  );
  return (
    <div
      className={cn(
        'grid min-w-0 grid-cols-[4rem_0.5rem_minmax(0,1fr)_4rem] items-center gap-x-3 gap-y-1 border-b border-border/60 px-4 py-2 text-sm transition-colors md:grid-cols-[4rem_0.5rem_minmax(12rem,1fr)_auto_minmax(8rem,0.6fr)_4rem]',
        isNew && 'animate-in fade-in slide-in-from-top-1 duration-300',
        selected && 'bg-accent/60',
      )}
      data-testid="event-row"
      data-selected={selected || undefined}
    >
      <span className="font-mono text-xs tabular-nums text-muted-foreground">
        {clockTime(ev.ts)}
      </span>
      <span className={cn('h-2 w-2 rounded-full', TOKEN_DOT[token])} aria-hidden />
      {onSelect ? (
        <button
          type="button"
          className="min-w-0 rounded text-left hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          aria-pressed={selected}
          aria-label={`Inspect ${action} for ${subjectLabel}`}
          onClick={onSelect}
        >
          {main}
        </button>
      ) : (
        <span className="min-w-0">{main}</span>
      )}
      <span className="col-start-3 row-start-2 md:col-start-auto md:row-auto">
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
          'col-start-3 row-start-3 min-w-0 truncate font-mono text-[11px] md:col-start-auto md:row-auto',
          TOKEN_TEXT[token],
        )}
        title={ev.event_type}
      >
        {ev.event_type}
      </span>
      <span className="col-start-4 row-start-1 text-right text-xs tabular-nums text-muted-foreground md:col-start-auto md:row-auto">
        {relTime(ev.ts, nowMs)}
      </span>
    </div>
  );
}
