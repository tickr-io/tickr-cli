// System Event log live head. Polling and the bounded arrival buffer remain
// unchanged; generated normalized evidence now drives dense rows and the side
// inspector while raw payloads stay collapsed until requested.

import { useCallback, useEffect, useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { useEventTail, useServerEvent, EVENT_BUFFER_CAP } from '@/api/hooks';
import { FILTERS, type EventFilter, matchesFilter } from '@/lib/events';
import { EventRow } from '@/components/EventRow';
import { EventInspector } from '@/components/EventInspector';
import { OperatorCode } from '@/components/OperatorCode';
import { Button } from '@/components/ui/button';
import { QueryError, EmptyState, TableLoading } from '@/components/QueryStates';
import { cn } from '@/lib/utils';
import { useRoutedInspectorFocus } from '@/lib/routedInspector';

function ServerEventInspector({
  serverEventId,
  onClose,
}: {
  serverEventId: string;
  onClose: () => void;
}) {
  const { data, isLoading, error } = useServerEvent(serverEventId);
  const closeButtonRef = useRoutedInspectorFocus(onClose);
  const externalEvent = data?.normalized.references.find(
    (reference) => reference.kind === 'ExternalEvent',
  );
  return (
    <aside
      className="fixed inset-0 z-40 overflow-y-auto bg-background p-5 md:static md:z-auto md:max-h-[calc(100vh-8rem)] md:rounded-lg md:border md:border-border md:bg-card"
      aria-label="Server Event detail"
      aria-modal="false"
      role="dialog"
    >
      <button
        ref={closeButtonRef}
        type="button"
        onClick={onClose}
        className="mb-4 rounded px-2 py-1 text-sm text-muted-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        Close detail
      </button>
      {isLoading ? (
        <TableLoading rows={5} cols={1} />
      ) : error ? (
        <QueryError error={error} />
      ) : data ? (
        <div className="space-y-5">
          <div>
            <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              Server Event
            </div>
            <OperatorCode code={data.server_event_code} uuid={data.id} label="Server Event" />
          </div>
          <dl className="grid gap-3 text-sm">
            <div>
              <dt className="text-muted-foreground">Type</dt>
              <dd>{data.event_type}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">Occurred</dt>
              <dd>{new Date(data.ts).toLocaleString()}</dd>
            </div>
          </dl>
          {externalEvent?.code && (
            <section>
              <h2 className="mb-2 text-sm font-semibold">External Event</h2>
              <div className="space-y-1">
                <OperatorCode code={externalEvent.code} uuid={externalEvent.id} label="Event" />
                <Link
                  to={`/activity/events/${externalEvent.id}`}
                  className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  Open External Event
                </Link>
              </div>
            </section>
          )}
          <details className="rounded border border-border p-3">
            <summary className="cursor-pointer text-sm font-medium">Raw evidence</summary>
            <pre className="mt-3 max-w-full overflow-auto whitespace-pre-wrap break-words text-xs">
              {JSON.stringify(data.payload, null, 2)}
            </pre>
          </details>
        </div>
      ) : null}
    </aside>
  );
}

export function EventsPage() {
  const { serverEventId } = useParams<{ serverEventId?: string }>();
  const navigate = useNavigate();
  const [paused, setPaused] = useState(false);
  const [filter, setFilter] = useState<EventFilter>('All');
  const [selectedSeq, setSelectedSeq] = useState<number | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const { events, newSeqs, isLoading, error } = useEventTail(!paused);
  const closeServerEvent = useCallback(() => navigate('/events'), [navigate]);

  // Tick relative ages once a second — a pure client tick, not a poll.
  useEffect(() => {
    const id = setInterval(() => setNowMs(Date.now()), 1_000);
    return () => clearInterval(id);
  }, []);

  const shown = events.filter((e) => matchesFilter(e.event_type, filter));
  const selectedEvent = events.find((event) => event.seq === selectedSeq) ?? null;

  return (
    <div className={cn('grid gap-5', serverEventId && 'md:grid-cols-[minmax(0,1fr)_26rem]')}>
      <main className={cn('min-w-0 space-y-6', serverEventId && 'hidden md:block')}>
      <div>
        <h1 className="text-2xl font-semibold tracking-tight">Event log</h1>
        <p className="text-sm text-muted-foreground">
          Tenant-visible Server Event chronology across Workflows, newest occurrence first.
        </p>
      </div>

      <div className="rounded-lg border border-border bg-card">
        <div className="flex flex-wrap items-center gap-3 border-b border-border px-4 py-2.5">
          <span
            className={cn(
              'flex items-center gap-2 text-xs',
              paused ? 'text-muted-foreground' : 'text-success',
            )}
          >
            <span
              className={cn(
                'h-2 w-2 rounded-full',
                paused ? 'bg-muted-foreground' : 'animate-pulse bg-success',
              )}
            />
            {paused ? 'Paused' : 'Live'} · polling /api/events every 5s
          </span>
          <div className="ml-auto flex items-center gap-1">
            {FILTERS.map((f) => (
              <button
                key={f}
                onClick={() => setFilter(f)}
                className={cn(
                  'rounded px-2.5 py-1 text-xs transition-colors',
                  filter === f
                    ? 'bg-secondary font-medium text-secondary-foreground'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                {f}
              </button>
            ))}
          </div>
          <Button variant="outline" size="sm" onClick={() => setPaused((p) => !p)}>
            {paused ? 'Resume' : 'Pause'}
          </Button>
        </div>

        {error && events.length === 0 ? (
          <div className="p-6">
            <QueryError error={error} />
          </div>
        ) : isLoading ? (
          <div className="p-4">
            <TableLoading rows={8} cols={5} />
          </div>
        ) : shown.length === 0 ? (
          <div className="py-10">
            <EmptyState
              title={events.length === 0 ? 'No events yet' : 'No events match'}
              description={
                events.length === 0
                  ? 'Events appear here as workflows run.'
                  : 'Try a different filter.'
              }
            />
          </div>
        ) : (
          <div className="max-h-[65vh] overflow-y-auto" data-testid="event-stream">
            {shown.map((ev) => (
              <EventRow
                key={ev.seq}
                ev={ev}
                nowMs={nowMs}
                isNew={newSeqs.has(ev.seq)}
                selected={selectedSeq === ev.seq}
                onSelect={() => setSelectedSeq(ev.seq)}
              />
            ))}
          </div>
        )}

        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border px-4 py-2 text-xs text-muted-foreground">
          <span>
            Showing {shown.length} of {events.length} buffered (cap {EVENT_BUFFER_CAP})
          </span>
          <span>
            Events arrive within ~10–17s of occurring (5s archive sweep + 2s stability watermark +
            5s pull + 5s poll) · history is durable
          </span>
        </div>
      </div>
      </main>
      <EventInspector
        event={selectedEvent}
        onOpenChange={(open) => {
          if (!open) setSelectedSeq(null);
        }}
      />
      {serverEventId && (
        <ServerEventInspector serverEventId={serverEventId} onClose={closeServerEvent} />
      )}
    </div>
  );
}
