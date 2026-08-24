// Workflow-instance and Task-instance Event tabs consume the same retained,
// cursor-paged response and normalized inspector as the global Event log. Their
// exact route UUID supplies the server-side scope; rows are never filtered here.

import { useEffect, useState } from 'react';
import { useInstanceEventTail, useTaskEventTail, EVENT_BUFFER_CAP } from '@/api/hooks';
import type { EventTail } from '@/api/hooks';
import { EventRow } from '@/components/EventRow';
import { EventInspector } from '@/components/EventInspector';
import { Button } from '@/components/ui/button';
import { QueryError, EmptyState, TableLoading } from '@/components/QueryStates';

/** Presentational retained history shared by both exact instance scopes. */
function EventStream({ tail, emptyHint }: { tail: EventTail; emptyHint: string }) {
  const {
    events,
    newSeqs,
    isLoading,
    isFetching,
    error,
    matchingCount,
    pageStart,
    olderCursor,
    newerCursor,
    atLiveHead,
    loadOlder,
    loadNewer,
    returnToLive,
  } = tail;
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [selectedSeq, setSelectedSeq] = useState<number | null>(null);
  const selectedEvent = events.find((event) => event.seq === selectedSeq) ?? null;
  const rangeEnd = pageStart === 0 ? 0 : pageStart + events.length - 1;

  useEffect(() => {
    const id = setInterval(() => setNowMs(Date.now()), 1_000);
    return () => clearInterval(id);
  }, []);

  if (error && events.length === 0) {
    return (
      <div className="p-6">
        <QueryError error={error} />
      </div>
    );
  }
  if (isLoading && events.length === 0) {
    return (
      <div className="p-4">
        <TableLoading rows={6} cols={4} />
      </div>
    );
  }
  if (events.length === 0) {
    return (
      <div className="py-10">
        <EmptyState title="No events yet" description={emptyHint} />
      </div>
    );
  }

  return (
    <>
      <section className="min-w-0 overflow-hidden rounded-lg border border-border bg-card" aria-label="Instance Event history">
        <div
          className="max-h-[60vh] overflow-y-auto focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
          data-testid="event-stream"
          tabIndex={0}
          aria-label="Loaded instance Event history rows"
        >
          {events.map((event) => (
            <EventRow
              key={event.seq}
              ev={event}
              nowMs={nowMs}
              isNew={newSeqs.has(event.seq)}
              selected={selectedSeq === event.seq}
              onSelect={() => setSelectedSeq(event.seq)}
            />
          ))}
        </div>
        {error && (
          <div className="border-t border-destructive/30 bg-destructive/5 px-4 py-2 text-xs text-destructive" role="alert">
            History request failed. The visible snapshot is preserved. {error.message}
          </div>
        )}
        <div className="flex flex-col gap-3 border-t border-border px-4 py-3 text-xs text-muted-foreground sm:flex-row sm:items-center sm:justify-between">
          <span className="tabular-nums" aria-live="polite">
            {pageStart.toLocaleString()}–{rangeEnd.toLocaleString()} of{' '}
            {matchingCount.toLocaleString()} matching Events
          </span>
          <div className="flex flex-wrap items-center gap-2">
            {isFetching && <span role="status">Loading history…</span>}
            {!atLiveHead && (
              <Button variant="default" size="sm" onClick={returnToLive} disabled={isFetching}>
                Return to live
              </Button>
            )}
            <Button
              variant="outline"
              size="sm"
              onClick={loadNewer}
              disabled={!newerCursor || isFetching}
            >
              Newer
            </Button>
            <Button
              variant="outline"
              size="sm"
              onClick={loadOlder}
              disabled={!olderCursor || isFetching}
            >
              Older
            </Button>
          </div>
        </div>
        <div className="border-t border-border px-4 py-2 text-xs text-muted-foreground">
          Exact instance scope · fixed {EVENT_BUFFER_CAP}-row retained-history pages
          {atLiveHead && ' · polling every 5s while open'}
        </div>
      </section>
      <EventInspector
        event={selectedEvent}
        onOpenChange={(open) => {
          if (!open) setSelectedSeq(null);
        }}
      />
    </>
  );
}

/** Workflow-instance page Events tab. */
export function InstanceEventsTab({
  instanceId,
  active,
}: {
  instanceId: string | undefined;
  active: boolean;
}) {
  const tail = useInstanceEventTail(instanceId, active);
  return (
    <EventStream
      tail={tail}
      emptyHint="Orchestration events for this instance appear here as it runs."
    />
  );
}

/** Task-instance page Events tab. */
export function TaskEventsTab({
  instanceId,
  taskId,
  active,
}: {
  instanceId: string | undefined;
  taskId: string | undefined;
  active: boolean;
}) {
  const tail = useTaskEventTail(instanceId, taskId, active);
  return <EventStream tail={tail} emptyHint="Events for this task appear here as it runs." />;
}
