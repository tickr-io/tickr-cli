// Complete retained Tenant Event history. Structured controls always query the
// server before its fixed 200-row limit; only the explicitly local Find field
// narrows the page already in memory.

import { Fragment, useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { useEventTail, useServerEvent, EVENT_BUFFER_CAP } from '@/api/hooks';
import type {
  Event,
  EventAttention,
  EventCategory,
  EventHistoryQuery,
  EventType,
} from '@/api/client';
import { EVENT_CAT } from '@/lib/events';
import { EventRow } from '@/components/EventRow';
import { EventInspector } from '@/components/EventInspector';
import { OperatorCode } from '@/components/OperatorCode';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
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

const CATEGORY_OPTIONS = ['Workflow', 'Task', 'Gate'] satisfies readonly EventCategory[];
const ATTENTION_OPTIONS = [
  'Success',
  'Failure',
  'Cancellation',
  'Waiting',
] satisfies readonly EventAttention[];
const EVENT_TYPE_OPTIONS = Object.keys(EVENT_CAT).sort() as EventType[];
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function toggleValue<T>(values: readonly T[], value: T): T[] {
  return values.includes(value) ? values.filter((item) => item !== value) : [...values, value];
}

function toRfc3339(value: string): string | undefined {
  return value ? new Date(value).toISOString() : undefined;
}

function matchesLocalFind(event: Event, needle: string): boolean {
  if (!needle) return true;
  const namesAndCodes = [
    event.server_event_code,
    event.normalized.subject?.name,
    event.normalized.subject?.code,
    ...event.normalized.references.flatMap((reference) => [reference.name, reference.code]),
  ];
  return namesAndCodes.some((value) => value?.toLocaleLowerCase().includes(needle));
}

function eventMinuteLabel(timestamp: string): string {
  return new Date(timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

export function EventsPage() {
  const { serverEventId } = useParams<{ serverEventId?: string }>();
  const navigate = useNavigate();
  const [paused, setPaused] = useState(false);
  const [categories, setCategories] = useState<EventCategory[]>([]);
  const [attention, setAttention] = useState<EventAttention[]>([]);
  const [eventType, setEventType] = useState<EventType | ''>('');
  const [occurredAfter, setOccurredAfter] = useState('');
  const [occurredBefore, setOccurredBefore] = useState('');
  const [workflowDraft, setWorkflowDraft] = useState('');
  const [workflowId, setWorkflowId] = useState('');
  const [localFind, setLocalFind] = useState('');
  const [selectedSeq, setSelectedSeq] = useState<number | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const closeServerEvent = useCallback(() => navigate('/events'), [navigate]);

  const filters = useMemo<EventHistoryQuery>(
    () => ({
      ...(occurredAfter ? { occurred_after: toRfc3339(occurredAfter) } : {}),
      ...(occurredBefore ? { occurred_before: toRfc3339(occurredBefore) } : {}),
      ...(categories.length > 0 ? { category: categories } : {}),
      ...(attention.length > 0 ? { attention } : {}),
      ...(eventType ? { event_type: [eventType] } : {}),
      ...(workflowId ? { workflow_id: workflowId } : {}),
    }),
    [attention, categories, eventType, occurredAfter, occurredBefore, workflowId],
  );
  const filterKey = JSON.stringify(filters);
  const tail = useEventTail(!paused, filters);
  const {
    events,
    newSeqs,
    isLoading,
    isFetching,
    error,
    matchingCount,
    snapshotHighWater,
    pageStart,
    olderCursor,
    newerCursor,
    atLiveHead,
    loadOlder,
    loadNewer,
    returnToLive,
  } = tail;

  useEffect(() => {
    const id = setInterval(() => setNowMs(Date.now()), 1_000);
    return () => clearInterval(id);
  }, []);

  useEffect(() => {
    setSelectedSeq(null);
  }, [filterKey]);

  const normalizedFind = localFind.trim().toLocaleLowerCase();
  const shown = useMemo(
    () => events.filter((event) => matchesLocalFind(event, normalizedFind)),
    [events, normalizedFind],
  );
  const selectedEvent = events.find((event) => event.seq === selectedSeq) ?? null;
  const activeFilterCount =
    categories.length +
    attention.length +
    Number(Boolean(eventType)) +
    Number(Boolean(occurredAfter)) +
    Number(Boolean(occurredBefore)) +
    Number(Boolean(workflowId));
  const workflowInvalid = workflowDraft.length > 0 && !UUID_RE.test(workflowDraft);
  const rangeEnd = pageStart === 0 ? 0 : pageStart + events.length - 1;

  const clearFilters = () => {
    setCategories([]);
    setAttention([]);
    setEventType('');
    setOccurredAfter('');
    setOccurredBefore('');
    setWorkflowDraft('');
    setWorkflowId('');
  };

  const goLive = () => {
    setPaused(false);
    returnToLive();
  };

  return (
    <div className={cn('grid gap-5', serverEventId && 'md:grid-cols-[minmax(0,1fr)_26rem]')}>
      <main className={cn('min-w-0 space-y-6', serverEventId && 'hidden md:block')}>
      <div>
        <h1 className="text-2xl font-semibold tracking-tight">Event log</h1>
        <p className="text-sm text-muted-foreground">
          Complete retained Server Event chronology for this Tenant, newest matching Event first.
        </p>
      </div>

      <section className="min-w-0 overflow-hidden rounded-lg border border-border bg-card" aria-label="Event history">
        <div className="flex flex-wrap items-center gap-3 border-b border-border px-4 py-2.5">
          <span
            className={cn(
              'flex items-center gap-2 text-xs font-medium',
              isLoading || paused
                ? 'text-muted-foreground'
                : error && events.length === 0
                  ? 'text-destructive'
                  : atLiveHead
                    ? 'text-success'
                    : 'text-info',
            )}
            aria-live="polite"
          >
            <span
              className={cn(
                'h-2 w-2 rounded-full',
                isLoading || paused
                  ? 'bg-muted-foreground'
                  : error && events.length === 0
                    ? 'bg-destructive'
                    : atLiveHead
                      ? 'animate-pulse bg-success'
                      : 'bg-info',
              )}
              aria-hidden
            />
            {isLoading
              ? 'Loading live head'
              : error && events.length === 0
                ? 'History unavailable'
                : paused
                  ? 'Paused snapshot'
                  : atLiveHead
                    ? 'Live head · polling every 5s'
                    : 'Historical snapshot'}
          </span>
          {!isLoading && !(error && events.length === 0) && (
            <span className="font-mono text-xs tabular-nums text-muted-foreground">
              high-water {snapshotHighWater}
            </span>
          )}
          <div className="ml-auto flex flex-wrap items-center gap-2">
            {!isLoading && (paused || !atLiveHead) && (
              <Button variant="default" size="sm" onClick={goLive} disabled={isFetching}>
                Return to live
              </Button>
            )}
            <Button
              variant="outline"
              size="sm"
              onClick={() => setPaused((current) => !current)}
              aria-label={paused ? 'Resume updates for this snapshot' : 'Pause Event updates'}
            >
              {paused ? 'Resume' : 'Pause'}
            </Button>
          </div>
        </div>

        <div className="grid min-w-0 gap-3 border-b border-border bg-muted/15 p-4 lg:grid-cols-[minmax(15rem,1fr)_auto] lg:items-end">
          <label className="min-w-0 space-y-1 text-xs font-medium text-muted-foreground">
            <span>
              Find on this page
              <span className="ml-1 font-normal">— local to {events.length} loaded rows</span>
            </span>
            <Input
              type="search"
              aria-label="Find on this page"
              value={localFind}
              onChange={(event) => setLocalFind(event.target.value)}
              placeholder="Name, action, Event type, or typed code"
            />
          </label>
          <div className="flex min-w-0 flex-wrap items-center gap-2" aria-label="Quick Event filters">
            <button
              type="button"
              aria-pressed={attention.includes('Failure')}
              onClick={() => setAttention((current) => toggleValue(current, 'Failure'))}
              className={cn(
                'rounded-full border px-2.5 py-1 text-xs focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                attention.includes('Failure')
                  ? 'border-destructive/60 bg-destructive/10 text-destructive'
                  : 'border-border bg-background text-muted-foreground',
              )}
            >
              Failures only
            </button>
            <button
              type="button"
              aria-pressed={attention.includes('Waiting')}
              onClick={() => setAttention((current) => toggleValue(current, 'Waiting'))}
              className={cn(
                'rounded-full border px-2.5 py-1 text-xs focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                attention.includes('Waiting')
                  ? 'border-warning/60 bg-warning/10 text-warning'
                  : 'border-border bg-background text-muted-foreground',
              )}
            >
              Waiting only
            </button>
            <Button type="button" variant="ghost" size="sm" onClick={clearFilters} disabled={activeFilterCount === 0}>
              Clear filters{activeFilterCount > 0 ? ` · ${activeFilterCount} active` : ''}
            </Button>
          </div>
        </div>

        <details>
          <summary className="cursor-pointer border-b border-border px-4 py-3 text-sm font-medium hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring">
            All server filters{activeFilterCount > 0 ? ` · ${activeFilterCount} active` : ''}
          </summary>

        <div className="space-y-4 border-b border-border bg-muted/20 p-4">
          <div className="grid min-w-0 gap-4 lg:grid-cols-3">
            <div className="min-w-0 space-y-3 lg:col-span-2">
              <fieldset className="min-w-0">
                <legend className="mb-1.5 text-xs font-medium text-foreground">Category</legend>
                <div className="flex flex-wrap gap-1.5">
                  {CATEGORY_OPTIONS.map((category) => (
                    <button
                      key={category}
                      type="button"
                      aria-pressed={categories.includes(category)}
                      onClick={() => setCategories((current) => toggleValue(current, category))}
                      className={cn(
                        'rounded-md border px-2.5 py-1 text-xs transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                        categories.includes(category)
                          ? 'border-primary bg-primary/10 font-medium text-primary'
                          : 'border-border bg-background text-muted-foreground hover:text-foreground',
                      )}
                    >
                      {category}
                    </button>
                  ))}
                </div>
              </fieldset>

              <fieldset className="min-w-0">
                <legend className="mb-1.5 text-xs font-medium text-foreground">Attention</legend>
                <div className="flex flex-wrap gap-1.5">
                  {ATTENTION_OPTIONS.map((value) => (
                    <button
                      key={value}
                      type="button"
                      aria-pressed={attention.includes(value)}
                      onClick={() => setAttention((current) => toggleValue(current, value))}
                      className={cn(
                        'rounded-md border px-2.5 py-1 text-xs transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                        attention.includes(value)
                          ? 'border-primary bg-primary/10 font-medium text-primary'
                          : 'border-border bg-background text-muted-foreground hover:text-foreground',
                      )}
                    >
                      {value}
                    </button>
                  ))}
                </div>
              </fieldset>
            </div>

            <div className="grid min-w-0 gap-3 sm:grid-cols-2 lg:grid-cols-1">
              <label className="min-w-0 space-y-1 text-xs font-medium">
                <span>Exact Event type</span>
                <select
                  value={eventType}
                  onChange={(event) => setEventType(event.target.value as EventType | '')}
                  className="flex h-10 w-full min-w-0 rounded-md border border-input bg-background px-3 py-2 text-sm font-normal ring-offset-background focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2"
                >
                  <option value="">All Event types</option>
                  {EVENT_TYPE_OPTIONS.map((value) => (
                    <option key={value} value={value}>
                      {value}
                    </option>
                  ))}
                </select>
              </label>

            </div>
          </div>

          <div className="grid min-w-0 gap-3 sm:grid-cols-2 xl:grid-cols-6 xl:items-end">
            <label className="min-w-0 space-y-1 text-xs font-medium xl:col-span-1">
              <span>Occurred after</span>
              <Input
                type="datetime-local"
                value={occurredAfter}
                onChange={(event) => setOccurredAfter(event.target.value)}
              />
            </label>
            <label className="min-w-0 space-y-1 text-xs font-medium xl:col-span-1">
              <span>Occurred before</span>
              <Input
                type="datetime-local"
                value={occurredBefore}
                onChange={(event) => setOccurredBefore(event.target.value)}
              />
            </label>
            <form
              className="min-w-0 space-y-1 xl:col-span-3"
              onSubmit={(event) => {
                event.preventDefault();
                if (!workflowInvalid) setWorkflowId(workflowDraft);
              }}
            >
              <label htmlFor="event-workflow-id" className="text-xs font-medium">
                Workflow UUID
              </label>
              <div className="flex min-w-0 gap-2">
                <Input
                  id="event-workflow-id"
                  value={workflowDraft}
                  onChange={(event) => setWorkflowDraft(event.target.value.trim())}
                  aria-invalid={workflowInvalid}
                  aria-describedby={workflowInvalid ? 'workflow-id-error' : undefined}
                  placeholder="00000000-0000-0000-0000-000000000000"
                  className="min-w-0 font-mono text-xs"
                />
                <Button type="submit" variant="outline" disabled={workflowInvalid || workflowDraft === workflowId}>
                  Apply
                </Button>
              </div>
              {workflowInvalid && (
                <span id="workflow-id-error" className="block text-xs font-normal text-destructive">
                  Enter a complete UUID before applying.
                </span>
              )}
            </form>
          </div>
        </div>
        </details>

        <div className={cn('grid min-w-0', selectedEvent && 'md:grid-cols-[minmax(0,1fr)_25rem]')}>
          <div className="min-w-0">
            {error && events.length === 0 ? (
              <div className="p-6">
                <QueryError error={error} />
              </div>
            ) : isLoading && events.length === 0 ? (
              <div className="p-4">
                <TableLoading rows={8} cols={5} />
              </div>
            ) : events.length === 0 ? (
              <div className="py-10">
                <EmptyState
                  title={activeFilterCount > 0 ? 'No matching events' : 'No events yet'}
                  description={
                    activeFilterCount > 0
                      ? 'No retained Event matches every active complete-history filter.'
                      : 'Events appear here as workflows run.'
                  }
                />
              </div>
            ) : shown.length === 0 ? (
              <div className="py-10">
                <EmptyState
                  title="No loaded row matches"
                  description="Clear or change Find on this page. Complete-history filters are unchanged."
                />
              </div>
            ) : (
              <>
                <div className="hidden grid-cols-[4rem_0.75rem_minmax(12rem,1fr)_minmax(8rem,0.6fr)_auto] gap-x-3 border-b border-border px-4 py-2 font-mono text-[10px] font-semibold uppercase tracking-wider text-muted-foreground md:grid">
                  <span>Time</span><span aria-hidden /><span>What changed</span><span>Raw type</span><span>Identity</span>
                </div>
                <div
                  className="max-h-[65vh] overflow-y-auto focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                  data-testid="event-stream"
                  tabIndex={0}
                  aria-label="Loaded Event history rows"
                >
                  {shown.map((event, index) => {
                    const minute = eventMinuteLabel(event.ts);
                    const previousMinute = index > 0 ? eventMinuteLabel(shown[index - 1].ts) : null;
                    return (
                      <Fragment key={event.seq}>
                        {minute !== previousMinute && (
                          <div
                            className="flex items-center gap-3 border-b border-border bg-muted/30 px-4 py-1.5 font-mono text-[11px] text-muted-foreground"
                            data-testid="event-time-band"
                          >
                            <time dateTime={event.ts}>{minute}</time>
                            <span className="h-px flex-1 bg-border" aria-hidden />
                          </div>
                        )}
                        <EventRow
                          ev={event}
                          nowMs={nowMs}
                          isNew={newSeqs.has(event.seq)}
                          selected={selectedSeq === event.seq}
                          onSelect={() => setSelectedSeq(event.seq)}
                          variant="ledger"
                        />
                      </Fragment>
                    );
                  })}
                </div>
              </>
            )}

            {error && events.length > 0 && (
              <div className="border-t border-destructive/30 bg-destructive/5 px-4 py-2 text-xs text-destructive" role="alert">
                History request failed. The visible snapshot is preserved. {error.message}
              </div>
            )}

            <div className="flex flex-col gap-3 border-t border-border px-4 py-3 text-xs text-muted-foreground sm:flex-row sm:items-center sm:justify-between">
              <div aria-live="polite" className="tabular-nums">
                {matchingCount === 0
                  ? '0 matching Events'
                  : `${pageStart.toLocaleString()}–${rangeEnd.toLocaleString()} of ${matchingCount.toLocaleString()} matching Events`}
                {normalizedFind && ` · ${shown.length} visible on this page`}
              </div>
              <div className="flex flex-wrap items-center gap-2">
                {isFetching && <span role="status">Loading history…</span>}
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={loadNewer}
                  disabled={!newerCursor || isFetching}
                >
                  Newer
                </Button>
                <Button
                  type="button"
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
              Fixed {EVENT_BUFFER_CAP}-row pages · structured filters cover all retained history · Find on this page is local
            </div>
          </div>
          <EventInspector
            event={selectedEvent}
            mode="inline"
            onOpenChange={(open) => {
              if (!open) setSelectedSeq(null);
            }}
          />
        </div>
      </section>
      </main>

      {serverEventId && (
        <ServerEventInspector serverEventId={serverEventId} onClose={closeServerEvent} />
      )}
    </div>
  );
}
