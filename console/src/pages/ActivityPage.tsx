import { useCallback, useEffect, useState } from 'react';
import { Link, useLocation, useNavigate, useParams } from 'react-router-dom';
import {
  useActivityEvent,
  useActivityEvents,
  useActivitySignal,
  useActivitySignals,
} from '@/api/hooks';
import type { ActivityEvent, ActivitySignal } from '@/api/client';
import { OperatorCode } from '@/components/OperatorCode';
import { EmptyState, QueryError, TableLoading } from '@/components/QueryStates';
import { cn } from '@/lib/utils';
import { useRoutedInspectorFocus } from '@/lib/routedInspector';

const ACTIVITY_TAB_STORAGE_KEY = 'tickr.activity.tab';


function StateLabel({ state, result }: { state: string; result?: string | null }) {
  return (
    <span className="rounded-full border border-border bg-muted/40 px-2 py-0.5 text-xs">
      {result ?? state}
    </span>
  );
}

function duplicateCodes(rows: Array<{ event_code?: string | null; signal_code?: string | null }>) {
  const counts = new Map<string, number>();
  for (const row of rows) {
    const code = row.event_code ?? row.signal_code;
    if (code) counts.set(code, (counts.get(code) ?? 0) + 1);
  }
  return counts;
}

function EventRows({ rows }: { rows: ActivityEvent[] }) {
  const collisions = duplicateCodes(rows);
  return (
    <div className="divide-y divide-border" role="list" aria-label="External Events">
      {rows.map((row) => (
        <div
          key={row.event_id}
          className="grid gap-2 px-4 py-3 sm:grid-cols-[minmax(11rem,1fr)_minmax(9rem,1fr)_auto]"
          role="listitem"
        >
          <div className="min-w-0">
            <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              HTTP Trigger
            </div>
            <OperatorCode code={row.event_code} uuid={row.event_id} label="Event" />
            {(collisions.get(row.event_code) ?? 0) > 1 && (
              <div className="break-all font-mono text-[11px] text-muted-foreground">
                Duplicate code · {row.event_id}
              </div>
            )}
          </div>
          <div className="min-w-0 text-sm">
            <Link
              to={`/activity/events/${row.event_id}`}
              aria-label={`Open Event ${row.event_code} detail`}
              className="block truncate rounded font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              {row.trigger_name || 'Unnamed Trigger'}
            </Link>
            <time className="text-xs text-muted-foreground" dateTime={row.received_at}>
              {new Date(row.received_at).toLocaleString()}
            </time>
          </div>
          <StateLabel state={row.state} result={row.result} />
        </div>
      ))}
    </div>
  );
}

function SignalRows({ rows }: { rows: ActivitySignal[] }) {
  const collisions = duplicateCodes(rows);
  return (
    <div className="divide-y divide-border" role="list" aria-label="Signals">
      {rows.map((row) => (
        <div
          key={row.signal_id}
          className="grid gap-2 px-4 py-3 sm:grid-cols-[minmax(11rem,1fr)_minmax(9rem,1fr)_auto]"
          role="listitem"
        >
          <div className="min-w-0">
            <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              Trigger Signal
            </div>
            <OperatorCode code={row.signal_code} uuid={row.signal_id} label="Signal" />
            <Link
              to={`/activity/signals/${row.signal_id}`}
              aria-label={`Open Signal ${row.signal_code} detail`}
              className="mt-1 block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Open Signal detail
            </Link>
            {(collisions.get(row.signal_code) ?? 0) > 1 && (
              <div className="break-all font-mono text-[11px] text-muted-foreground">
                Duplicate code · {row.signal_id}
              </div>
            )}
          </div>
          <div className="min-w-0 text-sm">
            {row.event_id && row.event_code ? (
              <div className="space-y-1">
                <OperatorCode code={row.event_code} uuid={row.event_id} label="Event" />
                <Link
                  to={`/activity/events/${row.event_id}`}
                  className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  Open Event detail
                </Link>
              </div>
            ) : (
              <span className="text-muted-foreground">Event relation unavailable</span>
            )}
          </div>
          <StateLabel state={row.state} result={row.result} />
        </div>
      ))}
    </div>
  );
}

function EventInspector({ eventId, onClose }: { eventId: string; onClose: () => void }) {
  const { data, isLoading, error } = useActivityEvent(eventId);
  const closeButtonRef = useRoutedInspectorFocus(onClose);
  return (
    <aside
      className="fixed inset-0 z-40 overflow-y-auto bg-background p-5 md:static md:z-auto md:max-h-[calc(100vh-8rem)] md:rounded-lg md:border md:border-border md:bg-card"
      aria-label="External Event detail"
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
              HTTP Trigger Event
            </div>
            <OperatorCode code={data.event.event_code} uuid={data.event.event_id} label="Event" />
          </div>
          <dl className="grid gap-3 text-sm">
            <div>
              <dt className="text-muted-foreground">State</dt>
              <dd>{data.event.result ?? data.event.state}</dd>
            </div>
            {data.event.rejection_reason && (
              <div>
                <dt className="text-muted-foreground">Rejection</dt>
                <dd>{data.event.rejection_reason}</dd>
              </div>
            )}
            <div>
              <dt className="text-muted-foreground">Received</dt>
              <dd>{new Date(data.event.received_at).toLocaleString()}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">Payload</dt>
              <dd>
                Unavailable after processing. Declared captures are retained separately and are not
                the raw HTTP payload.
              </dd>
            </div>
          </dl>
          <section>
            <h2 className="mb-2 text-sm font-semibold">Trigger Signal</h2>
            {data.signals.length === 0 ? (
              <p className="text-sm text-muted-foreground">No Signal relation is recorded.</p>
            ) : (
              <div className="space-y-2">
                {data.signals.map((signal) => (
                  <div
                    key={signal.signal_id}
                    className="rounded border border-border p-3"
                  >
                    <OperatorCode
                      code={signal.signal_code}
                      uuid={signal.signal_id}
                      label="Signal"
                    />
                    <Link
                      to={`/activity/signals/${signal.signal_id}`}
                      className="mt-1 block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      Open Signal detail
                    </Link>
                    <div className="mt-1 text-xs text-muted-foreground">
                      {signal.result ?? signal.state}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </section>
        </div>
      ) : null}
    </aside>
  );
}

function SignalInspector({ signalId, onClose }: { signalId: string; onClose: () => void }) {
  const { data, isLoading, error } = useActivitySignal(signalId);
  const closeButtonRef = useRoutedInspectorFocus(onClose);
  return (
    <aside
      className="fixed inset-0 z-40 overflow-y-auto bg-background p-5 md:static md:z-auto md:max-h-[calc(100vh-8rem)] md:rounded-lg md:border md:border-border md:bg-card"
      aria-label="Signal detail"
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
              Trigger Signal
            </div>
            <OperatorCode
              code={data.signal.signal_code}
              uuid={data.signal.signal_id}
              label="Signal"
            />
            <div className="mt-2">
              <StateLabel state={data.signal.state} result={data.signal.result} />
            </div>
          </div>
          <section>
            <h2 className="mb-2 text-sm font-semibold">External Event</h2>
            {data.signal.event_id && data.signal.event_code ? (
              <div className="space-y-1">
                <OperatorCode
                  code={data.signal.event_code}
                  uuid={data.signal.event_id}
                  label="Event"
                />
                <Link
                  to={`/activity/events/${data.signal.event_id}`}
                  className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  Open Event detail
                </Link>
              </div>
            ) : (
              <p className="text-sm text-muted-foreground">Event relation unavailable.</p>
            )}
          </section>
          <section>
            <h2 className="mb-2 text-sm font-semibold">Effects</h2>
            {data.effects.length === 0 ? (
              <p className="text-sm text-muted-foreground">
                No effect relation is recorded yet. The Signal may still be processing.
              </p>
            ) : (
              <div className="space-y-3">
                {data.effects.map((effect) => (
                  <div
                    key={effect.workflow_instance_id}
                    className="space-y-2 rounded border border-border p-3"
                  >
                    <div className="space-y-1">
                      <OperatorCode
                        code={effect.workflow_instance_code}
                        uuid={effect.workflow_instance_id}
                        label="Workflow instance"
                      />
                      {effect.workflow_id && (
                        <Link
                          to={`/workflows/${effect.workflow_id}/instances/${effect.workflow_instance_id}`}
                          className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          Open Workflow instance
                        </Link>
                      )}
                    </div>
                    {effect.server_event_id && effect.server_event_code && (
                      <div className="space-y-1">
                        <OperatorCode
                          code={effect.server_event_code}
                          uuid={effect.server_event_id}
                          label="Server Event"
                        />
                        <Link
                          to={`/events/${effect.server_event_id}`}
                          className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          Open Server Event
                        </Link>
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}
          </section>
        </div>
      ) : null}
    </aside>
  );
}

export function ActivityPage() {
  const { eventId, signalId } = useParams<{ eventId?: string; signalId?: string }>();
  const navigate = useNavigate();
  const location = useLocation();
  const signalsTab = location.pathname.startsWith('/activity/signals');
  const [eventCursors, setEventCursors] = useState<Array<string | undefined>>([undefined]);
  const [signalCursors, setSignalCursors] = useState<Array<string | undefined>>([undefined]);
  const eventCursor = eventCursors[eventCursors.length - 1];
  const signalCursor = signalCursors[signalCursors.length - 1];
  const events = useActivityEvents(eventCursor, { enabled: !signalsTab });
  const signals = useActivitySignals(signalCursor, { enabled: signalsTab });
  const detailOpen = !!eventId || !!signalId;
  const page = signalsTab ? signals.data : events.data;
  const loading = signalsTab ? signals.isLoading : events.isLoading;
  const error = signalsTab ? signals.error : events.error;
  const cursorDepth = signalsTab ? signalCursors.length : eventCursors.length;
  const closeEvent = useCallback(() => navigate('/activity/events'), [navigate]);
  const closeSignal = useCallback(() => navigate('/activity/signals'), [navigate]);

  useEffect(() => {
    sessionStorage.setItem(ACTIVITY_TAB_STORAGE_KEY, signalsTab ? 'signals' : 'events');
  }, [signalsTab]);

  const showOlder = () => {
    if (!page?.next_cursor) return;
    if (signalsTab) {
      setSignalCursors((current) => [...current, page.next_cursor ?? undefined]);
    } else {
      setEventCursors((current) => [...current, page.next_cursor ?? undefined]);
    }
  };

  const showNewer = () => {
    if (signalsTab) {
      setSignalCursors((current) => current.slice(0, -1));
    } else {
      setEventCursors((current) => current.slice(0, -1));
    }
  };

  return (
    <div className={cn('grid gap-5', detailOpen && 'md:grid-cols-[minmax(0,1fr)_26rem]')}>
      <main className={cn('min-w-0 space-y-5', detailOpen && 'hidden md:block')}>
        <header>
          <h1 className="text-2xl font-semibold tracking-tight">Activity</h1>
          <p className="text-sm text-muted-foreground">
            Forward-only external Event and Signal lineage from{' '}
            {page?.history_started_at ? new Date(page.history_started_at).toLocaleString() : 'the migration boundary'}.
          </p>
        </header>
        <nav className="flex gap-1 border-b border-border" aria-label="Activity tabs">
          <Link
            to="/activity/events"
            className={cn(
              'border-b-2 px-3 py-2 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
              signalsTab ? 'border-transparent text-muted-foreground' : 'border-primary font-medium',
            )}
          >
            External Events
          </Link>
          <Link
            to="/activity/signals"
            className={cn(
              'border-b-2 px-3 py-2 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
              signalsTab ? 'border-primary font-medium' : 'border-transparent text-muted-foreground',
            )}
          >
            Signals
          </Link>
        </nav>
        <section className="overflow-hidden rounded-lg border border-border bg-card">
          {error ? (
            <div className="p-6"><QueryError error={error} /></div>
          ) : loading ? (
            <div className="p-4"><TableLoading rows={8} cols={3} /></div>
          ) : signalsTab && signals.data?.items.length === 0 ? (
            <EmptyState title="No Signals yet" description="Trigger Signals appear after accepted HTTP Events." />
          ) : !signalsTab && events.data?.items.length === 0 ? (
            <EmptyState title="No External Events yet" description="Activity is authoritative from the displayed history boundary." />
          ) : signalsTab && signals.data ? (
            <SignalRows rows={signals.data.items} />
          ) : events.data ? (
            <EventRows rows={events.data.items} />
          ) : null}
          {page && cursorDepth > 1 && (
            <button
              type="button"
              onClick={showNewer}
              className="m-3 rounded border border-border px-3 py-1.5 text-sm hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Newer
            </button>
          )}
          {page?.next_cursor && (
            <button
              type="button"
              onClick={showOlder}
              className="m-3 rounded border border-border px-3 py-1.5 text-sm hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Older
            </button>
          )}
          {page && (
            <div className="border-t border-border px-4 py-2 text-xs text-muted-foreground">
              {page.matching_count} records in this snapshot
            </div>
          )}
        </section>
      </main>
      {eventId && <EventInspector eventId={eventId} onClose={closeEvent} />}
      {signalId && <SignalInspector signalId={signalId} onClose={closeSignal} />}
    </div>
  );
}
