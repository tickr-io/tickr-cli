import { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useLocation, useNavigate, useParams } from 'react-router-dom';
import {
  useActivityEvent,
  useActivityEvents,
  useActivitySignal,
  useActivitySignals,
} from '@/api/hooks';
import type {
  ActivityEvent,
  ActivityEventQuery,
  ActivityEventResult,
  ActivityEventState,
  ActivitySignal,
  ActivitySignalQuery,
  ActivitySignalResult,
  ActivitySignalSourceKind,
  ActivitySignalState,
  ActivitySignalVariant,
  ActivityTransport,
} from '@/api/client';
import { OperatorCode } from '@/components/OperatorCode';
import { EmptyState, QueryError, TableLoading } from '@/components/QueryStates';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { cn } from '@/lib/utils';
import { useRoutedInspectorFocus } from '@/lib/routedInspector';

const ACTIVITY_TAB_STORAGE_KEY = 'tickr.activity.tab';
const EVENT_STATES = ['Received', 'Translating', 'Settled'] satisfies readonly ActivityEventState[];
const EVENT_RESULTS = [
  'Translated',
  'Unmatched',
  'PartiallyTranslated',
  'Rejected',
] satisfies readonly ActivityEventResult[];
const TRANSPORTS = ['Http', 'Nats', 'Redis'] satisfies readonly ActivityTransport[];
const SIGNAL_STATES = ['Minted', 'Dispatching', 'Settled'] satisfies readonly ActivitySignalState[];
const SIGNAL_RESULTS = [
  'Applied',
  'NoEffect',
  'PartiallyApplied',
  'Failed',
] satisfies readonly ActivitySignalResult[];
const SIGNAL_VARIANTS = ['Trigger', 'Wakeup', 'Cancel', 'Resume'] satisfies readonly ActivitySignalVariant[];
const SIGNAL_SOURCES = [
  'ExternalEvent',
  'OperatorCommand',
  'Internal',
] satisfies readonly ActivitySignalSourceKind[];

function StateLabel({ state, result }: { state: string; result?: string | null }) {
  return (
    <span className="inline-flex w-fit flex-wrap items-center gap-1 rounded-full border border-border bg-muted/40 px-2 py-0.5 text-xs">
      <span>{state}</span>
      {result && (
        <>
          <span aria-hidden className="text-muted-foreground">·</span>
          <span>{result}</span>
        </>
      )}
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

function matchesLocalFind(values: Array<string | null | undefined>, find: string) {
  const needle = find.trim().toLocaleLowerCase();
  return !needle || values.some((value) => value?.toLocaleLowerCase().includes(needle));
}

function toggleSelected<T extends string>(selected: T[] | null | undefined, value: T) {
  const current = selected ?? [];
  return current.includes(value) ? current.filter((item) => item !== value) : [...current, value];
}

function toggleGroup<T extends string>(
  selected: T[] | null | undefined,
  group: readonly T[],
): T[] | undefined {
  const current = selected ?? [];
  const remove = group.every((value) => current.includes(value));
  const next = remove
    ? current.filter((value) => !group.includes(value))
    : [...new Set([...current, ...group])];
  return next.length > 0 ? next : undefined;
}

function hasFilters(filters: ActivityEventQuery | ActivitySignalQuery) {
  return Object.entries(filters).some(
    ([key, value]) => key !== 'cursor' && (Array.isArray(value) ? value.length > 0 : Boolean(value)),
  );
}

function toDateTimeInput(value?: string | null) {
  if (!value) return '';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '';
  const local = new Date(date.getTime() - date.getTimezoneOffset() * 60_000);
  return local.toISOString().slice(0, 16);
}

function fromDateTimeInput(value: string) {
  return value ? new Date(value).toISOString() : undefined;
}

function FilterCheckboxes<T extends string>({
  legend,
  options,
  selected,
  onToggle,
}: {
  legend: string;
  options: readonly T[];
  selected?: T[] | null;
  onToggle: (value: T) => void;
}) {
  return (
    <fieldset className="min-w-0 space-y-2">
      <legend className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
        {legend}
      </legend>
      <div className="flex flex-wrap gap-x-3 gap-y-2">
        {options.map((option) => (
          <label key={option} className="inline-flex min-h-8 items-center gap-2 text-sm">
            <input
              type="checkbox"
              className="h-4 w-4 rounded border-input accent-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              checked={selected?.includes(option) ?? false}
              onChange={() => onToggle(option)}
            />
            <span>{option}</span>
          </label>
        ))}
      </div>
    </fieldset>
  );
}

function TimeFilters({
  after,
  before,
  onAfter,
  onBefore,
}: {
  after?: string | null;
  before?: string | null;
  onAfter: (value: string | undefined) => void;
  onBefore: (value: string | undefined) => void;
}) {
  return (
    <fieldset className="grid min-w-0 gap-3 sm:grid-cols-2">
      <legend className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">
        Occurred time
      </legend>
      <label className="min-w-0 text-xs font-medium text-muted-foreground">
        After
        <Input
          type="datetime-local"
          value={toDateTimeInput(after)}
          onChange={(event) => onAfter(fromDateTimeInput(event.target.value))}
          className="mt-1"
        />
      </label>
      <label className="min-w-0 text-xs font-medium text-muted-foreground">
        Before
        <Input
          type="datetime-local"
          value={toDateTimeInput(before)}
          onChange={(event) => onBefore(fromDateTimeInput(event.target.value))}
          className="mt-1"
        />
      </label>
    </fieldset>
  );
}

function EventFilterPanel({
  filters,
  onChange,
}: {
  filters: ActivityEventQuery;
  onChange: (filters: ActivityEventQuery) => void;
}) {
  return (
    <div className="grid gap-5 border-t border-border px-4 py-4 lg:grid-cols-2">
      <TimeFilters
        after={filters.occurred_after}
        before={filters.occurred_before}
        onAfter={(occurred_after) => onChange({ ...filters, occurred_after })}
        onBefore={(occurred_before) => onChange({ ...filters, occurred_before })}
      />
      <div className="grid gap-5 sm:grid-cols-2 lg:grid-cols-1">
        <FilterCheckboxes
          legend="State"
          options={EVENT_STATES}
          selected={filters.state}
          onToggle={(state) => onChange({ ...filters, state: toggleSelected(filters.state, state) })}
        />
        <FilterCheckboxes
          legend="Result"
          options={EVENT_RESULTS}
          selected={filters.result}
          onToggle={(result) => onChange({ ...filters, result: toggleSelected(filters.result, result) })}
        />
        <FilterCheckboxes
          legend="Transport"
          options={TRANSPORTS}
          selected={filters.transport}
          onToggle={(transport) =>
            onChange({ ...filters, transport: toggleSelected(filters.transport, transport) })
          }
        />
      </div>
    </div>
  );
}

function SignalFilterPanel({
  filters,
  onChange,
}: {
  filters: ActivitySignalQuery;
  onChange: (filters: ActivitySignalQuery) => void;
}) {
  return (
    <div className="grid gap-5 border-t border-border px-4 py-4 lg:grid-cols-2">
      <TimeFilters
        after={filters.occurred_after}
        before={filters.occurred_before}
        onAfter={(occurred_after) => onChange({ ...filters, occurred_after })}
        onBefore={(occurred_before) => onChange({ ...filters, occurred_before })}
      />
      <div className="grid gap-5 sm:grid-cols-2 lg:grid-cols-1">
        <FilterCheckboxes
          legend="State"
          options={SIGNAL_STATES}
          selected={filters.state}
          onToggle={(state) => onChange({ ...filters, state: toggleSelected(filters.state, state) })}
        />
        <FilterCheckboxes
          legend="Result"
          options={SIGNAL_RESULTS}
          selected={filters.result}
          onToggle={(result) => onChange({ ...filters, result: toggleSelected(filters.result, result) })}
        />
        <FilterCheckboxes
          legend="Variant"
          options={SIGNAL_VARIANTS}
          selected={filters.variant}
          onToggle={(variant) =>
            onChange({ ...filters, variant: toggleSelected(filters.variant, variant) })
          }
        />
        <FilterCheckboxes
          legend="Source"
          options={SIGNAL_SOURCES}
          selected={filters.source_kind}
          onToggle={(source_kind) =>
            onChange({
              ...filters,
              source_kind: toggleSelected(filters.source_kind, source_kind),
            })
          }
        />
      </div>
    </div>
  );
}

function LocalFind({
  value,
  onChange,
  tab,
}: {
  value: string;
  onChange: (value: string) => void;
  tab: 'Events' | 'Signals';
}) {
  return (
    <label className="block min-w-0 flex-1 text-xs font-medium text-muted-foreground">
      Find on this page
      <span className="ml-1 font-normal">— local to the loaded 200 rows</span>
      <Input
        type="search"
        value={value}
        onChange={(event) => onChange(event.target.value)}
        placeholder={tab === 'Events' ? 'Event name or code' : 'Signal code'}
        aria-label={`Find ${tab} on this page (local)`}
        className="mt-1"
      />
    </label>
  );
}

function EvidenceStep({
  code,
  label,
  tone = 'neutral',
}: {
  code: string;
  label: string;
  tone?: 'neutral' | 'success' | 'progress' | 'failure';
}) {
  return (
    <span className="relative -mt-1.5 min-w-0 pt-3 text-[10px] text-muted-foreground">
      <span
        className={cn(
          'absolute left-0 top-0 h-3 w-3 rounded-full border-2 border-card',
          tone === 'success' && 'bg-success',
          tone === 'progress' && 'bg-info',
          tone === 'failure' && 'bg-destructive',
          tone === 'neutral' && 'bg-muted-foreground',
        )}
        aria-hidden
      />
      <span className="block truncate font-mono font-medium text-foreground">{code}</span>
      <span className="block truncate">{label}</span>
    </span>
  );
}

function EventEvidenceTape({ row }: { row: ActivityEvent }) {
  const failed = row.result === 'Rejected';
  const settled = row.state === 'Settled';
  const translation = row.result ?? row.state;
  const relation = failed ? 'not minted' : settled ? 'open detail' : 'pending';
  return (
    <span
      className="mt-3 grid grid-cols-3 gap-2 border-t border-border"
      aria-label={`${row.event_code} received; translation ${translation}; Signal relation ${relation}`}
    >
      <EvidenceStep code={row.event_code} label="received" tone="success" />
      <EvidenceStep
        code={translation}
        label="translation"
        tone={failed ? 'failure' : settled ? 'success' : 'progress'}
      />
      <EvidenceStep
        code={failed ? 'No Signal' : 'Signal'}
        label={relation}
        tone={failed ? 'failure' : settled ? 'success' : 'progress'}
      />
    </span>
  );
}

function SignalEvidenceTape({ row }: { row: ActivitySignal }) {
  const settled = row.state === 'Settled';
  const effect =
    row.result === 'NoEffect'
      ? '0 effects'
      : row.expected_effect_count == null
        ? 'Evidence'
        : `${row.applied_effect_count} / ${row.expected_effect_count}`;
  const effectLabel =
    row.result === 'NoEffect'
      ? 'settled'
      : row.expected_effect_count == null
        ? settled
          ? 'unavailable'
          : 'pending'
        : settled
          ? 'applied'
          : 'dispatching';
  return (
    <span
      className="mt-3 grid grid-cols-3 gap-2 border-t border-border"
      aria-label={`${row.event_code ?? row.source_kind}; ${row.signal_code}; ${effect} ${effectLabel}`}
    >
      <EvidenceStep
        code={row.event_code ?? row.source_kind}
        label={row.event_code ? 'parent Event' : 'source'}
        tone={row.event_code ? 'success' : 'neutral'}
      />
      <EvidenceStep code={row.signal_code} label="minted" tone="success" />
      <EvidenceStep code={effect} label={effectLabel} tone={settled ? 'success' : 'progress'} />
    </span>
  );
}

function EventRows({ rows, selectedId }: { rows: ActivityEvent[]; selectedId?: string }) {
  const collisions = duplicateCodes(rows);
  return (
    <div className="divide-y divide-border" role="list" aria-label="External Events">
      {rows.map((row) => {
        const selected = row.event_id === selectedId;
        return (
          <article
            key={row.event_id}
            className={cn(
              'grid min-w-0 gap-3 px-4 py-3 transition-colors sm:grid-cols-[5.5rem_minmax(0,1fr)_7rem]',
              selected && 'bg-primary/5 shadow-[inset_3px_0_hsl(var(--primary))]',
            )}
            role="listitem"
            data-selected={selected || undefined}
          >
            <div className="min-w-0">
              <time className="block font-mono text-xs tabular-nums" dateTime={row.received_at}>
                {new Date(row.received_at).toLocaleTimeString()}
              </time>
              <span className="text-xs text-muted-foreground">{row.transport} Event</span>
            </div>
            <div className="min-w-0 text-sm">
              <Link
                to={`/activity/events/${row.event_id}`}
                aria-label={`Open Event ${row.event_code} detail`}
                aria-current={selected ? 'page' : undefined}
                className="block truncate rounded font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                {row.trigger_name || 'Event name unavailable'}
              </Link>
              {(collisions.get(row.event_code) ?? 0) > 1 && (
                <div className="break-all font-mono text-xs text-muted-foreground">
                  Duplicate code · {row.event_id}
                </div>
              )}
              <EventEvidenceTape row={row} />
            </div>
            <StateLabel state={row.state} result={row.result} />
          </article>
        );
      })}
    </div>
  );
}

function parentEventCopy(signal: ActivitySignal) {
  if (signal.source_kind === 'OperatorCommand') return 'No parent Event — minted by an operator command.';
  if (signal.source_kind === 'Internal') return 'No parent Event — minted by an internal release.';
  return 'External Event relation unavailable.';
}

function effectProgress(signal: ActivitySignal) {
  if (signal.result === 'NoEffect') return 'Settled with zero effects.';
  if (signal.expected_effect_count == null) return 'Effect evidence unavailable.';
  return `${signal.applied_effect_count} of ${signal.expected_effect_count} effects applied.`;
}

function SignalRows({ rows, selectedId }: { rows: ActivitySignal[]; selectedId?: string }) {
  const collisions = duplicateCodes(rows);
  return (
    <div className="divide-y divide-border" role="list" aria-label="Signals">
      {rows.map((row) => {
        const selected = row.signal_id === selectedId;
        return (
          <article
            key={row.signal_id}
            className={cn(
              'grid min-w-0 gap-3 px-4 py-3 transition-colors sm:grid-cols-[5.5rem_minmax(0,1fr)_7rem]',
              selected && 'bg-primary/5 shadow-[inset_3px_0_hsl(var(--primary))]',
            )}
            role="listitem"
            data-selected={selected || undefined}
          >
            <div className="min-w-0">
              <time className="block font-mono text-xs tabular-nums" dateTime={row.minted_at}>
                {new Date(row.minted_at).toLocaleTimeString()}
              </time>
              <span className="text-xs text-muted-foreground">{row.variant} Signal</span>
            </div>
            <div className="min-w-0 text-sm">
              <Link
                to={`/activity/signals/${row.signal_id}`}
                aria-label={`Open Signal ${row.signal_code} detail`}
                aria-current={selected ? 'page' : undefined}
                className="block w-fit rounded font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                {row.signal_code}
              </Link>
              <span className="mt-0.5 block text-xs text-muted-foreground">
                {row.variant} · {row.source_kind}
              </span>
              {(collisions.get(row.signal_code) ?? 0) > 1 && (
                <div className="break-all font-mono text-xs text-muted-foreground">
                  Duplicate code · {row.signal_id}
                </div>
              )}
              <span className="mt-1 block text-xs text-muted-foreground">{effectProgress(row)}</span>
              <SignalEvidenceTape row={row} />
            </div>
            <StateLabel state={row.state} result={row.result} />
          </article>
        );
      })}
    </div>
  );
}

function PayloadEvidence({
  availability,
  payload,
  transport,
}: {
  availability: ActivityEvent['payload_availability'];
  payload: unknown;
  transport: ActivityTransport;
}) {
  const [revealed, setRevealed] = useState(false);
  const [copied, setCopied] = useState(false);
  const retained = typeof payload === 'string' ? payload : payload == null ? null : JSON.stringify(payload, null, 2);

  if (availability === 'Unavailable') {
    return (
      <p className="break-words text-sm text-muted-foreground">
        Raw {transport} payload is unavailable at read time. Captures and result bytes are not raw
        payload and are not shown here.
      </p>
    );
  }

  if (retained == null) {
    return (
      <p className="text-sm text-muted-foreground">
        Payload retention is reported available, but no retained bytes were returned.
      </p>
    );
  }

  return (
    <div className="space-y-2">
      <Button type="button" size="sm" variant="outline" onClick={() => setRevealed((value) => !value)} aria-expanded={revealed}>
        {revealed ? 'Hide raw payload' : 'Reveal raw payload'}
      </Button>
      {revealed && (
        <div className="min-w-0 space-y-2">
          <Button
            type="button"
            size="sm"
            variant="ghost"
            onClick={() => {
              void navigator.clipboard?.writeText(retained);
              setCopied(true);
              window.setTimeout(() => setCopied(false), 1_500);
            }}
          >
            {copied ? 'Raw payload copied' : 'Copy raw payload'}
          </Button>
          <pre className="max-w-full overflow-x-auto whitespace-pre-wrap break-all rounded-md border border-border bg-muted/40 p-3 text-xs">
            {retained}
          </pre>
        </div>
      )}
    </div>
  );
}

function noSignalCopy(event: ActivityEvent) {
  if (event.state !== 'Settled') return 'Translation is still processing; no child Signal is recorded yet.';
  if (event.result === 'Rejected') return 'This Event was rejected before a Signal could be minted.';
  return 'The child Signal relation is missing from the recorded Activity history.';
}

function EventInspector({ eventId, onClose }: { eventId: string; onClose: () => void }) {
  const { data, isLoading, error } = useActivityEvent(eventId);
  const closeButtonRef = useRoutedInspectorFocus(onClose);
  return (
    <aside
      className="fixed inset-0 z-40 min-w-0 overflow-y-auto bg-background p-5 md:static md:z-auto md:max-h-[calc(100vh-8rem)] md:rounded-lg md:border md:border-border md:bg-card"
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
        <div className="min-w-0 space-y-5">
          <div>
            <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              {data.event.transport} Event
            </div>
            <OperatorCode code={data.event.event_code} uuid={data.event.event_id} label="Event" />
            <div className="mt-2"><StateLabel state={data.event.state} result={data.event.result} /></div>
          </div>
          <dl className="grid min-w-0 gap-3 text-sm sm:grid-cols-2 md:grid-cols-1">
            <div>
              <dt className="text-muted-foreground">Name</dt>
              <dd className="break-words">{data.event.trigger_name || 'Unavailable'}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">Transport</dt>
              <dd>{data.event.transport}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">Received</dt>
              <dd>{new Date(data.event.received_at).toLocaleString()}</dd>
            </div>
            {data.event.idempotency_key && (
              <div>
                <dt className="text-muted-foreground">Idempotency key</dt>
                <dd className="break-all font-mono text-xs">{data.event.idempotency_key}</dd>
              </div>
            )}
            {data.event.rejection_reason && (
              <div>
                <dt className="text-muted-foreground">Rejection reason</dt>
                <dd>{data.event.rejection_reason}</dd>
              </div>
            )}
          </dl>
          <section className="min-w-0">
            <h2 className="mb-2 text-sm font-semibold">Raw payload</h2>
            <PayloadEvidence
              availability={data.event.payload_availability}
              payload={data.payload}
              transport={data.event.transport}
            />
          </section>
          <section className="min-w-0">
            <h2 className="mb-2 text-sm font-semibold">Child Signals</h2>
            {data.signals.length === 0 ? (
              <p className="text-sm text-muted-foreground">{noSignalCopy(data.event)}</p>
            ) : (
              <div className="space-y-2">
                {data.signals.map((signal) => (
                  <div key={signal.signal_id} className="min-w-0 rounded border border-border p-3">
                    <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
                      {signal.variant} · {signal.source_kind}
                    </div>
                    <OperatorCode code={signal.signal_code} uuid={signal.signal_id} label="Signal" />
                    <Link
                      to={`/activity/signals/${signal.signal_id}`}
                      className="mt-1 block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      Open Signal detail
                    </Link>
                    <div className="mt-2"><StateLabel state={signal.state} result={signal.result} /></div>
                    <p className="mt-2 text-xs text-muted-foreground">
                      {signal.result === 'NoEffect'
                        ? 'Settled with zero effects.'
                        : signal.expected_effect_count == null
                          ? 'Effect evidence unavailable.'
                          : `${signal.applied_effect_count} of ${signal.expected_effect_count} effects applied.`}
                    </p>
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

function noEffectsCopy(signal: ActivitySignal) {
  if (signal.result === 'NoEffect') return 'Settled with zero effects; no target was affected.';
  if (signal.state !== 'Settled') return 'Application evidence has not settled; effect relations may still arrive.';
  if (signal.expected_effect_count == null) return 'Effect evidence is unavailable for this Signal.';
  return 'Expected effect relations are missing from the recorded Activity history.';
}

function SignalInspector({ signalId, onClose }: { signalId: string; onClose: () => void }) {
  const { data, isLoading, error } = useActivitySignal(signalId);
  const closeButtonRef = useRoutedInspectorFocus(onClose);
  return (
    <aside
      className="fixed inset-0 z-40 min-w-0 overflow-y-auto bg-background p-5 md:static md:z-auto md:max-h-[calc(100vh-8rem)] md:rounded-lg md:border md:border-border md:bg-card"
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
        <div className="min-w-0 space-y-5">
          <div>
            <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              {data.signal.variant} Signal
            </div>
            <OperatorCode code={data.signal.signal_code} uuid={data.signal.signal_id} label="Signal" />
            <div className="mt-2"><StateLabel state={data.signal.state} result={data.signal.result} /></div>
          </div>
          <dl className="grid min-w-0 gap-3 text-sm sm:grid-cols-2 md:grid-cols-1">
            <div><dt className="text-muted-foreground">Variant</dt><dd>{data.signal.variant}</dd></div>
            <div><dt className="text-muted-foreground">Source</dt><dd>{data.signal.source_kind}</dd></div>
            <div>
              <dt className="text-muted-foreground">Minted</dt>
              <dd>{new Date(data.signal.minted_at).toLocaleString()}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">Effect evidence</dt>
              <dd>{effectProgress(data.signal)}</dd>
            </div>
          </dl>
          <section className="min-w-0">
            <h2 className="mb-2 text-sm font-semibold">Parent Event</h2>
            {data.signal.event_id && data.signal.event_code ? (
              <div className="space-y-1">
                <OperatorCode code={data.signal.event_code} uuid={data.signal.event_id} label="Event" />
                <Link
                  to={`/activity/events/${data.signal.event_id}`}
                  className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  Open Event detail
                </Link>
              </div>
            ) : (
              <p className="text-sm text-muted-foreground">{parentEventCopy(data.signal)}</p>
            )}
          </section>
          <section className="min-w-0">
            <h2 className="mb-2 text-sm font-semibold">Effects</h2>
            {data.effects.length === 0 ? (
              <p className="text-sm text-muted-foreground">{noEffectsCopy(data.signal)}</p>
            ) : (
              <div className="space-y-3">
                {data.effects.map((effect, index) => (
                  <article
                    key={`${effect.kind}:${effect.target ?? ''}:${effect.workflow_instance_id ?? ''}:${effect.server_event_id ?? ''}:${index}`}
                    className="min-w-0 space-y-3 border-l-2 border-border pl-3"
                  >
                    <div>
                      <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
                        {effect.kind}
                      </div>
                      <dl className="mt-1 grid min-w-0 gap-2 text-sm">
                        {effect.target_kind && (
                          <div>
                            <dt className="text-xs text-muted-foreground">Target kind</dt>
                            <dd>{effect.target_kind}</dd>
                          </div>
                        )}
                        {effect.target_id ? (
                          <div>
                            <dt className="text-xs text-muted-foreground">Target</dt>
                            <dd>
                              <OperatorCode
                                code={effect.target ?? effect.target_kind ?? 'Target'}
                                uuid={effect.target_id}
                                label={`${effect.target_kind ?? 'Effect'} target`}
                              />
                            </dd>
                          </div>
                        ) : effect.target ? (
                          <div>
                            <dt className="text-xs text-muted-foreground">Target</dt>
                            <dd className="break-all">{effect.target}</dd>
                          </div>
                        ) : null}
                        {effect.edge_id && effect.edge_id !== effect.target_id && (
                          <div>
                            <dt className="text-xs text-muted-foreground">Edge UUID</dt>
                            <dd className="break-all font-mono text-xs">{effect.edge_id}</dd>
                          </div>
                        )}
                        {effect.authoritative_evidence_count != null && (
                          <div>
                            <dt className="text-xs text-muted-foreground">Authoritative evidence</dt>
                            <dd>{effect.authoritative_evidence_count}</dd>
                          </div>
                        )}
                      </dl>
                    </div>
                    {effect.workflow_instance_id && effect.workflow_instance_code && (
                      <div className="space-y-1">
                        <OperatorCode
                          code={effect.workflow_instance_code}
                          uuid={effect.workflow_instance_id}
                          label="Workflow instance"
                        />
                        {effect.workflow_id ? (
                          <Link
                            to={`/workflows/${effect.workflow_id}/instances/${effect.workflow_instance_id}`}
                            className="block w-fit rounded text-xs font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                          >
                            Open Workflow instance
                          </Link>
                        ) : (
                          <p className="text-xs text-muted-foreground">Workflow route unavailable.</p>
                        )}
                      </div>
                    )}
                    {effect.server_event_id && effect.server_event_code ? (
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
                        {effect.server_event_occurred_at && (
                          <time
                            className="block text-xs text-muted-foreground"
                            dateTime={effect.server_event_occurred_at}
                          >
                            Applied {new Date(effect.server_event_occurred_at).toLocaleString()}
                          </time>
                        )}
                      </div>
                    ) : (
                      <p className="text-xs text-muted-foreground">
                        {data.signal.state === 'Settled'
                          ? 'Applying Server Event unavailable.'
                          : 'Applying Server Event is not recorded yet.'}
                      </p>
                    )}
                    <time className="block text-xs text-muted-foreground" dateTime={effect.observed_at}>
                      Activity observed {new Date(effect.observed_at).toLocaleString()}
                    </time>
                  </article>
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
  const [eventFilters, setEventFilters] = useState<ActivityEventQuery>({});
  const [signalFilters, setSignalFilters] = useState<ActivitySignalQuery>({});
  const [eventCursors, setEventCursors] = useState<Array<string | undefined>>([undefined]);
  const [signalCursors, setSignalCursors] = useState<Array<string | undefined>>([undefined]);
  const [eventFind, setEventFind] = useState('');
  const [signalFind, setSignalFind] = useState('');
  const eventCursor = eventCursors[eventCursors.length - 1];
  const signalCursor = signalCursors[signalCursors.length - 1];
  const eventQuery = useMemo(
    () => ({ ...eventFilters, ...(eventCursor ? { cursor: eventCursor } : {}) }),
    [eventCursor, eventFilters],
  );
  const signalQuery = useMemo(
    () => ({ ...signalFilters, ...(signalCursor ? { cursor: signalCursor } : {}) }),
    [signalCursor, signalFilters],
  );
  const events = useActivityEvents(eventQuery, { enabled: !signalsTab });
  const signals = useActivitySignals(signalQuery, { enabled: signalsTab });
  const detailOpen = !!eventId || !!signalId;
  const page = signalsTab ? signals.data : events.data;
  const loading = signalsTab ? signals.isLoading : events.isLoading;
  const error = signalsTab ? signals.error : events.error;
  const cursorDepth = signalsTab ? signalCursors.length : eventCursors.length;
  const currentFilters = signalsTab ? signalFilters : eventFilters;
  const currentFind = signalsTab ? signalFind : eventFind;
  const filteredEvents = useMemo(
    () => events.data?.items.filter((row) => matchesLocalFind([row.event_code, row.trigger_name], eventFind)) ?? [],
    [eventFind, events.data?.items],
  );
  const filteredSignals = useMemo(
    () => signals.data?.items.filter((row) => matchesLocalFind([row.signal_code], signalFind)) ?? [],
    [signalFind, signals.data?.items],
  );
  const visibleRows = signalsTab ? filteredSignals.length : filteredEvents.length;
  const closeEvent = useCallback(() => navigate('/activity/events'), [navigate]);
  const closeSignal = useCallback(() => navigate('/activity/signals'), [navigate]);

  useEffect(() => {
    sessionStorage.setItem(ACTIVITY_TAB_STORAGE_KEY, signalsTab ? 'signals' : 'events');
  }, [signalsTab]);

  const changeEventFilters = (next: ActivityEventQuery) => {
    setEventCursors([undefined]);
    setEventFilters(next);
  };
  const changeSignalFilters = (next: ActivitySignalQuery) => {
    setSignalCursors([undefined]);
    setSignalFilters(next);
  };
  const eventFailureActive = eventFilters.result?.includes('Rejected') ?? false;
  const eventUnsettledActive =
    eventFilters.state?.includes('Received') === true &&
    eventFilters.state.includes('Translating');
  const signalFailureActive = signalFilters.result?.includes('Failed') ?? false;
  const signalUnsettledActive =
    signalFilters.state?.includes('Minted') === true &&
    signalFilters.state.includes('Dispatching');
  const failureActive = signalsTab ? signalFailureActive : eventFailureActive;
  const unsettledActive = signalsTab ? signalUnsettledActive : eventUnsettledActive;
  const allTransports = signalsTab || !eventFilters.transport?.length;
  const toggleFailure = () => {
    if (signalsTab) {
      changeSignalFilters({
        ...signalFilters,
        result: toggleGroup(signalFilters.result, ['Failed']),
      });
    } else {
      changeEventFilters({
        ...eventFilters,
        result: toggleGroup(eventFilters.result, ['Rejected']),
      });
    }
  };
  const toggleUnsettled = () => {
    if (signalsTab) {
      changeSignalFilters({
        ...signalFilters,
        state: toggleGroup(signalFilters.state, ['Minted', 'Dispatching']),
      });
    } else {
      changeEventFilters({
        ...eventFilters,
        state: toggleGroup(eventFilters.state, ['Received', 'Translating']),
      });
    }
  };
  const showOlder = () => {
    if (!page?.next_cursor) return;
    if (signalsTab) setSignalCursors((current) => [...current, page.next_cursor ?? undefined]);
    else setEventCursors((current) => [...current, page.next_cursor ?? undefined]);
  };
  const showNewer = () => {
    if (signalsTab) setSignalCursors((current) => current.slice(0, -1));
    else setEventCursors((current) => current.slice(0, -1));
  };

  const authoritativeEmpty = page?.items.length === 0;
  const localEmpty = !authoritativeEmpty && visibleRows === 0;
  const filtersActive = hasFilters(currentFilters);

  return (
    <div className={cn('grid min-w-0 gap-5', detailOpen && 'md:grid-cols-[minmax(0,1fr)_26rem]')}>
      <main className={cn('min-w-0 space-y-5', detailOpen && 'hidden md:block')}>
        <header>
          <h1 className="text-2xl font-semibold tracking-tight">Activity</h1>
          <p className="text-sm text-muted-foreground">
            Forward-only Event and Signal lineage from{' '}
            {page?.history_started_at
              ? new Date(page.history_started_at).toLocaleString()
              : 'the Activity history boundary'}.
          </p>
        </header>
        <nav className="flex gap-1 overflow-x-auto border-b border-border" aria-label="Activity tabs">
          <Link
            to="/activity/events"
            aria-current={signalsTab ? undefined : 'page'}
            className={cn(
              'shrink-0 border-b-2 px-3 py-2 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
              signalsTab ? 'border-transparent text-muted-foreground' : 'border-primary font-medium',
            )}
          >
            External Events
          </Link>
          <Link
            to="/activity/signals"
            aria-current={signalsTab ? 'page' : undefined}
            className={cn(
              'shrink-0 border-b-2 px-3 py-2 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
              signalsTab ? 'border-primary font-medium' : 'border-transparent text-muted-foreground',
            )}
          >
            Signals
          </Link>
        </nav>
        <section className="min-w-0 overflow-hidden rounded-lg border border-border bg-card" aria-label={`${signalsTab ? 'Signal' : 'External Event'} Activity`}>
          <div className="grid min-w-0 gap-3 border-b border-border bg-muted/15 p-4 lg:grid-cols-[minmax(15rem,1fr)_auto] lg:items-end">
            <LocalFind
              value={currentFind}
              onChange={signalsTab ? setSignalFind : setEventFind}
              tab={signalsTab ? 'Signals' : 'Events'}
            />
            <div className="flex min-w-0 flex-wrap items-center gap-2" aria-label="Quick Activity filters">
              {!signalsTab && (
                <button
                  type="button"
                  aria-pressed={allTransports}
                  onClick={() => changeEventFilters({ ...eventFilters, transport: undefined })}
                  className={cn(
                    'rounded-full border px-2.5 py-1 text-xs focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    allTransports
                      ? 'border-primary/60 bg-primary/10 text-primary'
                      : 'border-border bg-background text-muted-foreground',
                  )}
                >
                  All transports
                </button>
              )}
              <button
                type="button"
                aria-pressed={failureActive}
                onClick={toggleFailure}
                className={cn(
                  'rounded-full border px-2.5 py-1 text-xs focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                  failureActive
                    ? 'border-destructive/60 bg-destructive/10 text-destructive'
                    : 'border-border bg-background text-muted-foreground',
                )}
              >
                Failures
              </button>
              <button
                type="button"
                aria-pressed={unsettledActive}
                onClick={toggleUnsettled}
                className={cn(
                  'rounded-full border px-2.5 py-1 text-xs focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                  unsettledActive
                    ? 'border-info/60 bg-info/10 text-info'
                    : 'border-border bg-background text-muted-foreground',
                )}
              >
                Unsettled
              </button>
              <Button
                type="button"
                size="sm"
                variant="ghost"
                disabled={!filtersActive}
                onClick={() => signalsTab ? changeSignalFilters({}) : changeEventFilters({})}
              >
                Clear filters{filtersActive ? ' · active' : ''}
              </Button>
            </div>
          </div>
          <details>
            <summary className="cursor-pointer border-b border-border px-4 py-3 text-sm font-medium hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring">
              More server filters{filtersActive ? ' · active' : ''}
            </summary>
            {signalsTab ? (
              <SignalFilterPanel filters={signalFilters} onChange={changeSignalFilters} />
            ) : (
              <EventFilterPanel filters={eventFilters} onChange={changeEventFilters} />
            )}
          </details>
          {error ? (
            <div className="border-t border-border p-6"><QueryError error={error} /></div>
          ) : loading ? (
            <div className="border-t border-border p-4"><TableLoading rows={8} cols={3} /></div>
          ) : authoritativeEmpty ? (
            <div className="border-t border-border">
              <EmptyState
                title={filtersActive ? `No ${signalsTab ? 'Signals' : 'External Events'} match these filters` : `No ${signalsTab ? 'Signals' : 'External Events'} recorded`}
                description={filtersActive ? 'Clear or broaden the server filters. This is an authoritative zero-match snapshot.' : 'Activity is forward-only from the displayed history boundary; earlier activity is not reconstructed.'}
              />
            </div>
          ) : localEmpty ? (
            <div className="border-t border-border">
              <EmptyState
                title="No loaded rows match Find on this page"
                description="This search is local to names and codes in the current loaded page. Clear it or navigate to another snapshot page."
              />
            </div>
          ) : signalsTab ? (
            <SignalRows rows={filteredSignals} selectedId={signalId} />
          ) : (
            <EventRows rows={filteredEvents} selectedId={eventId} />
          )}
          {page && (
            <div className="flex min-w-0 flex-col gap-2 border-t border-border px-4 py-3 sm:flex-row sm:items-center sm:justify-between">
              <div className="text-xs text-muted-foreground" role="status" aria-live="polite">
                {visibleRows} loaded rows shown · {page.matching_count} records in this stable snapshot
              </div>
              <nav className="flex gap-2" aria-label="Activity snapshot pages">
                <Button type="button" size="sm" variant="outline" onClick={showNewer} disabled={cursorDepth <= 1}>
                  Newer
                </Button>
                <Button type="button" size="sm" variant="outline" onClick={showOlder} disabled={!page.next_cursor}>
                  Older
                </Button>
              </nav>
            </div>
          )}
        </section>
      </main>
      {eventId && <EventInspector eventId={eventId} onClose={closeEvent} />}
      {signalId && <SignalInspector signalId={signalId} onClose={closeSignal} />}
    </div>
  );
}
