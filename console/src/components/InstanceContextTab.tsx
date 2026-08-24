import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { Check, ChevronDown, ChevronRight, Copy, KeyRound, Search } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle, CardDescription } from '@/components/ui/card';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { useInstanceContext } from '@/api/hooks';
import { ApiError, type CtxEntry, type InstanceSnapshot } from '@/api/client';
import { QueryError, TableLoading } from '@/components/QueryStates';
import { OperatorCode } from '@/components/OperatorCode';

const LONG_STRING_LENGTH = 160;
const KIND_LABEL: Record<string, string> = {
  string: 'String',
  int: 'Integer',
  float: 'Float',
  bool: 'Boolean',
  json: 'JSON',
};

function formatCreatedAt(iso: string) {
  const date = new Date(iso);
  return Number.isNaN(date.getTime())
    ? iso
    : date.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'medium' });
}

function CopyValueButton({ value, name }: { value: string; name: string }) {
  const [copied, setCopied] = useState(false);

  return (
    <Button
      type="button"
      variant="ghost"
      size="sm"
      className="h-7 w-7 shrink-0 p-0 text-muted-foreground"
      aria-label={copied ? `Copied ${name}` : `Copy ${name}`}
      onClick={() => {
        void navigator.clipboard.writeText(value).then(() => {
          setCopied(true);
          setTimeout(() => setCopied(false), 1_500);
        });
      }}
    >
      {copied ? <Check size={13} aria-hidden /> : <Copy size={13} aria-hidden />}
    </Button>
  );
}

function EntryMetadata({ entry }: { entry: CtxEntry }) {
  return (
    <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground">
      <span className="min-w-0 truncate" title={entry.producer}>
        {entry.producer}
      </span>
      <span aria-hidden>·</span>
      <time
        dateTime={entry.created_at}
        title={entry.created_at}
        tabIndex={0}
        aria-label={`Created at ${entry.created_at}`}
        className="rounded-sm tabular-nums outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        {formatCreatedAt(entry.created_at)}
      </time>
    </div>
  );
}

function JsonEntry({ entry }: { entry: CtxEntry }) {
  const [expanded, setExpanded] = useState(false);
  const compact = JSON.stringify(entry.value) ?? 'null';
  const bytes = new TextEncoder().encode(compact).byteLength;
  const value = entry.value;
  const shape = Array.isArray(value)
    ? `${value.length} ${value.length === 1 ? 'item' : 'items'}`
    : value !== null && typeof value === 'object'
      ? `${Object.keys(value).length} ${Object.keys(value).length === 1 ? 'key' : 'keys'}`
      : value === null
        ? 'null'
        : typeof value;

  return (
    <article
      className="w-full rounded-md border border-border/60 bg-card p-2.5"
      data-ctx-entry={entry.name}
    >
      <div className="flex min-w-0 items-start gap-2">
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-2 text-xs">
            <span className="font-mono font-medium">{entry.name}</span>
            <Badge variant="outline" className="h-5 px-1.5 font-mono text-[10px]">
              JSON
            </Badge>
          </div>
          <EntryMetadata entry={entry} />
        </div>
        <CopyValueButton value={compact} name={`${entry.name} JSON value`} />
      </div>
      <Button
        type="button"
        variant="ghost"
        size="sm"
        className="mt-1.5 h-7 max-w-full justify-start gap-1.5 px-1.5 font-mono text-xs text-muted-foreground"
        aria-expanded={expanded}
        aria-label={`${expanded ? 'Collapse' : 'Expand'} JSON ${entry.name}`}
        onClick={() => setExpanded((open) => !open)}
      >
        {expanded ? (
          <ChevronDown size={13} aria-hidden />
        ) : (
          <ChevronRight size={13} aria-hidden />
        )}
        <span className="truncate">
          {shape} · {bytes.toLocaleString()} {bytes === 1 ? 'byte' : 'bytes'}
        </span>
      </Button>
      {expanded && (
        <pre className="mt-1.5 max-h-96 overflow-auto whitespace-pre-wrap break-words rounded bg-muted/40 p-2 font-mono text-xs leading-relaxed">
          {JSON.stringify(entry.value, null, 2) ?? 'null'}
        </pre>
      )}
    </article>
  );
}

function ScalarEntry({ entry }: { entry: CtxEntry }) {
  const [expanded, setExpanded] = useState(false);
  const value = typeof entry.value === 'string' ? entry.value : String(entry.value);
  const longString =
    entry.kind === 'string' &&
    (value.length > LONG_STRING_LENGTH || value.split('\n').length > 2);

  let renderedValue: ReactNode;
  if (entry.secret) {
    renderedValue = (
      <span className="inline-flex items-center gap-1.5 text-muted-foreground">
        <KeyRound size={12} aria-hidden />
        •••••• <span className="text-[11px]">(secret masked)</span>
      </span>
    );
  } else if (!entry.present) {
    renderedValue = <span className="text-muted-foreground italic">No match</span>;
  } else if (entry.kind === 'bool') {
    renderedValue = (
      <Badge variant={entry.value === true ? 'default' : 'secondary'} className="font-mono">
        {value}
      </Badge>
    );
  } else {
    renderedValue = (
      <span
        className={`whitespace-pre-wrap break-words font-mono text-xs ${
          entry.kind === 'int' || entry.kind === 'float' ? 'tabular-nums' : ''
        } ${longString && !expanded ? 'line-clamp-2' : ''}`}
      >
        {value}
      </span>
    );
  }

  return (
    <article
      className="rounded-md border border-border/60 px-2.5 py-2"
      data-ctx-entry={entry.name}
    >
      <div className="flex min-w-0 items-start gap-2">
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <span className="font-mono text-xs font-medium">{entry.name}</span>
            <Badge variant="outline" className="h-5 px-1.5 font-mono text-[10px]">
              {KIND_LABEL[entry.kind] ?? entry.kind}
            </Badge>
            <div className="min-w-0 flex-1">{renderedValue}</div>
          </div>
          <EntryMetadata entry={entry} />
        </div>
        {entry.present && !entry.secret && (
          <CopyValueButton value={value} name={`${entry.name} value`} />
        )}
      </div>
      {longString && (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="mt-1 h-6 px-1.5 text-[11px] text-muted-foreground"
          aria-expanded={expanded}
          aria-label={`${expanded ? 'Collapse' : 'Expand'} string ${entry.name}`}
          onClick={() => setExpanded((open) => !open)}
        >
          {expanded ? 'Show less' : 'Show full value'}
        </Button>
      )}
    </article>
  );
}

function EntryRow({ entry }: { entry: CtxEntry }) {
  if (entry.present && !entry.secret && entry.kind === 'json') {
    return <JsonEntry entry={entry} />;
  }

  return <ScalarEntry entry={entry} />;
}

function Grouping({
  scope,
  title,
  description,
  entries,
  visibleEntries,
  availability,
  complete,
  storage,
  selected,
  filter,
}: {
  scope: string;
  title: ReactNode;
  description: string;
  entries: CtxEntry[];
  visibleEntries: CtxEntry[];
  availability: string;
  complete: boolean;
  storage: string;
  selected: boolean;
  filter: string;
}) {
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!selected) return;
    ref.current?.scrollIntoView({ block: 'nearest' });
    ref.current?.focus({ preventScroll: true });
  }, [selected]);

  const availabilityLabel =
    availability === 'available'
      ? complete
        ? 'Available'
        : 'Available · incomplete'
      : availability === 'not_retained'
        ? 'Not retained'
        : 'Unavailable';
  const storageLabel =
    storage === 'live'
      ? 'Live storage'
      : storage === 'archive' || storage === 'archived'
        ? 'Archive storage'
        : `${storage} storage`;

  return (
    <Card
      ref={ref}
      tabIndex={-1}
      data-context-scope={scope}
      data-selected={selected ? 'true' : 'false'}
      className={selected ? 'outline-none ring-2 ring-ring' : 'outline-none'}
    >
      <CardHeader className="gap-2 pb-3">
        <div className="flex flex-wrap items-center gap-2">
          <CardTitle className="text-base">{title}</CardTitle>
          <Badge variant="secondary" className="font-mono text-[10px]">
            {entries.length} {entries.length === 1 ? 'entry' : 'entries'}
          </Badge>
          <Badge variant={availability === 'available' ? 'outline' : 'secondary'}>
            {availabilityLabel}
          </Badge>
          <Badge variant="outline" className="font-mono text-[10px]">
            {storageLabel}
          </Badge>
          {filter && visibleEntries.length !== entries.length && (
            <span className="text-xs text-muted-foreground">
              {visibleEntries.length} shown
            </span>
          )}
        </div>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent className="space-y-2">
        {availability !== 'available' ? (
          <p className="rounded-md border border-dashed border-border p-3 text-sm text-muted-foreground">
            {availability === 'not_retained'
              ? 'This scope was not retained for this Workflow instance.'
              : `This scope is unavailable (${availability}).`}
          </p>
        ) : entries.length === 0 ? (
          <p className="text-sm text-muted-foreground">Available scope contains no values.</p>
        ) : visibleEntries.length === 0 ? (
          <p className="text-sm text-muted-foreground">
            No keys match “{filter}” in this scope.
          </p>
        ) : (
          visibleEntries.map((entry) => <EntryRow key={entry.name} entry={entry} />)
        )}
      </CardContent>
    </Card>
  );
}

/**
 * Dense evidence reader for the run, originating trigger, and satisfied-gate
 * tickr-ctx groups. Group selection is supplied by URL state; key filtering
 * and value expansion remain local to this loaded response.
 */
export function InstanceContextTab({
  snapshot,
  instanceId,
  active,
  focusScope,
  focusTrigger,
}: {
  snapshot: InstanceSnapshot;
  instanceId: string | undefined;
  active: boolean;
  focusScope?: string | null;
  focusTrigger?: boolean;
}) {
  const live = snapshot.storage === 'live' && !snapshot.completed_at;
  const ctx = useInstanceContext(instanceId, { enabled: active, live });
  const [filter, setFilter] = useState('');
  const filterId = useId();

  if (ctx.error) {
    const status = ctx.error instanceof ApiError ? ctx.error.status : undefined;
    if (status === 503) {
      return (
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Context store unreachable</CardTitle>
            <CardDescription>
              The ctx store could not be reached — this is not the same as the run having no
              values. Retry once the data plane is back.
            </CardDescription>
          </CardHeader>
          <CardContent>
            <Button variant="outline" size="sm" onClick={() => ctx.refetch()}>
              Retry
            </Button>
          </CardContent>
        </Card>
      );
    }

    return <QueryError error={ctx.error as Error} onRetry={() => ctx.refetch()} />;
  }

  if (!ctx.data) return <TableLoading rows={4} cols={2} />;

  const { run, trigger, gates, storage } = ctx.data;
  const normalizedFilter = filter.trim().toLocaleLowerCase();
  const visible = (entries: CtxEntry[]) =>
    normalizedFilter
      ? entries.filter((entry) => entry.name.toLocaleLowerCase().includes(normalizedFilter))
      : entries;
  const selectedScope = focusScope ?? (focusTrigger ? 'trigger' : null);
  const gateScope = selectedScope?.startsWith('gate:')
    ? selectedScope.slice('gate:'.length)
    : null;
  const validSelection =
    !selectedScope ||
    selectedScope === 'run' ||
    selectedScope === 'trigger' ||
    (!!gateScope && gates.some((gate) => gate.signal_id === gateScope));
  const loadedEntryCount =
    run.entries.length +
    trigger.entries.length +
    gates.reduce((count, gate) => count + gate.entries.length, 0);

  return (
    <div className="space-y-4">
      {!validSelection && (
        <Card role="status" className="border-dashed">
          <CardHeader>
            <CardTitle className="text-base">Context group unavailable</CardTitle>
            <CardDescription>
              The requested group “{selectedScope}” is not present in this Context response.
            </CardDescription>
          </CardHeader>
        </Card>
      )}

      <div className="flex flex-col gap-2 rounded-md border border-border/60 bg-card p-3 sm:flex-row sm:items-end sm:justify-between">
        <div className="w-full max-w-md space-y-1.5">
          <label htmlFor={filterId} className="text-xs font-medium">
            Filter Context keys
          </label>
          <div className="relative">
            <Search
              size={14}
              aria-hidden
              className="pointer-events-none absolute left-2.5 top-1/2 -translate-y-1/2 text-muted-foreground"
            />
            <Input
              id={filterId}
              type="search"
              value={filter}
              onChange={(event) => setFilter(event.target.value)}
              placeholder="Filter by key"
              className="h-8 pl-8"
            />
          </div>
        </div>
        <p className="text-xs text-muted-foreground">
          {loadedEntryCount} {loadedEntryCount === 1 ? 'entry' : 'entries'} loaded
        </p>
      </div>

      <Grouping
        scope="run"
        title="Run scope"
        description="Task outputs published to the run's shared namespace."
        entries={run.entries}
        visibleEntries={visible(run.entries)}
        availability={run.availability}
        complete={run.complete}
        storage={storage}
        selected={selectedScope === 'run'}
        filter={filter}
      />
      <Grouping
        scope="trigger"
        title="Trigger scope"
        description="Captures extracted from the originating signal's payload."
        entries={trigger.entries}
        visibleEntries={visible(trigger.entries)}
        availability={trigger.availability}
        complete={trigger.complete}
        storage={storage}
        selected={selectedScope === 'trigger'}
        filter={filter}
      />

      <section className="space-y-3" aria-labelledby="satisfied-gate-context-title">
        <div className="flex items-center gap-2">
          <h2 id="satisfied-gate-context-title" className="text-sm font-medium">
            Satisfied gate scopes
          </h2>
          <Badge variant="secondary" className="font-mono text-[10px]">
            {gates.length}
          </Badge>
        </div>
        {gates.length === 0 ? (
          <p className="text-sm text-muted-foreground">
            No satisfied gate scopes on this instance.
          </p>
        ) : (
          gates.map((gate) => (
            <Grouping
              key={gate.signal_id}
              scope={`gate:${gate.signal_id}`}
              title={
                <span className="inline-flex flex-wrap items-center gap-1">
                  Satisfied gate ·
                  {gate.signal_code ? (
                    <OperatorCode
                      code={gate.signal_code}
                      uuid={gate.signal_id}
                      label="Gate Signal"
                    />
                  ) : (
                    <span className="font-mono">{gate.signal_id.slice(0, 8)}</span>
                  )}
                </span>
              }
              description={`Captures from signal ${gate.signal_id} that satisfied this gate.`}
              entries={gate.entries}
              visibleEntries={visible(gate.entries)}
              availability={gate.availability}
              complete={gate.complete}
              storage={storage}
              selected={gateScope === gate.signal_id}
              filter={filter}
            />
          ))
        )}
      </section>
    </div>
  );
}
