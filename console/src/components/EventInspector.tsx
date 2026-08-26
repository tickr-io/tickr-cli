import { useState } from 'react';
import { Check, Copy, ExternalLink } from 'lucide-react';
import { Link } from 'react-router-dom';
import type { Event } from '@/api/client';
import { OperatorCode } from '@/components/OperatorCode';
import { EventFactChips } from '@/components/EventFactChips';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { describeEvent, entityDisplay, entityKindLabel } from '@/lib/events';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
type EventEntity = NonNullable<Event['normalized']['subject']>;

function factLabel(value: string): string {
  return value
    .replace(/_/g, ' ')
    .replace(/\b\w/g, (letter) => letter.toUpperCase());
}

function factValue(value: unknown): string {
  if (value === null || value === undefined) return 'Not present';
  if (Array.isArray(value)) return value.length === 0 ? 'None' : value.join(', ');
  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    if (typeof record.kind === 'string') {
      const rest = Object.entries(record)
        .filter(([key]) => key !== 'kind')
        .map(([key, item]) => `${factLabel(key)}: ${factValue(item)}`);
      return [factLabel(record.kind), ...rest].join(' · ');
    }
    return JSON.stringify(value);
  }
  if (typeof value === 'boolean') return value ? 'Yes' : 'No';
  return String(value);
}

function entityRoute(entity: EventEntity): string | null {
  switch (entity.kind) {
    case 'Workflow':
      return `/workflows/${entity.id}`;
    case 'WorkflowInstance':
      return entity.workflow_id
        ? `/workflows/${entity.workflow_id}/instances/${entity.id}`
        : null;
    case 'TaskInstance':
      return entity.workflow_id && entity.workflow_instance_id
        ? `/workflows/${entity.workflow_id}/instances/${entity.workflow_instance_id}/tasks/${entity.id}`
        : null;
    case 'Task':
      return entity.workflow_id ? `/workflows/${entity.workflow_id}` : null;
    default:
      return null;
  }
}

function UuidCopy({ uuid, label }: { uuid: string; label: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <span className="inline-flex min-w-0 items-start gap-1 font-mono text-xs">
      <span className="break-all text-muted-foreground">{uuid}</span>
      <button
        type="button"
        className="inline-flex h-6 w-6 shrink-0 items-center justify-center rounded text-muted-foreground hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        aria-label={`Copy full ${label} UUID`}
        onClick={() => {
          void navigator.clipboard?.writeText(uuid);
          setCopied(true);
          window.setTimeout(() => setCopied(false), 1_500);
        }}
      >
        {copied ? <Check size={12} aria-hidden /> : <Copy size={12} aria-hidden />}
      </button>
    </span>
  );
}

function IdentityRow({ entity }: { entity: EventEntity }) {
  const route = entityRoute(entity);
  const label = entityKindLabel(entity.kind);
  return (
    <li className="rounded-md border border-border/70 bg-muted/20 p-2.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span>
          <span className="text-xs text-muted-foreground">{label}</span>
          <span className="ml-2 text-sm font-medium">{entityDisplay(entity)}</span>
        </span>
        {route && (
          <Link
            to={route}
            className="inline-flex items-center gap-1 rounded text-xs text-primary underline-offset-4 hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            aria-label={`Open ${label} ${entityDisplay(entity)}`}
          >
            Open <ExternalLink size={12} aria-hidden />
          </Link>
        )}
      </div>
      <div className="mt-1.5">
        {entity.code ? (
          <OperatorCode code={entity.code} uuid={entity.id} label={label} />
        ) : (
          <UuidCopy uuid={entity.id} label={label} />
        )}
      </div>
    </li>
  );
}

function factUuids(value: unknown, path = 'fact'): Array<{ label: string; uuid: string }> {
  if (typeof value === 'string') {
    return UUID_RE.test(value) ? [{ label: factLabel(path), uuid: value }] : [];
  }
  if (Array.isArray(value)) {
    return value.flatMap((item, index) => factUuids(item, `${path} ${index + 1}`));
  }
  if (value && typeof value === 'object') {
    return Object.entries(value as Record<string, unknown>).flatMap(([key, item]) =>
      factUuids(item, key),
    );
  }
  return [];
}

export function EventInspector({
  event,
  onOpenChange,
  mode = 'sheet',
}: {
  event: Event | null;
  onOpenChange: (open: boolean) => void;
  mode?: 'sheet' | 'inline';
}) {
  const description = event ? describeEvent(event) : null;
  const subject = event?.normalized.subject ?? null;
  const identities = event
    ? [subject, ...event.normalized.references]
        .filter((item): item is EventEntity => item !== null && item !== undefined)
        .filter(
          (item, index, all) =>
            all.findIndex((candidate) => candidate.kind === item.kind && candidate.id === item.id) ===
            index,
        )
    : [];
  const hierarchy = identities.filter((item) =>
    ['Workflow', 'WorkflowInstance', 'Loop', 'Task', 'TaskInstance'].includes(item.kind),
  );
  const facts = event
    ? Object.entries(event.normalized.facts).filter(([key]) => key !== 'kind')
    : [];
  const identityKeys = new Set(identities.map((item) => item.id));
  const additionalFactUuids = event
    ? factUuids(event.normalized.facts).filter(
        (item, index, all) =>
          !identityKeys.has(item.uuid) && all.findIndex((candidate) => candidate.uuid === item.uuid) === index,
      )
    : [];

  const content = event && description ? (
    <div className="min-w-0 space-y-6">
      <section aria-labelledby="event-change-heading">
        <h3 id="event-change-heading" className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          What changed
        </h3>
        <p className="mt-2 text-base font-medium">{description.action}</p>
        {description.context.length > 0 && (
          <p className="mt-1 text-sm text-muted-foreground">{description.context.join(' · ')}</p>
        )}
          <EventFactChips chips={description.chips} className="mt-3" />
        {subject && !subject.name && (
          <p className="mt-2 rounded border border-border bg-muted/30 px-2.5 py-2 text-xs text-muted-foreground">
            No human name was retained for this identity; the code and UUID remain authoritative.
          </p>
        )}
      </section>

      <section aria-labelledby="event-hierarchy-heading">
        <h3 id="event-hierarchy-heading" className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          Subject hierarchy
        </h3>
        {hierarchy.length > 0 ? (
          <ul className="mt-2 space-y-2">
            {hierarchy.map((entity) => (
              <IdentityRow key={`${entity.kind}-${entity.id}`} entity={entity} />
            ))}
          </ul>
        ) : (
          <p className="mt-2 text-sm text-muted-foreground">No hierarchy was proven by retained evidence.</p>
        )}
      </section>

      <section aria-labelledby="event-facts-heading">
        <h3 id="event-facts-heading" className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          Event facts
        </h3>
        <dl className="mt-2 divide-y divide-border rounded-md border border-border">
          <div className="grid grid-cols-[minmax(7rem,0.7fr)_minmax(0,1.3fr)] gap-3 px-3 py-2 text-sm">
            <dt className="text-muted-foreground">Kind</dt>
            <dd className="break-words">{factLabel(event.normalized.facts.kind)}</dd>
          </div>
          {facts.map(([key, value]) => (
            <div
              key={key}
              className="grid grid-cols-[minmax(7rem,0.7fr)_minmax(0,1.3fr)] gap-3 px-3 py-2 text-sm"
            >
              <dt className="text-muted-foreground">{factLabel(key)}</dt>
              <dd className="min-w-0 break-words font-mono text-xs">{factValue(value)}</dd>
            </div>
          ))}
        </dl>
      </section>

      <section aria-labelledby="event-related-heading">
        <h3 id="event-related-heading" className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          Related identities
        </h3>
        {identities.length > 0 ? (
          <ul className="mt-2 space-y-2">
            {identities.map((entity) => (
              <IdentityRow key={`${entity.kind}-${entity.id}`} entity={entity} />
            ))}
          </ul>
        ) : (
          <p className="mt-2 text-sm text-muted-foreground">No related identity was proven.</p>
        )}
        {additionalFactUuids.length > 0 && (
          <ul className="mt-2 space-y-2">
            {additionalFactUuids.map((item) => (
              <li key={item.uuid} className="rounded-md border border-border/70 p-2.5">
                <div className="mb-1 text-xs text-muted-foreground">{item.label}</div>
                <UuidCopy uuid={item.uuid} label={item.label} />
              </li>
            ))}
          </ul>
        )}
      </section>

      <section aria-labelledby="event-occurrence-heading">
        <h3 id="event-occurrence-heading" className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          Occurrence
        </h3>
        <dl className="mt-2 grid grid-cols-[7rem_minmax(0,1fr)] gap-x-3 gap-y-2 text-sm">
          <dt className="text-muted-foreground">Timestamp</dt>
          <dd className="break-all font-mono text-xs">{event.ts}</dd>
          <dt className="text-muted-foreground">Sequence</dt>
          <dd className="font-mono text-xs">{event.seq}</dd>
          <dt className="text-muted-foreground">Event type</dt>
          <dd className="break-all font-mono text-xs">{event.event_type}</dd>
          <dt className="text-muted-foreground">Server Event</dt>
          <dd>
            <OperatorCode
              code={event.server_event_code}
              uuid={event.id}
              label={`Server Event ${event.seq}`}
            />
          </dd>
        </dl>
      </section>

      <section aria-labelledby="event-raw-heading">
        <h3 id="event-raw-heading" className="sr-only">Raw evidence</h3>
        <details className="rounded-md border border-border bg-muted/15">
          <summary className="cursor-pointer rounded px-3 py-2 text-sm font-medium focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
            Raw payload · unchanged evidence
          </summary>
          <pre className="max-h-[28rem] min-w-0 overflow-auto whitespace-pre-wrap break-all border-t border-border p-3 font-mono text-xs">
            {JSON.stringify(event.payload, null, 2)}
          </pre>
        </details>
      </section>
    </div>
  ) : null;

  if (mode === 'inline') {
    if (!event || !description) return null;
    return (
      <aside
        className="min-w-0 border-t border-border bg-background/40 md:max-h-[65vh] md:overflow-y-auto md:border-l md:border-t-0"
        aria-label="Selected Event facts"
      >
        <header className="sticky top-0 z-10 flex items-start justify-between gap-3 border-b border-border bg-card px-4 py-3">
          <div className="min-w-0">
            <p className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">Selected Event</p>
            <h2 className="truncate text-base font-semibold">{description.action}</h2>
            <p className="truncate text-xs text-muted-foreground">
              {subject
                ? `${entityKindLabel(subject.kind)} ${entityDisplay(subject)}`
                : 'No primary subject was proven.'}
            </p>
          </div>
          <button
            type="button"
            onClick={() => onOpenChange(false)}
            className="rounded px-2 py-1 text-xs text-muted-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            Close
          </button>
        </header>
        <div className="min-w-0 p-4">{content}</div>
      </aside>
    );
  }

  return (
    <Sheet open={event !== null} onOpenChange={onOpenChange}>
      <SheetContent className="flex w-full min-w-0 flex-col gap-0 overflow-hidden p-0 sm:max-w-xl">
        <SheetHeader>
          <SheetTitle>{description?.action ?? 'Event evidence'}</SheetTitle>
          <SheetDescription>
            {subject
              ? `${entityKindLabel(subject.kind)} ${entityDisplay(subject)}`
              : 'No primary subject was proven by this Event type.'}
          </SheetDescription>
        </SheetHeader>
        {content && (
          <div className="min-w-0 flex-1 overflow-y-auto overflow-x-hidden p-4">{content}</div>
        )}
      </SheetContent>
    </Sheet>
  );
}
