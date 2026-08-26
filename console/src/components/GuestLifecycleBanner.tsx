import { ArrowRight, Clock3, ShieldAlert } from 'lucide-react';
import { Link } from 'react-router-dom';
import { useTenantLifecycle } from '@/contexts/TenantLifecycleContext';
import { cn } from '@/lib/utils';

const dateFormatter = new Intl.DateTimeFormat(undefined, {
  dateStyle: 'medium',
  timeStyle: 'short',
});

function deadline(value: string | null | undefined) {
  if (!value) return 'Unavailable';
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? 'Unavailable' : dateFormatter.format(parsed);
}

const lifecycleCopy = {
  active: {
    eyebrow: 'Guest session active',
    detail: 'New work remains available until the fixed lease deadline.',
    tone: 'border-emerald-500/40 bg-emerald-500/5',
    marker: 'bg-emerald-500',
  },
  draining: {
    eyebrow: 'Guest session draining',
    detail: 'New changes are closed. Existing work may finish until the drain deadline; local definitions, archives, Logs, and history remain available.',
    tone: 'border-amber-500/50 bg-amber-500/5',
    marker: 'bg-amber-500',
  },
  expired: {
    eyebrow: 'Guest session expired',
    detail: 'Remote mutation is fenced. Local definitions, archives, Logs, and history remain available.',
    tone: 'border-destructive/45 bg-destructive/5',
    marker: 'bg-destructive',
  },
  unavailable: {
    eyebrow: 'Guest lifecycle unavailable',
    detail: 'Mutation controls stay closed until the local lifecycle projection is readable.',
    tone: 'border-muted-foreground/35 bg-muted/40',
    marker: 'bg-muted-foreground',
  },
} as const;

export function GuestLifecycleBanner() {
  const { isGuest, lifecycle, tenant } = useTenantLifecycle();
  if (!isGuest || !lifecycle || !tenant) return null;

  const copy = lifecycleCopy[lifecycle];
  return (
    <section
      aria-label="Guest Tenant lifecycle"
      className={cn('relative overflow-hidden border-b px-6 py-3', copy.tone)}
    >
      <span className={cn('absolute inset-y-0 left-0 w-1', copy.marker)} aria-hidden />
      <div className="flex flex-wrap items-center gap-x-7 gap-y-2 pl-1 text-sm">
        <div className="min-w-56">
          <p className="flex items-center gap-2 font-semibold">
            <ShieldAlert size={15} aria-hidden />
            {copy.eyebrow}
          </p>
          <p className="mt-0.5 text-xs text-muted-foreground">{copy.detail}</p>
        </div>
        <dl className="flex flex-wrap gap-x-6 gap-y-1 text-xs">
          <div>
            <dt className="text-muted-foreground">Lease closes</dt>
            <dd className="mt-0.5 flex items-center gap-1.5 font-mono tabular-nums">
              <Clock3 size={12} aria-hidden />
              <time dateTime={tenant.lease_deadline ?? undefined}>
                {deadline(tenant.lease_deadline)}
              </time>
            </dd>
          </div>
          <div>
            <dt className="text-muted-foreground">Drain ends</dt>
            <dd className="mt-0.5 font-mono tabular-nums">
              <time dateTime={tenant.drain_deadline ?? undefined}>
                {deadline(tenant.drain_deadline)}
              </time>
            </dd>
          </div>
        </dl>
        {lifecycle === 'expired' && (
          <Link
            to="/settings"
            className="ml-auto inline-flex items-center gap-1 font-medium text-foreground underline-offset-4 hover:underline"
          >
            Start fresh or sign up
            <ArrowRight size={14} aria-hidden />
          </Link>
        )}
      </div>
    </section>
  );
}
