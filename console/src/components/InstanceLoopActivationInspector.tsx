import type { LoopHistory } from '@/api/client';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import type { LoopActivationSelection } from '@/lib/loopActivation';

function fmtDate(value: string | null | undefined): string {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

function coordinate(
  value: { loop_id: string; activation_id: string; iteration: number } | null | undefined,
): string {
  return value ? `${value.activation_id} · iteration ${value.iteration}` : '—';
}

export function InstanceLoopActivationInspector({
  history,
  selection,
  loadingPinnedActivation,
  canLoadOlder,
  loadingOlder,
  onSelectActivation,
  onFollowCurrent,
  onLoadOlder,
}: {
  history: LoopHistory;
  selection: LoopActivationSelection;
  loadingPinnedActivation: boolean;
  canLoadOlder: boolean;
  loadingOlder: boolean;
  onSelectActivation: (activationId: string) => void;
  onFollowCurrent: () => void;
  onLoadOlder: () => void;
}) {
  const selected = selection.selected;
  const turns = selected
    ? history.turns.filter((turn) => turn.activation_id === selected.activation_id)
    : [];
  const ignoredEvents = selected
    ? history.ignored_events.filter(
        (event) =>
          event.received?.activation_id === selected.activation_id ||
          event.current?.activation_id === selected.activation_id,
      )
    : [];

  return (
    <Card aria-label="Loop activation inspector">
      <CardHeader className="gap-3">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <CardDescription>Loop flight recorder</CardDescription>
            <CardTitle className="text-base">Activation inspector</CardTitle>
          </div>
          <Badge variant="outline">
            {selection.mode === 'pinned' ? 'Pinned' : 'Following current'}
          </Badge>
        </div>
        <div className="flex flex-wrap items-end gap-2">
          <label className="min-w-64 flex-1 space-y-1 text-xs text-muted-foreground">
            Activation
            <select
              aria-label="Loop activation"
              className="h-9 w-full rounded-md border border-input bg-background px-3 font-mono text-xs text-foreground shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              value={selected?.activation_id ?? ''}
              disabled={history.activations.length === 0}
              onChange={(event) => onSelectActivation(event.target.value)}
            >
              {history.activations.length === 0 && <option value="">No activations</option>}
              {history.activations.map((activation) => (
                <option key={activation.activation_id} value={activation.activation_id}>
                  {activation.name} · {activation.state} · iteration {activation.iteration} ·{' '}
                  {activation.activation_id}
                </option>
              ))}
            </select>
          </label>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={selection.mode === 'follow-current'}
            onClick={onFollowCurrent}
          >
            Follow current
          </Button>
        </div>
      </CardHeader>
      <CardContent className="space-y-6">
        {loadingPinnedActivation ? (
          <p className="text-sm text-muted-foreground">Loading pinned activation history…</p>
        ) : selected ? (
          <>
            <section aria-label="Activation facts" className="space-y-3">
              <dl className="grid gap-x-6 gap-y-3 sm:grid-cols-2 lg:grid-cols-4">
                {[
                  ['Region', `${selected.name} · ${selected.loop_id}`],
                  ['Activation', selected.activation_id],
                  ['Parent', selected.parent_activation_id ?? 'Root activation'],
                  ['Entry', selected.entry_member_id],
                  ['Current member', selected.current_member_id],
                  ['Iteration', `${selected.iteration} / ${selected.max_iterations}`],
                  ['State', selected.state],
                  ['Started', fmtDate(selected.started_at)],
                  ['Ended', fmtDate(selected.ended_at)],
                  [
                    'Cause',
                    selected.failure_reason ?? selected.terminal_provenance ?? '—',
                  ],
                ].map(([label, value]) => (
                  <div key={label} className="min-w-0 border-l-2 border-border pl-3">
                    <dt className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">
                      {label}
                    </dt>
                    <dd className="break-all font-mono text-xs text-foreground">{value}</dd>
                  </div>
                ))}
              </dl>

              <div className="grid gap-2 sm:grid-cols-2">
                <div className="rounded-md border border-border p-3 text-xs">
                  <span className="block font-medium text-muted-foreground">Replaces activation</span>
                  {selected.replaces_activation_id ? (
                    <button
                      type="button"
                      className="break-all font-mono text-left text-foreground underline underline-offset-2"
                      onClick={() => onSelectActivation(selected.replaces_activation_id!)}
                    >
                      {selected.replaces_activation_id}
                    </button>
                  ) : (
                    <span>—</span>
                  )}
                </div>
                <div className="rounded-md border border-border p-3 text-xs">
                  <span className="block font-medium text-muted-foreground">Recovery replacement</span>
                  {selected.replaced_by_activation_id ? (
                    <button
                      type="button"
                      className="break-all font-mono text-left text-foreground underline underline-offset-2"
                      onClick={() => onSelectActivation(selected.replaced_by_activation_id!)}
                    >
                      {selected.replaced_by_activation_id}
                    </button>
                  ) : (
                    <span>—</span>
                  )}
                </div>
              </div>
            </section>

            <section aria-label="Pinned activation lineage" className="space-y-2">
              <h3 className="text-sm font-medium">Recorded ancestor lineage</h3>
              <ol className="border-l-2 border-border pl-4">
                {selection.lineage.map((activation, index) => (
                  <li key={activation.activation_id} className="relative pb-3 last:pb-0">
                    <span className="absolute -left-[21px] top-1.5 size-2 rounded-full bg-foreground" />
                    <span className="block text-sm">
                      {index + 1}. {activation.name}
                    </span>
                    <code className="block break-all text-xs text-muted-foreground">
                      {activation.activation_id}
                    </code>
                  </li>
                ))}
              </ol>
            </section>

            <section aria-label="Activation turn history" className="space-y-2">
              <h3 className="text-sm font-medium">Turn history</h3>
              {turns.length === 0 ? (
                <p className="text-sm text-muted-foreground">No turns recorded for this activation.</p>
              ) : (
                <div className="overflow-x-auto rounded-md border border-border">
                  <table className="w-full text-left text-xs">
                    <thead className="bg-muted/40 text-muted-foreground">
                      <tr>
                        <th className="px-3 py-2 font-medium">Member</th>
                        <th className="px-3 py-2 font-medium">Iteration</th>
                        <th className="px-3 py-2 font-medium">Outcome</th>
                        <th className="px-3 py-2 font-medium">Control</th>
                        <th className="px-3 py-2 font-medium">Started</th>
                        <th className="px-3 py-2 font-medium">Ended</th>
                      </tr>
                    </thead>
                    <tbody>
                      {turns.map((turn) => (
                        <tr key={turn.turn_id} className="border-t border-border">
                          <td className="px-3 py-2 font-mono">{turn.member_id}</td>
                          <td className="px-3 py-2 tabular-nums">{turn.iteration}</td>
                          <td className="px-3 py-2">{turn.outcome}</td>
                          <td className="px-3 py-2">{turn.emitted_control || 'continue'}</td>
                          <td className="whitespace-nowrap px-3 py-2">{fmtDate(turn.started_at)}</td>
                          <td className="whitespace-nowrap px-3 py-2">{fmtDate(turn.ended_at)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>

            <section aria-label="Ignored activation audits" className="space-y-2">
              <h3 className="text-sm font-medium">Ignored execution audits</h3>
              {ignoredEvents.length === 0 ? (
                <p className="text-sm text-muted-foreground">
                  No ignored execution events for this activation.
                </p>
              ) : (
                <div className="space-y-2">
                  {ignoredEvents.map((event) => (
                    <article key={event.audit_id} className="rounded-md border border-border p-3 text-xs">
                      <div className="flex flex-wrap justify-between gap-2">
                        <strong>{event.event_kind}</strong>
                        <time className="text-muted-foreground">{fmtDate(event.received_at)}</time>
                      </div>
                      <p className="mt-1">{event.reason}</p>
                      <dl className="mt-2 grid gap-1 font-mono text-[11px] text-muted-foreground sm:grid-cols-2">
                        <div>
                          <dt>Received</dt>
                          <dd className="break-all">{coordinate(event.received)}</dd>
                        </div>
                        <div>
                          <dt>Current</dt>
                          <dd className="break-all">{coordinate(event.current)}</dd>
                        </div>
                      </dl>
                    </article>
                  ))}
                </div>
              )}
            </section>
          </>
        ) : (
          <p className="text-sm text-muted-foreground">No Loop activation has been recorded.</p>
        )}

        {canLoadOlder && (
          <Button type="button" variant="outline" size="sm" disabled={loadingOlder} onClick={onLoadOlder}>
            {loadingOlder ? 'Loading older history…' : 'Load older history'}
          </Button>
        )}
      </CardContent>
    </Card>
  );
}
