import { Focus, Minus, Plus, ScanSearch } from 'lucide-react';
import type { ReactNode } from 'react';
import { GraphGateGlyph, type GraphGateKind } from '@/components/GraphGateGlyph';
import { TaskKindMarker } from '@/components/TaskKindMarker';
import type { GraphCameraController } from '@/hooks/useGraphCamera';
import { formatRoutingValue, type RoutingVariableAlias } from '@/lib/predicateBranches';
import { taskLifecyclePaint, type TaskLifecycleFacts } from '@/lib/taskLifecycle';
import { taskTypeView } from '@/lib/taskType';

export interface GraphFreshness {
  updatedAt: number;
  now: number;
  errorLabel?: string | null;
  refreshing?: boolean;
  settledState?: string | null;
  onRetry?: () => void;
}

interface GraphChromeProps {
  camera: GraphCameraController;
  routingAliases: readonly RoutingVariableAlias[];
  containmentBreadcrumbs?: ReactNode;
  selectionNotice?: string | null;
  freshness?: GraphFreshness;
}

const LIFECYCLE_SAMPLES: readonly { label: string; facts: TaskLifecycleFacts }[] = [
  { label: 'Never minted', facts: {} },
  { label: 'Scheduled / parked', facts: { state: 'Scheduled' } },
  { label: 'Running', facts: { state: 'Running' } },
  { label: 'Completed', facts: { state: 'Completed' } },
  { label: 'Failed / killed / timed out', facts: { state: 'Failed' } },
  { label: 'Cancelled', facts: { state: 'Cancelled' } },
  { label: 'Ghost', facts: { ghost: true, ground: 'Success' } },
  { label: 'Carried', facts: { preGrounded: true } },
];

const TASK_KINDS = ['RegularTask', 'SensorTask', 'ShadowTask'] as const;
const GATE_KINDS: readonly { kind: GraphGateKind; label: string }[] = [
  { kind: 'signal', label: 'Signal' },
  { kind: 'timer', label: 'Timer' },
  { kind: 'predicate', label: 'Predicate' },
];

function relativeSnapshotAge(updatedAt: number, now: number): string {
  const seconds = Math.max(0, Math.floor((now - updatedAt) / 1_000));
  if (seconds < 5) return 'just now';
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  return `${hours}h ago`;
}

function FreshnessStatus({ freshness }: { freshness: GraphFreshness }) {
  if (freshness.settledState) {
    return (
      <span className="hg-freshness is-settled" role="status" data-freshness="settled">
        Settled · {freshness.settledState}
      </span>
    );
  }

  if (freshness.errorLabel) {
    return (
      <span className="hg-freshness is-stale" role="status" data-freshness="stale">
        Stale · {freshness.errorLabel}
        {freshness.onRetry && (
          <button type="button" onClick={freshness.onRetry}>Retry</button>
        )}
      </span>
    );
  }

  return (
    <span
      className="hg-freshness"
      role="status"
      data-freshness="updated"
      aria-busy={freshness.refreshing || undefined}
    >
      Updated {relativeSnapshotAge(freshness.updatedAt, freshness.now)}
    </span>
  );
}

function GraphLegend({ routingAliases }: { routingAliases: readonly RoutingVariableAlias[] }) {
  return (
    <details className="hg-legend">
      <summary>Legend</summary>
      <div className="hg-legend-sheet" aria-label="Graph Legend">
        <section>
          <h3>Task state</h3>
          <ul>
            {LIFECYCLE_SAMPLES.map(({ label, facts }) => {
              const paint = taskLifecyclePaint(facts, 0, true);
              return (
                <li key={label} data-legend-state={paint.key}>
                  <span
                    className="hg-legend-state"
                    style={{ '--tok': paint.tokenVar } as React.CSSProperties}
                    aria-hidden
                  />
                  <span>{label}</span>
                </li>
              );
            })}
          </ul>
        </section>
        <section>
          <h3>Task kind</h3>
          <ul>
            {TASK_KINDS.map((raw) => {
              const view = taskTypeView(raw);
              return (
                <li key={raw}>
                  {view.graphIcon ? <TaskKindMarker view={view} /> : <span>{view.label}</span>}
                </li>
              );
            })}
          </ul>
        </section>
        <section>
          <h3>Gate</h3>
          <ul>
            {GATE_KINDS.map(({ kind, label }) => (
              <li key={kind} className={`hg-gate-${kind}`}>
                <GraphGateGlyph kind={kind} />
                <span>{label}</span>
              </li>
            ))}
          </ul>
        </section>
        <section>
          <h3>Routing aliases</h3>
          {routingAliases.length === 0 ? (
            <p>None in this Workflow.</p>
          ) : (
            <dl>
              {routingAliases.map((entry) => (
                <div key={entry.alias}>
                  <dt>{entry.alias}</dt>
                  <dd>
                    {entry.name}
                    {entry.currentValue !== undefined
                      ? ` · ${formatRoutingValue(entry.currentValue, false)}`
                      : ''}
                  </dd>
                </div>
              ))}
            </dl>
          )}
        </section>
        <p className="hg-legend-routing">Solid routes carry ordinary flow. Dashed amber lanes identify legacy Loops.</p>
      </div>
    </details>
  );
}

export function GraphChrome({
  camera,
  routingAliases,
  containmentBreadcrumbs,
  selectionNotice,
  freshness,
}: GraphChromeProps) {
  return (
    <div className="hg-chrome" data-graph-chrome>
      {containmentBreadcrumbs}
      <div className="hg-camera-controls" role="toolbar" aria-label="Graph camera">
        <button type="button" onClick={camera.zoomOut} aria-label="Zoom out" title="Zoom out">
          <Minus size={14} aria-hidden />
        </button>
        <button type="button" onClick={camera.zoomIn} aria-label="Zoom in" title="Zoom in">
          <Plus size={14} aria-hidden />
        </button>
        <button type="button" onClick={camera.fit} title="Return to measured-width fit">
          <Focus size={14} aria-hidden />
          Fit / Reset
        </button>
        <button
          type="button"
          onClick={camera.fitSelection}
          disabled={!camera.canFitSelection}
          title="Frame the selected subject with surrounding context"
        >
          <ScanSearch size={14} aria-hidden />
          Fit selection
        </button>
      </div>
      <div className="hg-chrome-facts">
        {freshness && <FreshnessStatus freshness={freshness} />}
        {selectionNotice && (
          <span className="hg-selection-notice" role="status">{selectionNotice}</span>
        )}
      </div>
      <GraphLegend routingAliases={routingAliases} />
    </div>
  );
}
