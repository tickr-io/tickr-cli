import { useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Braces, Hash } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle, CardDescription } from '@/components/ui/card';
import {
  buildInstanceGraphModel,
  type LiveGateBadge,
  type LiveEdgeView,
} from '@/lib/instanceGraph';
import {
  appliedPatchMarker,
  buildVersionHistory,
  computeDelta,
  currentVersion,
  graphForVersion,
  type VersionDelta,
  type VersionEntry,
} from '@/lib/patchHistory';
import { computeGraphLayout, type RingLayout } from '@/lib/graphLayout';
import {
  GATE_STATE_TOKEN,
  TOKEN_VAR,
  resolvedGateState,
} from '@/api/normalize';
import { useMeasuredWidth } from '@/lib/useMeasuredWidth';
import type { InstanceSnapshot } from '@/api/client';
import { TaskKindMarker } from '@/components/TaskKindMarker';
import { taskLifecyclePaint } from '@/lib/taskLifecycle';
import { taskTypeView } from '@/lib/taskType';
import {
  buildGraphInteractionModel,
  graphSelectionEmphasis,
  graphSubjectKey,
  sameGraphSelection,
  type GraphLoopInteractionFacts,
  type GraphSelectionSubject,
  type GraphSemanticSubject,
  type GraphTaskInteractionFacts,
} from '@/lib/graphSelection';
import { GraphInspector, GraphSemanticFocusOrder } from '@/components/GraphSelectionUI';
import { useGraphInteraction } from '@/hooks/useGraphInteraction';
import { formatLoopControlFact } from '@/lib/loopLane';
import { GraphChrome, type GraphFreshness } from '@/components/GraphChrome';
import { GraphGateGlyph } from '@/components/GraphGateGlyph';
import { useGraphCamera } from '@/hooks/useGraphCamera';
import { isTerminalInstanceState } from '@/lib/instancePolling';

const cx = (...a: (string | false | null | undefined)[]) => a.filter(Boolean).join(' ');


// The reserved legacy control variable is implicit only after the complete
// compiled Loop shape has been proven; malformed candidates retain Gate paint.
const LOOP_CONTROL = 'loop_control';



/** Gate chip with live state, on the same fill grammar as the nodes: a resolved
 * gate fills its pill from the shared gate-state→token table — solid once
 * satisfied/rejected/cancelled, a lighter partial tint while merely dispatched
 * (all sources grounded-success, run parked on it) plus a loud pulse. An idle
 * gate keeps its bare kind hue with no fill. The label carries the state word so
 * Rejected and Cancelled (same red token) read distinctly. */
function LiveGateChip({ gate }: { gate: LiveGateBadge }) {
  const stateLabel = gate.state.toLowerCase();
  const resolved = resolvedGateState(gate.state);
  const tokenVar = resolved ? TOKEN_VAR[GATE_STATE_TOKEN[resolved]] : undefined;
  const solidGate = resolved != null && resolved !== 'dispatched';
  const style = tokenVar
    ? { background: `hsl(${tokenVar} / ${solidGate ? '.2' : '.12'})` }
    : undefined;
  return (
    <span
      className={cx(
        'hg-gate',
        `hg-gate-${gate.kind}`,
        resolved === 'dispatched' && 'hg-gate-dispatched',
      )}
      data-gate-kind={gate.kind}
      data-gate-state={gate.state}
      style={style}
      title={`${gate.label} — ${gate.state}`}
    >
      <GraphGateGlyph kind={gate.kind} />
      <span className="hg-gate-label">
        {gate.label}
        {stateLabel !== 'idle' ? ` · ${stateLabel}` : ''}
      </span>
    </span>
  );
}

/** Compact wall-clock (local HH:MM) for a timeline pill; the full timestamp
 * rides the pill's title so nothing is lost. */
function fmtClock(iso: string | undefined): string {
  if (!iso) return '';
  const d = new Date(iso);
  return Number.isNaN(d.getTime())
    ? ''
    : d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

/**
 * Version navigator. Selecting a retained version paints its stored graph and
 * locates the producing Patch with the canonical stitched-HyperEdge mark.
 * A null selection returns to the current live snapshot.
 */
function PatchHistoryTimeline({
  history,
  current,
  selected,
  onSelect,
}: {
  history: VersionEntry[];
  current: number;
  selected: number | null;
  onSelect: (v: number | null) => void;
}) {
  return (
    <div className="hg-timeline" role="group" aria-label="Patch history">
      {history.map((e, i) => {
        const active = selected === e.version;
        return (
          <div key={e.version} className="hg-tl-seg">
            {i > 0 && <span className="hg-tl-arrow" aria-hidden>→</span>}
            <button
              type="button"
              data-tl-version={e.version}
              data-active={active ? 'true' : undefined}
              aria-pressed={active}
              // Re-clicking the active pill returns to the plain live view.
              onClick={() => onSelect(active ? null : e.version)}
              className={cx('hg-tl-pill', active && 'is-active', e.pristine && 'is-pristine')}
              title={
                e.pristine
                  ? 'Pristine graph — the shape the instance spawned with'
                  : `v${e.priorVersion} → v${e.version} · ${e.operation}${e.provenance ? ` · ${e.provenance}` : ''}${e.reason ? ` · ${e.reason}` : ''}`
              }
            >
              <span className="hg-tl-ver">
                v{e.version}
                {e.version === current && <span className="hg-tl-tip">live</span>}
              </span>
              <span className="hg-tl-op">{e.operation}</span>
              {!e.pristine && (
                <span className="hg-tl-meta">
                  {e.provenance && (
                    <span className={cx('hg-tl-prov', `is-${e.provenance}`)}>{e.provenance}</span>
                  )}
                  {e.appliedAt && <span className="hg-tl-time tabular-nums">{fmtClock(e.appliedAt)}</span>}
                </span>
              )}
            </button>
          </div>
        );
      })}
    </div>
  );
}

/**
 * Live Flow painter over the same normalized topology and layout result as the
 * static graph. Runtime Task, Gate, traversal, and elapsed-time facts alter
 * paint only. Predicate decisions retain each arm's substrate edge identity,
 * and retained versions reuse the canonical neutral applied-Patch mark.
 */
export function InstanceGraphTab({
  snapshot,
  selectedVersion = null,
  onSelectVersion,
  freshness,
}: {
  snapshot: InstanceSnapshot;
  selectedVersion?: number | null;
  onSelectVersion?: (v: number | null) => void;
  freshness?: Omit<GraphFreshness, 'now' | 'settledState'>;
}) {
  const history = useMemo(() => buildVersionHistory(snapshot), [snapshot]);
  const current = currentVersion(snapshot);
  const hasHistory = history.length > 1;
  const selectVersion = onSelectVersion ?? (() => {});

  // Which graph the tab paints: the live graph by default (and for the current
  // version), or a past version's retained snapshot. A legacy patched instance
  // may lack v0; `undefined` keeps that absence honest rather than fabricating
  // a shape by replaying Patch records.
  const renderGraph =
    selectedVersion == null ? snapshot.graph : graphForVersion(snapshot, selectedVersion);
  const pristineUnavailable = selectedVersion != null && renderGraph === undefined;
  const delta: VersionDelta | null = useMemo(
    () => (selectedVersion == null ? null : computeDelta(snapshot, selectedVersion)),
    [snapshot, selectedVersion],
  );

  // An empty graph keeps the layout hooks below total when the selected version
  // has no retained snapshot; the render branches to the note before drawing.
  const model = useMemo(
    () => buildInstanceGraphModel(snapshot, renderGraph ?? { start: '', end: '', nodes: [], edges: [] }),
    [snapshot, renderGraph],
  );
  const navigate = useNavigate();
  const [showCodes, setShowCodes] = useState(false);

  const anyRunning = model.tasks.some((task) => task.running);
  const settledState = isTerminalInstanceState(snapshot.state) ? snapshot.state : null;
  const mountedAt = useRef(Date.now()).current;
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!anyRunning && settledState) return;
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, [anyRunning, settledState]);
  const reducedMotion =
    typeof window !== 'undefined'
    && window.matchMedia?.('(prefers-reduced-motion: reduce)').matches === true;

  const graphHost = useRef<HTMLDivElement>(null);
  const measuredWidth = useMeasuredWidth(graphHost);
  const layout = useMemo(
    () => computeGraphLayout({ topology: model.topology, measuredWidth }),
    [measuredWidth, model.topology],
  );
  const {
    pos,
    width,
    height,
    internalSeg,
    rings,
    edgeRoutes,
    routes,
    predicateDecisions,
    diagnostics,
  } = layout;
  const taskLifecycleById = useMemo(
    () => new Map(
      model.tasks.map((task) => [
        task.id,
        taskLifecyclePaint(
          {
            state: task.state,
            cancelReason: task.cancelReason,
            startedAt: task.startedAt,
            completedAt: task.completedAt,
            transitions: task.transitions,
            ghost: task.ghost,
            preGrounded: task.preGrounded,
            ground: task.ground,
          },
          now,
          reducedMotion,
        ),
      ]),
    ),
    [model.tasks, now, reducedMotion],
  );
  const taskInteractionFacts = useMemo(
    () => new Map<string, GraphTaskInteractionFacts>(
      model.tasks.map((task) => {
        const lifecycle = taskLifecycleById.get(task.id);
        return [
          task.id,
          {
            state: lifecycle?.label,
            reason: task.cancelReason,
            time: lifecycle?.timeLabel ?? undefined,
            execution: task.taskInstanceId ? `Task instance ${task.taskInstanceId}` : 'Never minted',
            destination: task.taskInstanceId
              ? `/workflows/${snapshot.workflow_id}/instances/${snapshot.id}/tasks/${task.taskInstanceId}`
              : undefined,
          },
        ];
      }),
    ),
    [model.tasks, snapshot.id, snapshot.workflow_id, taskLifecycleById],
  );
  const loopInteractionFacts = useMemo(
    () => new Map<string, GraphLoopInteractionFacts>(
      rings.map((ring) => {
        const memberTasks = ring.members
          .map((member) => model.tasks.find((task) => task.id === member))
          .filter((task) => task != null);
        const normalized = memberTasks.map((task) => ({
          state: task.state?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
          reason: task.cancelReason?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
        }));
        let terminalCause: GraphLoopInteractionFacts['terminalCause'];
        if (normalized.some(({ state, reason }) => state === 'timedout' || reason === 'timeout')) {
          terminalCause = 'timed out';
        } else if (normalized.some(({ state }) => state === 'failed' || state === 'killed')) {
          terminalCause = 'failed';
        } else if (normalized.some(({ state }) => state === 'cancelled')) {
          terminalCause = 'cancelled';
        } else if (
          normalized.length === ring.members.length
          && normalized.every(({ state }) => state === 'completed')
        ) {
          terminalCause = 'done';
        }
        const turn = Math.max(
          0,
          ...ring.edgeIds.map(
            (id) => model.edges.find((edge) => edge.id === id)?.turns ?? 0,
          ),
        ) || undefined;
        return [ring.id, { turn, terminalCause }];
      }),
    ),
    [model.edges, model.tasks, rings],
  );
  const interactionModel = useMemo(
    () => buildGraphInteractionModel(model.topology, {
      mode: 'live',
      taskFacts: taskInteractionFacts,
      loopFacts: loopInteractionFacts,
    }),
    [loopInteractionFacts, model.topology, taskInteractionFacts],
  );
  const interaction = useGraphInteraction(interactionModel);
  const camera = useGraphCamera(measuredWidth, layout, interaction.selectedDescriptor);
  const graphFreshness: GraphFreshness = {
    updatedAt: freshness?.updatedAt ?? mountedAt,
    now,
    errorLabel: freshness?.errorLabel,
    refreshing: freshness?.refreshing,
    settledState,
    onRetry: freshness?.onRetry,
  };
  const activateSubject = (subject: GraphSemanticSubject) => {
    if (subject.destination) navigate(subject.destination);
  };

  if (model.tasks.length === 0 && !hasHistory) {
    return (
      <Card>
        <CardContent className="space-y-2 p-6 text-sm text-muted-foreground">
          <p>No instance graph to display.</p>
          {diagnostics.map((item, index) => (
            <p key={`${item.code}:${item.subjectId ?? index}`} role="status">{item.message}</p>
          ))}
        </CardContent>
      </Card>
    );
  }

  const { nodeIds: activeNodes, edgeIds: activeEdges } = graphSelectionEmphasis(
    interactionModel,
    interaction.activeSubject,
  );
  const hasSelection = interaction.activeSubject != null;
  const dimNode = (id: string) => hasSelection && !activeNodes.has(id);
  const dimEdge = (id: string) => hasSelection && !activeEdges.has(id);
  const ringActive = (ring: RingLayout) =>
    (interaction.activeSubject?.kind === 'loop-lane'
      && interaction.activeSubject.id === ring.id)
    || ring.edgeIds.some((id) => activeEdges.has(id));
  const ringDim = (ring: RingLayout) => hasSelection && !ringActive(ring);
  const decisionEdgeIds = new Set(
    predicateDecisions.flatMap((decision) => decision.arms.map((arm) => arm.edgeId)),
  );
  const decisionBySourceRoute = new Map(
    predicateDecisions.map((decision) => [decision.sourceRouteId, decision]),
  );
  const decisionArmByRoute = new Map(
    predicateDecisions.flatMap((decision) =>
      decision.arms.map((arm) => [arm.edgeId, { decision, arm }] as const),
    ),
  );
  const routingAliasByName = new Map(
    model.routingAliases.map((entry) => [entry.name, entry.alias]),
  );
  const edgeById = new Map(model.edges.map((edge) => [edge.id, edge]));
  const edgeMid = (edge: LiveEdgeView): { x: number; y: number } | undefined =>
    edgeRoutes.get(edge.id)?.mid;
  const ringMemberIds = new Set(rings.flatMap((ring) => ring.members));
  const projectedLoopEdgeIds = new Set(rings.flatMap((ring) => ring.edgeIds));
  const loopFactsById = new Map(rings.map((ring) => {
    const memberTasks = ring.members
      .map((member) => model.tasks.find((task) => task.id === member))
      .filter((task) => task != null);
    const normalizedStates = memberTasks.map((task) => ({
      task,
      state: task.state?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
      reason: task.cancelReason?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
    }));
    let terminalCause: 'done' | 'failed' | 'cancelled' | 'timed out' | undefined;
    if (normalizedStates.some(({ state, reason }) =>
      state === 'timedout' || reason === 'timeout'
    )) {
      terminalCause = 'timed out';
    } else if (normalizedStates.some(({ state }) => state === 'failed' || state === 'killed')) {
      terminalCause = 'failed';
    } else if (normalizedStates.some(({ state }) => state === 'cancelled')) {
      terminalCause = 'cancelled';
    } else if (
      normalizedStates.length === ring.members.length
      && normalizedStates.every(({ state }) => state === 'completed')
    ) {
      terminalCause = 'done';
    }
    const turns = Math.max(
      0,
      ...ring.edgeIds.map((id) => edgeById.get(id)?.turns ?? 0),
    ) || undefined;
    const currentSegmentId = terminalCause == null
      ? ring.edgeIds.find((id) => {
          const edge = edgeById.get(id);
          const target = edge && model.tasks.find((task) => task.id === edge.to);
          const targetState = target?.state
            ?.toLowerCase()
            .replaceAll('_', '')
            .replaceAll(' ', '');
          return edge?.frontier === true
            || targetState === 'running'
            || targetState === 'inprogress'
            || edge?.gates.some((gate) => {
              const state = gate.state.toLowerCase().replaceAll('_', '').replaceAll(' ', '');
              return state === 'dispatched' || state === 'satisfied';
            }) === true;
        })
      : undefined;
    return [ring.id, { turns, terminalCause, currentSegmentId }] as const;
  }));

  const patchRegionPoints = delta
    ? [
        ...[...delta.addedNodes].map((id) => pos[id]),
        ...[...delta.addedEdges].map(
          (id) => edgeRoutes.get(id)?.mid ?? pos[`junction:${id}`],
        ),
        ...delta.ghostEdges.flatMap((edge) => [pos[edge.from], pos[edge.to]]),
      ].filter((point): point is { x: number; y: number } => point != null)
    : [];
  const patchMarkerPoint =
    selectedVersion != null && delta
      ? {
          x: patchRegionPoints.length > 0
            ? patchRegionPoints.reduce((sum, point) => sum + point.x, 0) / patchRegionPoints.length
            : width / 2,
          y: patchRegionPoints.length > 0
            ? Math.max(16, Math.min(...patchRegionPoints.map((point) => point.y)) - 30)
            : 16,
        }
      : null;
  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between space-y-0 gap-4">
        <div className="space-y-1.5">
          <CardTitle className="text-base">Graph</CardTitle>
          <CardDescription>
            The instance hypergraph, live: a node’s fill is its state colour; a running task
            animates and ticks elapsed time, gate chips carry live gate state. Updates ride the 5s
            snapshot poll.
          </CardDescription>
        </div>
        <button
          type="button"
          role="switch"
          aria-checked={showCodes}
          data-state={showCodes ? 'on' : 'off'}
          onClick={() => setShowCodes((v) => !v)}
          title="Overlay each node's and edge's identity code — the short handle you name when authoring a patch"
          className={cx('hg-codetoggle', showCodes && 'is-on')}
        >
          <Hash size={13} aria-hidden />
          Identity codes
        </button>
      </CardHeader>
      <CardContent>
        <GraphChrome
          camera={camera}
          routingAliases={model.routingAliases}
          selectionNotice={interaction.dismissalReason}
          freshness={graphFreshness}
        />
        {/* Evolution navigator — only when the instance has been patched. */}
        {hasHistory && (
          <PatchHistoryTimeline
            history={history}
            current={current}
            selected={selectedVersion}
            onSelect={selectVersion}
          />
        )}
        {pristineUnavailable ? (
          <div className="hg-pristine-note">
            This instance has no retained v{selectedVersion} snapshot. It predates pristine graph
            capture, so there is no stored graph to load directly. Pick v
            {history.find((e) => !e.pristine)?.version ?? 1} or later to see the graph and its delta.
          </div>
        ) : (
          <>
          <GraphSemanticFocusOrder
            model={interactionModel}
            interaction={interaction}
            onActivate={activateSubject}
          />

        <div
          ref={graphHost}
          className="hg-viewport"
          data-measured-width={measuredWidth}
          data-camera-scale={camera.camera.scale}
          data-camera-x={camera.camera.x}
          data-camera-y={camera.camera.y}
          style={{ height: camera.viewportHeight }}
          {...camera.pointerHandlers}
        >
          <div
            className="hg-canvas"
            style={{
              width,
              height,
              transform: `translate(${camera.camera.x}px, ${camera.camera.y}px) scale(${camera.camera.scale})`,
            }}
          >
            <svg className="hg-edges" width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
              <defs>
                <marker id="ihg-ah" markerWidth="9" markerHeight="9" refX="7" refY="4.5" orient="auto">
                  <path d="M1 1 L7 4.5 L1 8" fill="none" stroke="hsl(var(--muted-foreground))" strokeWidth="1.5" />
                </marker>
                <marker id="ihg-ah-a" markerWidth="9" markerHeight="9" refX="7" refY="4.5" orient="auto">
                  <path d="M1 1 L7 4.5 L1 8" fill="none" stroke="hsl(var(--primary))" strokeWidth="1.5" />
                </marker>
              </defs>
              {[...routes.values()].map((route) => {
                const decision = decisionBySourceRoute.get(route.id);
                const arm = decisionArmByRoute.get(route.id);
                const hyperEdgeSubject: GraphSelectionSubject = interactionModel.byKey.has(
                  `hyperedge:${route.hyperEdgeId}`,
                )
                  ? { kind: 'hyperedge', id: route.hyperEdgeId }
                  : { kind: 'route', id: route.hyperEdgeId };
                const subject: GraphSelectionSubject = decision
                  ? { kind: 'predicate-decision', id: decision.id }
                  : arm
                    ? { kind: 'predicate-arm', id: arm.arm.edgeId }
                    : hyperEdgeSubject;
                return (
                  <path
                    key={`${route.id}-hit`}
                    data-hit-path={route.id}
                    data-graph-subject={graphSubjectKey(subject)}
                    d={route.hitPath}
                    fill="none"
                    stroke="transparent"
                    strokeWidth={route.hitWidth}
                    pointerEvents="stroke"
                    role="button"
                    tabIndex={-1}
                    aria-label={
                      interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                    }
                    onMouseEnter={() => interaction.preview(subject)}
                    onMouseLeave={() => interaction.restorePreview(subject)}
                    onClick={(event) => {
                      event.stopPropagation();
                      interaction.select(subject);
                    }}
                  />
                );
              })}
              {/* One selectable semantic Loop lane. Runtime state may strengthen
                  one real segment; it never changes the geometry. */}
              {rings.map((ring) => {
                const facts = loopFactsById.get(ring.id)!;
                const subject: GraphSelectionSubject = { kind: 'loop-lane', id: ring.id };
                const selectedLane = sameGraphSelection(interaction.selected, subject);
                const emphasizedLane = sameGraphSelection(interaction.activeSubject, subject);
                return (
                  <g
                    key={`loop-${ring.id}`}
                    data-loop-lane={ring.id}
                    data-loop-silhouette={ring.silhouette}
                    data-selected={selectedLane ? 'true' : undefined}
                    opacity={ringDim(ring) ? 0.3 : 1}
                  >
                    <path
                      data-loop-hit={ring.id}
                      data-graph-subject={graphSubjectKey(subject)}
                      d={ring.hitPath}
                      fill="none"
                      stroke="transparent"
                      strokeWidth={12}
                      pointerEvents="stroke"
                      role="button"
                      tabIndex={-1}
                      aria-label={
                        interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                      }
                      onMouseEnter={() => interaction.preview(subject)}
                      onMouseLeave={() => interaction.restorePreview(subject)}
                      onClick={(event) => {
                        event.stopPropagation();
                        interaction.select(subject);
                      }}
                    />
                    {ring.segments.map((segment) => {
                      const current = facts.currentSegmentId === segment.edgeId;
                      const stroke = current
                        ? 'hsl(var(--info))'
                        : 'hsl(var(--warning) / .7)';
                      return (
                        <path
                          key={segment.edgeId}
                          data-loop-segment={segment.edgeId}
                          data-current-segment={current ? 'true' : undefined}
                          data-route-style="legacy-loop"
                          d={segment.path}
                          fill="none"
                          stroke={stroke}
                          strokeWidth={emphasizedLane || current ? 2 : 1.5}
                          strokeDasharray={current ? undefined : '4 3'}
                        />
                      );
                    })}
                    {ring.chevrons.map((chevron, index) => (
                      <path
                        key={index}
                        data-loop-dir="true"
                        d="M -3 -4.5 L 3 0 L -3 4.5"
                        fill="none"
                        stroke="hsl(var(--warning) / .8)"
                        strokeWidth={2}
                        strokeLinecap="round"
                        strokeLinejoin="round"
                        transform={`translate(${chevron.x} ${chevron.y}) rotate(${chevron.rotDeg})`}
                      />
                    ))}
                  </g>
                );
              })}
              {/* A qualifying equality fork routes through one layout-only
                  predicate rhombus. Every arm keeps its live substrate facts. */}
              {predicateDecisions.map((decision) => {
                const sourceRoute = routes.get(decision.sourceRouteId);
                if (!sourceRoute) return null;
                const sourceActive = activeEdges.has(decision.sourceRouteId);
                return (
                  <g
                    key={decision.id}
                    data-predicate-decision-routes={decision.routingVar}
                    opacity={dimEdge(decision.sourceRouteId) ? 0.3 : 1}
                  >
                    <path
                      data-decision-source={decision.id}
                      data-route-style="solid"
                      d={sourceRoute.path}
                      fill="none"
                      stroke="hsl(var(--muted-foreground) / .55)"
                      strokeWidth={sourceActive ? 2.5 : 1.5}
                      markerEnd="url(#ihg-ah)"
                    />
                    {decision.arms.map((arm) => {
                      const route = routes.get(arm.edgeId);
                      const edge = edgeById.get(arm.edgeId);
                      if (!route) return null;
                      const armActive = activeEdges.has(arm.edgeId);
                      const stroke = edge?.frontier
                        ? 'hsl(var(--foreground) / .85)'
                        : 'hsl(var(--muted-foreground) / .55)';
                      return (
                        <path
                          key={arm.edgeId}
                          data-edge={arm.edgeId}
                          data-decision-arm={arm.label}
                          data-route-style="solid"
                          data-frontier={edge?.frontier ? 'true' : undefined}
                          data-active={armActive ? 'true' : undefined}
                          d={route.path}
                          fill="none"
                          stroke={stroke}
                          strokeWidth={armActive ? 2.5 : edge?.frontier ? 2 : 1.5}
                          markerEnd="url(#ihg-ah)"
                        />
                      );
                    })}
                  </g>
                );
              })}
              {/* Ordinary and HyperEdge routes remain solid. Dashed strokes
                  are reserved exclusively for legacy Loop lanes. */}
              {model.edges.map((edge) => {
                if (decisionEdgeIds.has(edge.id)) return null;
                const fold = internalSeg.get(edge.id);
                const seg = fold ?? edgeRoutes.get(edge.id);
                if (!seg || !seg.path) return null;
                const active = activeEdges.has(edge.id);
                const projectedLoop = projectedLoopEdgeIds.has(edge.id);
                const stroke = projectedLoop
                  ? 'hsl(var(--warning) / .7)'
                  : edge.frontier
                    ? 'hsl(var(--foreground) / .85)'
                    : 'hsl(var(--muted-foreground) / .55)';
                return (
                  <path
                    key={edge.id}
                    data-edge={edge.id}
                    data-serp-kind={fold?.serpKind}
                    data-route-style={projectedLoop ? 'legacy-loop' : 'solid'}
                    data-loop={projectedLoop ? 'true' : undefined}
                    data-frontier={edge.frontier ? 'true' : undefined}
                    data-active={active ? 'true' : undefined}
                    d={seg.path}
                    fill="none"
                    stroke={stroke}
                    strokeWidth={active ? 2.5 : edge.frontier ? 2 : 1.5}
                    strokeOpacity={dimEdge(edge.id) ? 0.3 : 1}
                    strokeDasharray={projectedLoop ? '4 3' : undefined}
                    markerEnd="url(#ihg-ah)"
                  />
                );
              })}
            </svg>

            {/* gate badges on 1→1 edges. A loop back-edge's gate is the reserved
                `loop_control == continue` — continue is the default, so DC-0018
                drops it: the ring turning already says "continue". The one
                explicit loop gate (`== done`) rides the exit junction below. */}
            {model.edges.map((edge) => {
              if (
                decisionEdgeIds.has(edge.id)
                || edge.gates.length === 0
                || projectedLoopEdgeIds.has(edge.id)
              ) return null;
              const seg = edgeRoutes.get(edge.id);
              if (!seg) return null;
              return (
                <div
                  key={`${edge.id}-gates`}
                  data-gate-edge={edge.id}
                  data-active={activeEdges.has(edge.id) ? 'true' : undefined}
                  className={cx(
                    'hg-node hg-badgewrap',
                    activeEdges.has(edge.id) && 'preview',
                    dimEdge(edge.id) && 'dim',
                  )}
                  style={{ left: seg.mid.x, top: seg.mid.y - 26 }}
                >
                  {edge.gates.map((gate, index) => {
                    const subject: GraphSelectionSubject = {
                      kind: 'gate',
                      id: `${edge.id}:gate:${index}`,
                    };
                    return (
                      <button
                        key={index}
                        type="button"
                        className={cx(
                          'hg-gate-target',
                          sameGraphSelection(interaction.selected, subject) && 'sel',
                          interaction.focusedKey === graphSubjectKey(subject) && 'kbd',
                        )}
                        data-graph-subject={graphSubjectKey(subject)}
                        tabIndex={-1}
                        aria-label={
                          interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                        }
                        onMouseEnter={() => interaction.preview(subject)}
                        onMouseLeave={() => interaction.restorePreview(subject)}
                        onClick={(event) => {
                          event.stopPropagation();
                          interaction.select(subject);
                        }}
                      >
                        <LiveGateChip gate={gate} />
                      </button>
                    );
                  })}
                </div>
              );
            })}

            {predicateDecisions.map((decision) => {
              const decisionSubject: GraphSelectionSubject = {
                kind: 'predicate-decision',
                id: decision.id,
              };
              const decisionSelected = sameGraphSelection(
                interaction.selected,
                decisionSubject,
              );
              return (
                <div key={`${decision.id}-labels`}>
                  <button
                    type="button"
                    tabIndex={-1}
                    className={cx(
                      'hg-node hg-decision',
                      decisionSelected && 'sel',
                      interaction.focusedKey === graphSubjectKey(decisionSubject) && 'kbd',
                    )}
                    data-decision={decision.routingVar}
                    data-graph-subject={graphSubjectKey(decisionSubject)}
                    aria-label={
                      interactionModel.byKey.get(graphSubjectKey(decisionSubject))?.accessibleName
                    }
                    title={`${decision.alias} — ${decision.routingVar}`}
                    style={{ left: decision.marker.x, top: decision.marker.y }}
                    onMouseEnter={() => interaction.preview(decisionSubject)}
                    onMouseLeave={() => interaction.restorePreview(decisionSubject)}
                    onClick={() => interaction.select(decisionSubject)}
                  >
                    <span>{decision.alias}</span>
                  </button>
                  {decision.arms.map((arm) => {
                    const route = routes.get(arm.edgeId);
                    const label = route?.label;
                    if (!label) return null;
                    const state = arm.state ? resolvedGateState(arm.state) : null;
                    const token = state ? TOKEN_VAR[GATE_STATE_TOKEN[state]] : undefined;
                    const armSubject: GraphSelectionSubject = {
                      kind: 'predicate-arm',
                      id: arm.edgeId,
                    };
                    const armSelected = sameGraphSelection(interaction.selected, armSubject);
                    return (
                      <button
                        key={`${arm.edgeId}-label`}
                        type="button"
                        tabIndex={-1}
                        className={cx(
                          'hg-node hg-decision-arm',
                          state === 'dispatched' && 'hg-gate-dispatched',
                          armSelected && 'sel',
                          interaction.focusedKey === graphSubjectKey(armSubject) && 'kbd',
                          dimEdge(arm.edgeId) && 'dim',
                        )}
                        data-decision-arm-label={arm.label}
                        data-gate-state={arm.state?.toLowerCase()}
                        data-graph-subject={graphSubjectKey(armSubject)}
                        title={`${arm.expression}${arm.state ? ` · ${arm.state}` : ''}`}
                        aria-label={
                          interactionModel.byKey.get(graphSubjectKey(armSubject))?.accessibleName
                        }
                        style={{
                          left: label.x,
                          top: label.y,
                          background: token ? `hsl(${token} / .12)` : undefined,
                        }}
                        onMouseEnter={() => interaction.preview(armSubject)}
                        onMouseLeave={() => interaction.restorePreview(armSubject)}
                        onClick={() => interaction.select(armSubject)}
                      >
                        {arm.label}
                      </button>
                    );
                  })}
                </div>
              );
            })}
            {/* Paint-only control fact. Selection belongs to the complete lane,
                never to this unboxed annotation. */}
            {rings.map((ring) => {
              const facts = loopFactsById.get(ring.id)!;
              return (
                <div
                  key={`loop-fact-${ring.id}`}
                  className={cx('hg-node hg-loop-fact', ringDim(ring) && 'dim')}
                  style={{ left: ring.controlPoint.x, top: ring.controlPoint.y }}
                >
                  <span
                    className="hg-loopctl"
                    data-loop-control-fact={ring.id}
                    data-loop-turns={facts.turns}
                    data-loop-terminal={facts.terminalCause}
                    title={`${ring.canonicalExpression}; exit when ${ring.doneExpression}`}
                  >
                    <span>
                      {formatLoopControlFact(ring.alias, {
                        turn: facts.turns,
                        terminalCause: facts.terminalCause,
                      })}
                    </span>
                  </span>
                </div>
              );
            })}

            {/* A true HyperEdge has one semantic junction. Gates replace its
                graphite dot rather than appearing beside a second junction. */}
            {model.junctions.map((junction) => {
              const point = pos[junction.id];
              if (!point) return null;
              const doneRing = rings.find((ring) => ring.doneEdgeId === junction.edgeId);
              const subject: GraphSelectionSubject = { kind: 'hyperedge', id: junction.edgeId };
              const junctionSelected = sameGraphSelection(interaction.selected, subject);
              return (
                <div
                  key={junction.id}
                  role="button"
                  data-junction={junction.edgeId}
                  data-loop-done={doneRing?.id}
                  data-active={junctionSelected ? 'true' : undefined}
                  data-graph-subject={graphSubjectKey(subject)}
                  aria-label={
                    interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                      ?? `HyperEdge ${junction.edgeId}`
                  }
                  className={cx(
                    'hg-node hg-jwrap',
                    doneRing && 'hg-loop-done',
                    junctionSelected && 'sel',
                    interaction.focusedKey === graphSubjectKey(subject) && 'kbd',
                    dimNode(junction.id) && 'dim',
                  )}
                  style={{ left: point.x, top: point.y }}
                  onMouseEnter={() => interaction.preview(subject)}
                  onMouseLeave={() => interaction.restorePreview(subject)}
                  onClick={() => interaction.select(subject)}
                >
                  {doneRing ? (
                    <>
                      <span className="hg-loop-done-rhombus"><span>{doneRing.alias}</span></span>
                      <span className="hg-loop-done-value">done</span>
                    </>
                  ) : junction.gates.length > 0 ? (
                    junction.gates.map((gate, index) => {
                      const gateSubject: GraphSelectionSubject = {
                        kind: 'gate',
                        id: `${junction.edgeId}:gate:${index}`,
                      };
                      return (
                        <button
                          key={index}
                          type="button"
                          className={cx(
                            'hg-gate-target',
                            sameGraphSelection(interaction.selected, gateSubject) && 'sel',
                            interaction.focusedKey === graphSubjectKey(gateSubject) && 'kbd',
                          )}
                          data-graph-subject={graphSubjectKey(gateSubject)}
                          tabIndex={-1}
                          aria-label={
                            interactionModel.byKey.get(graphSubjectKey(gateSubject))?.accessibleName
                          }
                          onMouseEnter={(event) => {
                            event.stopPropagation();
                            interaction.preview(gateSubject);
                          }}
                          onMouseLeave={(event) => {
                            event.stopPropagation();
                            interaction.restorePreview(gateSubject);
                          }}
                          onClick={(event) => {
                            event.stopPropagation();
                            interaction.select(gateSubject);
                          }}
                        >
                          <LiveGateChip gate={gate} />
                        </button>
                      );
                    })
                  ) : (
                    <span className="hg-jdot" />
                  )}
                </div>
              );
            })}

            {/* task nodes with canonical live lifecycle paint */}
            {model.tasks.map((task) => {
              const point = pos[task.id];
              const lifecycle = taskLifecycleById.get(task.id);
              if (!point || !lifecycle) return null;
              const subject: GraphSelectionSubject = { kind: 'task', id: task.id };
              const selectedTask = sameGraphSelection(interaction.selected, subject);
              const previewedTask = sameGraphSelection(interaction.previewed, subject);
              const descriptor = interactionModel.byKey.get(graphSubjectKey(subject));
              const kind = taskTypeView(task.taskType);
              const openable = descriptor?.destination != null;
              const runningTime =
                lifecycle.key === 'in_progress' && lifecycle.timeLabel != null;
              const settledTime =
                lifecycle.timeLabel != null && lifecycle.key !== 'in_progress';
              return (
                <button
                  key={task.id}
                  type="button"
                  tabIndex={-1}
                  data-task={task.id}
                  data-task-kind={kind.kind ?? 'invalid'}
                  data-state={lifecycle.key}
                  data-token={lifecycle.token}
                  data-motion={lifecycle.motion}
                  data-ghost={lifecycle.ghost ? 'true' : undefined}
                  data-carried={lifecycle.carried ? 'true' : undefined}
                  data-cancelled={lifecycle.cancelled ? 'true' : undefined}
                  data-hovered={previewedTask ? 'true' : undefined}
                  data-selected={selectedTask ? 'true' : undefined}
                  data-graph-subject={graphSubjectKey(subject)}
                  className={cx(
                    'hg-node hg-task',
                    lifecycle.wash && 'touched',
                    lifecycle.ghost && 'ghost',
                    lifecycle.carried && 'carried',
                    lifecycle.cancelled && 'cancelled',
                    lifecycle.motion === 'running' && 'running',
                    selectedTask && 'sel',
                    interaction.focusedKey === graphSubjectKey(subject) && 'kbd',
                    openable && 'hg-navigable',
                    dimNode(task.id) && 'dim',
                  )}
                  style={{
                    left: point.x,
                    top: point.y,
                    width: point.width,
                    height: point.height,
                    '--tok': lifecycle.tokenVar,
                  } as React.CSSProperties}
                  title={openable ? 'Double-click to open Task instance' : undefined}
                  aria-label={descriptor?.accessibleName}
                  onMouseEnter={() => interaction.preview(subject)}
                  onMouseLeave={() => interaction.restorePreview(subject)}
                  onClick={() => interaction.select(subject)}
                  onDoubleClick={
                    openable && descriptor
                      ? () => activateSubject(descriptor)
                      : undefined
                  }
                >
                  {lifecycle.wash && <span className="hg-fill" aria-hidden />}
                  <span className="hg-meta">
                    <span className="hg-title-row">
                      <span className="hg-name">{task.name}</span>
                      <TaskKindMarker view={kind} />
                      <span className="hg-var-rail">
                        {task.routingVars
                          .filter((name) =>
                            !(ringMemberIds.has(task.id) && name === LOOP_CONTROL))
                          .map((name) => {
                            const alias = routingAliasByName.get(name) ?? name;
                            return (
                              <span
                                key={name}
                                className="hg-var"
                                data-routing-alias={alias}
                                title={`routing variable ${alias} — ${name}`}
                              >
                                <Braces size={10} aria-hidden />
                                {alias}
                              </span>
                            );
                          })}
                      </span>
                    </span>
                    <span className="hg-subline" data-lifecycle-subline>
                      <span
                        className={cx(
                          runningTime && 'hg-elapsed',
                          settledTime && 'hg-duration',
                        )}
                        data-elapsed={runningTime ? 'true' : undefined}
                        data-duration={settledTime ? 'true' : undefined}
                      >
                        {lifecycle.subline}
                      </span>
                    </span>
                  </span>
                </button>
              );
            })}
            {patchMarkerPoint && selectedVersion != null && (
              <span
                className="hg-node hg-patch-marker"
                data-patch-marker={selectedVersion}
                aria-label={`Applied Patch version ${selectedVersion}`}
                style={{ left: patchMarkerPoint.x, top: patchMarkerPoint.y }}
              >
                {appliedPatchMarker(selectedVersion)}
              </span>
            )}

            {/* Identity-code overlay (toggle). Each HyperNode and HyperEdge is
                labelled with the short code an operator reads off to author a
                patch — a node's code tags its top-left corner, an edge's rides
                its drawn midpoint, and a hyperedge's rides its junction. Painted
                last so the chips sit above the nodes; the chips dim in lockstep
                with the structure they annotate under a selection. */}
            {showCodes &&
              model.tasks.map((t) => {
                const p = pos[t.id];
                if (!p) return null;
                return (
                  <span
                    key={`code-${t.id}`}
                    data-node-code={t.code}
                    className={cx('hg-code hg-code-node', dimNode(t.id) && 'dim')}
                    style={{ left: p.x - 89, top: p.y - 27 }}
                    title={`node ${t.code} · ${t.id}`}
                  >
                    {t.code}
                  </span>
                );
              })}
            {showCodes &&
              model.junctions.map((j) => {
                const p = pos[j.id];
                if (!p) return null;
                return (
                  <span
                    key={`code-${j.id}`}
                    data-edge-code={j.code}
                    className={cx('hg-code hg-code-edge', dimNode(j.id) && 'dim')}
                    style={{ left: p.x, top: p.y - 22 }}
                    title={`edge ${j.code} · ${j.edgeId}`}
                  >
                    {j.code}
                  </span>
                );
              })}
            {showCodes &&
              model.edges.map((e) => {
                // Junction legs carry no code (the whole hyperedge's code rides
                // its junction, above); only a self-standing edge is labelled.
                if (!e.code) return null;
                const mid = edgeMid(e);
                if (!mid) return null;
                return (
                  <span
                    key={`code-${e.id}`}
                    data-edge-code={e.code}
                    className={cx('hg-code hg-code-edge', dimEdge(e.id) && 'dim')}
                    style={{ left: mid.x, top: mid.y + 13 }}
                    title={`edge ${e.code} · ${e.id}`}
                  >
                    {e.code}
                  </span>
                );
              })}
          </div>
        </div>
        <GraphInspector interaction={interaction} onActivate={activateSubject} />
        {diagnostics.length > 0 && (
          <div className="hg-diagnostics" role="status" aria-label="Graph diagnostics">
            {diagnostics.map((item, index) => (
              <p key={`${item.code}:${item.subjectId ?? index}`}>{item.message}</p>
            ))}
          </div>
        )}
          </>
        )}
      </CardContent>
    </Card>
  );
}
