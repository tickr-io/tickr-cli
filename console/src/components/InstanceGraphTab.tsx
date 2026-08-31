import { useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Braces, Hash } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle, CardDescription } from '@/components/ui/card';
import {
  buildInstanceGraphModel,
  type LiveEdgeView,
  type LiveGateBadge,
  type PatchMarkerView,
} from '@/lib/instanceGraph';
import {
  buildVersionHistory,
  computeDelta,
  currentVersion,
  type VersionDelta,
  type VersionEntry,
} from '@/lib/patchHistory';
import { computeGraphLayout, type RingLayout } from '@/lib/graphLayout';
import {
  GATE_STATE_TOKEN,
  STATE_LABEL,
  STATE_TOKEN,
  TOKEN_VAR,
  resolvedGateState,
  type CanonicalState,
  type ResolvedGateState,
} from '@/api/normalize';
import { useMeasuredWidth } from '@/lib/useMeasuredWidth';
import type { InstanceSnapshot, LoopHistory } from '@/api/client';
import { TaskKindMarker } from '@/components/TaskKindMarker';
import { taskLifecyclePaint, type TaskLifecyclePaint } from '@/lib/taskLifecycle';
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
import {
  GraphContainmentBreadcrumbs,
  GraphInspector,
  GraphSemanticFocusOrder,
} from '@/components/GraphSelectionUI';
import { useGraphInteraction } from '@/hooks/useGraphInteraction';
import { formatLoopControlFact } from '@/lib/loopLane';
import { GraphChrome, type GraphFreshness } from '@/components/GraphChrome';
import { GraphGateGlyph } from '@/components/GraphGateGlyph';
import { useGraphCamera } from '@/hooks/useGraphCamera';
import { isTerminalInstanceState } from '@/lib/instancePolling';
import { InstanceVersionBaseline, PatchMarker } from '@/components/PatchMarker';
import { patchMarkerAccessibleLabel } from '@/lib/patchMarker';
import { LoopRegionLayer } from '@/components/LoopRegionLayer';
import type { LoopActivationSelection } from '@/lib/loopActivation';
import {
  buildLoopActivationProjection,
  buildLoopBoundaryRouteFacts,
  type LoopTaskActivationPaint,
} from '@/lib/loopActivationProjection';
import {
  authoredTaskNavigation,
  explicitLoopLaneOwnedEdgeIds,
} from '@/lib/loopRegionLayout';

const cx = (...values: (string | false | null | undefined)[]) =>
  values.filter(Boolean).join(' ');

const hsl = (value: string) => `hsl(${value})`;

// The reserved legacy control variable is implicit only after the complete
// compiled Loop shape has been proven; malformed candidates retain Gate paint.
const LOOP_CONTROL = 'loop_control';

const TASK_LEGEND: CanonicalState[] = [
  'scheduled',
  'in_progress',
  'parked',
  'completed',
  'failed',
  'cancelled',
];

const GATE_LEGEND: { state: ResolvedGateState; label: string }[] = [
  { state: 'dispatched', label: 'Dispatched' },
  { state: 'satisfied', label: 'Satisfied' },
  { state: 'rejected', label: 'Rejected' },
  { state: 'cancelled', label: 'Cancelled' },
];

function fmtClock(iso: string | undefined): string {
  if (!iso) return '';
  const date = new Date(iso);
  return Number.isNaN(date.getTime())
    ? ''
    : date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

function projectLoopTaskLifecycle(
  base: TaskLifecyclePaint,
  projection: LoopTaskActivationPaint | undefined,
  historical: boolean,
): TaskLifecyclePaint {
  if (!projection || !historical || projection.mode === 'active') return base;

  if (projection.mode === 'turn' && projection.turn) {
    const endedAt = Date.parse(projection.turn.ended_at);
    return taskLifecyclePaint(
      {
        state: projection.turn.outcome,
        startedAt: projection.turn.started_at,
        completedAt: projection.turn.ended_at,
        transitions: [
          {
            at: projection.turn.ended_at,
            to: projection.turn.outcome,
          },
        ],
      },
      Number.isNaN(endedAt) ? 0 : endedAt,
      true,
    );
  }

  const absence =
    projection.mode === 'not-run'
      ? 'Not run in activation'
      : projection.mode === 'not-activated'
        ? 'Not activated'
        : null;

  return {
    ...base,
    key: absence ? 'never-minted' : base.key,
    label: absence ?? base.label,
    timeLabel: absence ? null : base.timeLabel,
    subline: absence ?? base.subline,
    token: 'neutral',
    tokenVar: TOKEN_VAR.neutral,
    wash: false,
    ghost: false,
    carried: false,
    cancelled: false,
    motion: 'none',
  };
}

function LiveGateChip({ gate }: { gate: LiveGateBadge }) {
  const stateLabel = gate.state?.toLowerCase();
  const resolved = gate.state ? resolvedGateState(gate.state) : null;
  const tokenVar = resolved ? TOKEN_VAR[GATE_STATE_TOKEN[resolved]] : undefined;
  const solidGate = resolved != null && resolved !== 'dispatched';
  const style = tokenVar
    ? {
        background: `hsl(${tokenVar} / ${solidGate ? '.2' : '.12'})`,
      }
    : undefined;

  return (
    <span
      className={cx(
        'hg-gate',
        `hg-gate-${gate.kind}`,
        gate.animated !== false && resolved === 'dispatched' && 'hg-gate-dispatched',
      )}
      data-gate-kind={gate.kind}
      data-gate-state={gate.state}
      style={style}
      title={gate.state ? `${gate.label} — ${gate.state}` : gate.label}
    >
      <GraphGateGlyph kind={gate.kind} />
      <span className="hg-gate-label">
        {gate.label}
        {stateLabel && stateLabel !== 'idle' ? ` · ${stateLabel}` : ''}
      </span>
    </span>
  );
}

function PatchHistoryTimeline({
  history,
  current,
  selected,
  onSelect,
  onActivatePatch,
}: {
  history: VersionEntry[];
  current: number;
  selected: number | null;
  onSelect: (version: number | null) => void;
  onActivatePatch: (version: number) => void;
}) {
  return (
    <div className="hg-timeline" role="group" aria-label="Patch history">
      {history.map((entry, index) => {
        const active =
          selected === entry.version || (selected === null && entry.version === current);
        const accessibleLabel = entry.pristine
          ? 'Pristine Instance version v0 baseline'
          : patchMarkerAccessibleLabel({
              resultingVersion: entry.version,
              provenance: entry.provenance ?? 'unknown',
              appliedAt: entry.appliedAt ?? 'unavailable',
              reason: entry.reason,
              affectedRegionCount: entry.affectedRegionCount,
            });

        return (
          <div key={entry.version} className="hg-tl-seg">
            {index > 0 && (
              <span className="hg-tl-arrow" aria-hidden>
                →
              </span>
            )}
            <button
              type="button"
              data-tl-version={entry.version}
              data-active={active ? 'true' : undefined}
              aria-label={accessibleLabel}
              aria-pressed={active}
              onClick={() =>
                entry.pristine
                  ? onSelect(active ? null : entry.version)
                  : onActivatePatch(entry.version)
              }
              className={cx(
                'hg-tl-pill',
                active && 'is-active',
                entry.pristine && 'is-pristine',
              )}
              title={accessibleLabel}
            >
              <span className="hg-tl-ver">
                {entry.pristine ? (
                  <InstanceVersionBaseline />
                ) : (
                  <PatchMarker version={entry.version} />
                )}
                {entry.version === current && <span className="hg-tl-tip">live</span>}
              </span>
              <span className="hg-tl-op">{entry.operation}</span>
              {!entry.pristine && (
                <span className="hg-tl-meta">
                  {entry.provenance && (
                    <span className={cx('hg-tl-prov', `is-${entry.provenance}`)}>
                      {entry.provenance}
                    </span>
                  )}
                  {entry.appliedAt && (
                    <span className="hg-tl-time tabular-nums">
                      {fmtClock(entry.appliedAt)}
                    </span>
                  )}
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
 * Live Flow painter over the normalized Console Graph topology. Runtime Task,
 * Gate, traversal, elapsed-time, Instance-version, and Patch-boundary facts
 * alter paint only. Historical versions use retained topology and lifecycle
 * evidence directly; no version is reconstructed by replaying Patch records.
 */
export function InstanceGraphTab({
  snapshot,
  selectedVersion = null,
  onSelectVersion,
  onActivatePatch,
  freshness,
  loopHistory = null,
  loopSelection = null,
}: {
  snapshot: InstanceSnapshot;
  selectedVersion?: number | null;
  onSelectVersion?: (version: number | null) => void;
  onActivatePatch?: (version: number) => void;
  freshness?: Omit<GraphFreshness, 'now' | 'settledState'>;
  loopHistory?: LoopHistory | null;
  loopSelection?: LoopActivationSelection | null;
}) {
  const history = useMemo(() => buildVersionHistory(snapshot), [snapshot]);
  const current = currentVersion(snapshot);
  const hasHistory = history.length > 1;
  const selectVersion = onSelectVersion ?? (() => {});
  const activatePatch =
    onActivatePatch ??
    ((version: number) => selectVersion(version === current ? null : version));

  // The contextual model resolves exact retained topology, lifecycle evidence at
  // the selected Patch boundary, later activity, and honest version absence.
  const model = useMemo(
    () => buildInstanceGraphModel(snapshot, selectedVersion),
    [snapshot, selectedVersion],
  );
  const liveModel = useMemo(
    () =>
      selectedVersion == null
        ? model
        : buildInstanceGraphModel(snapshot, null),
    [model, selectedVersion, snapshot],
  );

  const invalidSelection = model.availability === 'invalid-selection';
  const selectionUnavailable =
    invalidSelection || model.availability === 'version-unavailable';
  const selectedEntry =
    selectedVersion == null
      ? undefined
      : history.find((entry) => entry.version === selectedVersion);

  const delta: VersionDelta | null = useMemo(
    () =>
      selectedVersion == null ||
      selectedVersion === snapshot.version ||
      model.topology == null
        ? null
        : computeDelta(snapshot, selectedVersion),
    [model.topology, selectedVersion, snapshot],
  );

  const navigate = useNavigate();
  const [showCodes, setShowCodes] = useState(false);

  const anyRunning = model.tasks.some((task) => task.animated);
  const settledState = isTerminalInstanceState(snapshot.state) ? snapshot.state : null;
  const mountedAt = useRef(Date.now()).current;
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    if (!anyRunning && settledState) return;
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, [anyRunning, settledState]);

  const reducedMotion =
    typeof window !== 'undefined' &&
    window.matchMedia?.('(prefers-reduced-motion: reduce)').matches === true;

  const graphHost = useRef<HTMLDivElement>(null);
  const measuredWidth = useMeasuredWidth(graphHost);
  const layoutTopology = model.topology ?? liveModel.topology;
  const loopDefinitions = (loopHistory ?? snapshot.loop_history)?.definitions;
  const navigation = useMemo(
    () => authoredTaskNavigation(loopDefinitions, layoutTopology!),
    [layoutTopology, loopDefinitions],
  );

  const layout = useMemo(
    () =>
      computeGraphLayout({
        topology: layoutTopology!,
        measuredWidth,
        loopRegions: loopDefinitions,
      }),
    [layoutTopology, loopDefinitions, measuredWidth],
  );

  const {
    pos,
    width,
    height,
    internalSeg,
    rings,
    regions,
    boundaryRoutes,
    edgeRoutes,
    routes,
    predicateDecisions,
    diagnostics,
  } = layout;
  const visibleDiagnostics = [
    ...diagnostics,
    ...navigation.diagnostics.filter(
      (item) =>
        !diagnostics.some(
          (existing) =>
            existing.code === item.code &&
            existing.subjectId === item.subjectId &&
            existing.message === item.message,
        ),
    ),
  ];

  const activationProjection = useMemo(
    () =>
      buildLoopActivationProjection({
        regions,
        taskIds: model.tasks.map((task) => task.id),
        history: loopHistory ?? snapshot.loop_history ?? null,
        selection: loopSelection,
      }),
    [loopHistory, loopSelection, model.tasks, regions, snapshot.loop_history],
  );

  const paintedRegions = useMemo(
    () =>
      regions.map((region) => {
        const paint = activationProjection.regions.get(region.id);
        const activation = paint?.activation;
        const highlightedMemberId =
          paint?.mode === 'historical'
            ? (activation?.entry_member_id ?? activation?.current_member_id)
            : paint?.mode === 'current'
              ? activation?.current_member_id
              : undefined;
        const highlightedSegmentId = highlightedMemberId
          ? region.segmentMembers.find(
              (segment) => segment.toMemberId === highlightedMemberId,
            )?.id
          : undefined;

        return { ...region, highlightedSegmentId };
      }),
    [activationProjection.regions, regions],
  );

  const taskLifecycleById = useMemo(
    () =>
      new Map(
        model.tasks.map((task) => {
          const startedAt = task.startedAt ? new Date(task.startedAt).getTime() : Number.NaN;
          const paintNow =
            model.historical &&
            task.durationMs != null &&
            Number.isFinite(startedAt)
              ? startedAt + task.durationMs
              : now;
          const base = taskLifecyclePaint(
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
            paintNow,
            reducedMotion || !task.animated,
          );

          return [
            task.id,
            projectLoopTaskLifecycle(
              base,
              activationProjection.tasks.get(task.id),
              activationProjection.historical,
            ),
          ];
        }),
      ),
    [
      activationProjection.tasks,
      activationProjection.historical,
      model.historical,
      model.tasks,
      now,
      reducedMotion,
    ],
  );

  const taskInteractionFacts = useMemo(
    () =>
      new Map<string, GraphTaskInteractionFacts>(
        model.tasks.map((task) => {
          const lifecycle = taskLifecycleById.get(task.id);
          const afterVersion = task.afterVersionActivity
            ? `After this Instance version: ${task.afterVersionActivity.state}${
                task.afterVersionActivity.at ? ` at ${task.afterVersionActivity.at}` : ''
              }`
            : undefined;

          return [
            task.id,
            {
              state: lifecycle?.label,
              reason: afterVersion ?? task.cancelReason,
              time: lifecycle?.timeLabel ?? undefined,
              execution: task.taskInstanceId
                ? `Task instance ${task.taskInstanceId}`
                : 'Never minted',
              destination: task.taskInstanceId
                ? `/workflows/${snapshot.workflow_id}/instances/${snapshot.id}/tasks/${task.taskInstanceId}`
                : undefined,
            },
          ];
        }),
      ),
    [
      model.tasks,
      snapshot.id,
      snapshot.workflow_id,
      taskLifecycleById,
    ],
  );

  const loopInteractionFacts = useMemo(
    () =>
      new Map<string, GraphLoopInteractionFacts>(
        rings.map((ring) => {
          const memberTasks = ring.members
            .map((member) => model.tasks.find((task) => task.id === member))
            .filter((task) => task != null);
          const normalized = memberTasks.map((task) => ({
            state: task.state?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
            reason: task.cancelReason?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
          }));

          let terminalCause: GraphLoopInteractionFacts['terminalCause'];
          if (
            normalized.some(
              ({ state, reason }) => state === 'timedout' || reason === 'timeout',
            )
          ) {
            terminalCause = 'timed out';
          } else if (
            normalized.some(({ state }) => state === 'failed' || state === 'killed')
          ) {
            terminalCause = 'failed';
          } else if (normalized.some(({ state }) => state === 'cancelled')) {
            terminalCause = 'cancelled';
          } else if (
            normalized.length === ring.members.length &&
            normalized.every(({ state }) => state === 'completed')
          ) {
            terminalCause = 'done';
          }

          const turn =
            Math.max(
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

  const boundaryInteractionFacts = useMemo(
    () => buildLoopBoundaryRouteFacts(boundaryRoutes, activationProjection.regions),
    [activationProjection.regions, boundaryRoutes],
  );

  const interactionModel = useMemo(
    () =>
      buildGraphInteractionModel(layoutTopology!, {
        taskOrder: navigation.taskIds,
        mode: 'live',
        taskFacts: taskInteractionFacts,
        loopFacts: loopInteractionFacts,
        loopRegions: regions,
        boundaryRoutes,
        boundaryFacts: boundaryInteractionFacts,
      }),
    [
      boundaryInteractionFacts,
      boundaryRoutes,
      layoutTopology,
      navigation.taskIds,
      loopInteractionFacts,
      regions,
      taskInteractionFacts,
    ],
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

  if (!selectionUnavailable && model.tasks.length === 0 && !hasHistory) {
    return (
      <Card>
        <CardContent className="space-y-2 p-6 text-sm text-muted-foreground">
          <p>No instance graph to display.</p>
          {visibleDiagnostics.map((item, index) => (
            <p key={`${item.code}:${item.subjectId ?? 'graph'}:${index}`} role="status">
              {item.message}
            </p>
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
  const addedNode = (id: string) => delta?.addedNodes.has(id) ?? false;
  const addedEdge = (id: string) => delta?.addedEdges.has(id) ?? false;

  const ringActive = (ring: RingLayout) =>
    (interaction.activeSubject?.kind === 'loop-lane' &&
      interaction.activeSubject.id === ring.id) ||
    ring.edgeIds.some((id) => activeEdges.has(id));
  const ringDim = (ring: RingLayout) => hasSelection && !ringActive(ring);

  const decisionEdgeIds = new Set(
    predicateDecisions.flatMap((decision) =>
      decision.arms.map((arm) => arm.edgeId),
    ),
  );
  const decisionBySourceRoute = new Map(
    predicateDecisions.map((decision) => [decision.sourceRouteId, decision]),
  );
  const decisionArmByRoute = new Map(
    predicateDecisions.flatMap((decision) =>
      decision.arms.map((arm) => [arm.edgeId, { decision, arm }] as const),
    ),
  );
  const boundaryByRouteId = new Map(
    boundaryRoutes.map((boundary) => [boundary.routeId, boundary]),
  );
  const routingAliasByName = new Map(
    model.routingAliases.map((entry) => [entry.name, entry.alias]),
  );
  const edgeById = new Map(model.edges.map((edge) => [edge.id, edge]));
  const edgeMid = (edge: LiveEdgeView): { x: number; y: number } | undefined =>
    edgeRoutes.get(edge.id)?.mid;
  const ringMemberIds = new Set(rings.flatMap((ring) => ring.members));
  const projectedLoopEdgeIds = new Set(rings.flatMap((ring) => ring.edgeIds));
  const explicitLoopOwnedEdgeIds = explicitLoopLaneOwnedEdgeIds(
    regions,
    layoutTopology!.flow.hyperEdges,
  );

  const loopFactsById = new Map(
    rings.map((ring) => {
      const memberTasks = ring.members
        .map((member) => model.tasks.find((task) => task.id === member))
        .filter((task) => task != null);
      const normalizedStates = memberTasks.map((task) => ({
        task,
        state: task.state?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
        reason: task.cancelReason?.toLowerCase().replaceAll('_', '').replaceAll(' ', ''),
      }));

      let terminalCause: 'done' | 'failed' | 'cancelled' | 'timed out' | undefined;
      if (
        normalizedStates.some(
          ({ state, reason }) => state === 'timedout' || reason === 'timeout',
        )
      ) {
        terminalCause = 'timed out';
      } else if (
        normalizedStates.some(({ state }) => state === 'failed' || state === 'killed')
      ) {
        terminalCause = 'failed';
      } else if (normalizedStates.some(({ state }) => state === 'cancelled')) {
        terminalCause = 'cancelled';
      } else if (
        normalizedStates.length === ring.members.length &&
        normalizedStates.every(({ state }) => state === 'completed')
      ) {
        terminalCause = 'done';
      }

      const turns =
        Math.max(
          0,
          ...ring.edgeIds.map((id) => edgeById.get(id)?.turns ?? 0),
        ) || undefined;

      const currentSegmentId =
        terminalCause == null
          ? ring.edgeIds.find((id) => {
              const edge = edgeById.get(id);
              const target =
                edge && model.tasks.find((task) => task.id === edge.to);
              const targetState = target?.state
                ?.toLowerCase()
                .replaceAll('_', '')
                .replaceAll(' ', '');

              return (
                edge?.frontier === true ||
                targetState === 'running' ||
                targetState === 'inprogress' ||
                edge?.gates.some((gate) => {
                  const state = gate.state
                    ?.toLowerCase()
                    .replaceAll('_', '')
                    .replaceAll(' ', '');
                  return state === 'dispatched' || state === 'satisfied';
                }) === true
              );
            })
          : undefined;

      return [ring.id, { turns, terminalCause, currentSegmentId }] as const;
    }),
  );

  const ghostEdgePath = (
    fromId: string,
    toId: string,
  ): string | undefined => {
    const from = pos[fromId];
    const to = pos[toId];
    if (!from || !to) return undefined;
    const controlX = from.x + (to.x - from.x) / 2;
    return `M ${from.x} ${from.y} C ${controlX} ${from.y}, ${controlX} ${to.y}, ${to.x} ${to.y}`;
  };

  const resolvePatchMarkerPoint = (
    marker: PatchMarkerView,
  ): { x: number; y: number; anchorKind: 'edge' | 'node' | 'centroid' } => {
    if (marker.region.anchor.kind === 'edge') {
      const edgeId = marker.region.anchor.edgeId;
      const junction = pos[`junction:${edgeId}`];
      if (junction) {
        return { x: junction.x, y: junction.y, anchorKind: 'edge' };
      }

      const renderEdge = model.edges.find(
        (edge) => edge.id === edgeId || edge.id.startsWith(`${edgeId}:`),
      );
      const midpoint = renderEdge ? edgeMid(renderEdge) : undefined;
      if (midpoint) return { ...midpoint, anchorKind: 'edge' };
    }

    const preferredNodeId =
      marker.region.anchor.kind === 'node'
        ? marker.region.anchor.nodeId
        : marker.region.changedNodeIds.find((id) => pos[id]);
    const preferredNode = preferredNodeId ? pos[preferredNodeId] : undefined;
    if (preferredNode) {
      return {
        x: preferredNode.x,
        y: preferredNode.y,
        anchorKind: 'node',
      };
    }

    const centroidIds =
      marker.region.anchor.kind === 'centroid'
        ? marker.region.anchor.nodeIds
        : marker.region.nodeIds;
    const boxes = centroidIds
      .map((id) => pos[id])
      .filter((box) => box != null);

    if (boxes.length > 0) {
      return {
        x: boxes.reduce((sum, box) => sum + box.x, 0) / boxes.length,
        y: boxes.reduce((sum, box) => sum + box.y, 0) / boxes.length,
        anchorKind: 'centroid',
      };
    }

    return { x: width / 2, y: height / 2, anchorKind: 'centroid' };
  };

  const rawPatchMarkerPlacements = model.patchMarkers.map((marker) => ({
    marker,
    ...resolvePatchMarkerPoint(marker),
  }));
  const patchMarkerPlacements = rawPatchMarkerPlacements.map(
    (placement, index) => {
      const colliders = rawPatchMarkerPlacements.filter(
        (candidate) =>
          Math.abs(candidate.x - placement.x) < 1 &&
          Math.abs(candidate.y - placement.y) < 1,
      );
      const collisionIndex = colliders.indexOf(placement);

      return {
        ...placement,
        y:
          colliders.length > 1
            ? placement.y +
              (collisionIndex - (colliders.length - 1) / 2) * 20
            : placement.y,
        key: `${placement.marker.patchKey}-${placement.marker.regionIndex}-${index}`,
      };
    },
  );

  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between space-y-0 gap-4">
        <div className="space-y-1.5">
          <CardTitle className="text-base">Graph</CardTitle>
          <CardDescription>
            {model.current
              ? 'The instance hypergraph, live: a node’s fill is its state colour; a running task animates and ticks elapsed time, gate chips carry live gate state. Updates ride the 5s snapshot poll.'
              : selectionUnavailable
                ? 'The requested Instance version is unavailable; no other version is substituted.'
                : `Instance version v${model.version}: retained topology with lifecycle frozen at its closing Patch boundary.`}
          </CardDescription>
        </div>
        <button
          type="button"
          role="switch"
          aria-checked={showCodes}
          data-state={showCodes ? 'on' : 'off'}
          onClick={() => setShowCodes((value) => !value)}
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
          containmentBreadcrumbs={
            <GraphContainmentBreadcrumbs
              model={interactionModel}
              regions={regions}
              interaction={interaction}
              camera={camera}
            />
          }
        />

        {hasHistory && (
          <PatchHistoryTimeline
            history={history}
            current={current}
            selected={selectedVersion}
            onSelect={selectVersion}
            onActivatePatch={activatePatch}
          />
        )}

        {selectionUnavailable ? (
          <div className="hg-pristine-note">
            {invalidSelection
              ? 'The instanceVersion URL selection is not a non-negative integer.'
              : selectedEntry
                ? `This instance has no retained v${selectedVersion} snapshot. It predates pristine graph capture, so there is no stored graph to load directly.`
                : `Instance version v${selectedVersion} is not present in the retained Patch history.`}
          </div>
        ) : (
          <>
            {model.availability === 'lifecycle-not-retained' && (
              <div className="hg-lifecycle-note">
                Lifecycle at this version was not retained
              </div>
            )}

            {delta && (
              <div className="hg-delta-legend">
                <span className="hg-delta-title">
                  v{selectedVersion} delta
                  {selectedVersion === current ? ' (live)' : ''}
                </span>
                <span className="hg-leg-item">
                  <span className="hg-delta-mark is-added" />
                  Added by selected Patch
                </span>
                <span className="hg-leg-item">
                  <span className="hg-delta-mark is-ghost" />
                  Removed by selected Patch
                </span>
                <span className="hg-leg-item">
                  <span className="hg-delta-mark is-neutral" />
                  Unchanged
                </span>
              </div>
            )}

            <div className="hg-legend">
              {TASK_LEGEND.map((state) => (
                <span key={state} className="hg-leg-item">
                  <span
                    className="hg-leg-mark hg-leg-dot"
                    data-legend-state={state}
                    style={{ background: hsl(TOKEN_VAR[STATE_TOKEN[state]]) }}
                  />
                  {STATE_LABEL[state]}
                </span>
              ))}
              <span className="hg-leg-item">
                <span
                  className="hg-leg-mark hg-leg-dot"
                  data-legend-state="never-minted"
                  style={{ background: hsl(TOKEN_VAR.neutral) }}
                />
                Never minted
              </span>
              <span className="hg-leg-item">
                <span
                  className="hg-leg-mark hg-leg-ghost"
                  data-legend-state="ghost"
                  title="Grounded without running — a reaped or cancel-cascaded node, in its ground-kind hue"
                />
                Ghost (reaped)
              </span>
              {model.tasks.some((task) => task.preGrounded) && (
                <span className="hg-leg-item">
                  <span
                    className="hg-leg-mark hg-leg-carried"
                    data-legend-state="carried"
                    title="Carried forward from the source run — inherited grounded, not re-run in this replay"
                  />
                  Carried forward
                </span>
              )}
              {model.historical && (
                <span className="hg-leg-item">
                  <span
                    className="hg-leg-mark hg-leg-after"
                    data-legend-state="after-version"
                  />
                  After this Instance version
                </span>
              )}
              {GATE_LEGEND.map((gate) => (
                <span key={gate.state} className="hg-leg-item">
                  <span
                    className={cx(
                      'hg-leg-mark hg-leg-gate',
                      model.current &&
                        gate.state === 'dispatched' &&
                        'hg-gate-dispatched',
                    )}
                    data-legend-gate={gate.state}
                    style={{
                      borderColor: hsl(
                        TOKEN_VAR[GATE_STATE_TOKEN[gate.state]],
                      ),
                    }}
                  />
                  {gate.label}
                </span>
              ))}
            </div>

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
                className={cx(
                  'hg-canvas',
                  model.historical && 'hg-historical',
                )}
                data-historical={model.historical ? 'true' : undefined}
                style={{
                  width,
                  height,
                  transform: `translate(${camera.camera.x}px, ${camera.camera.y}px) scale(${camera.camera.scale})`,
                }}
              >
                <svg
                  className="hg-edges"
                  width={width}
                  height={height}
                  viewBox={`0 0 ${width} ${height}`}
                >
                  <defs>
                    <marker
                      id="ihg-ah"
                      markerWidth="9"
                      markerHeight="9"
                      refX="7"
                      refY="4.5"
                      orient="auto"
                    >
                      <path
                        d="M1 1 L7 4.5 L1 8"
                        fill="none"
                        stroke="hsl(var(--muted-foreground))"
                        strokeWidth="1.5"
                      />
                    </marker>
                    <marker
                      id="ihg-ah-a"
                      markerWidth="9"
                      markerHeight="9"
                      refX="7"
                      refY="4.5"
                      orient="auto"
                    >
                      <path
                        d="M1 1 L7 4.5 L1 8"
                        fill="none"
                        stroke="hsl(var(--primary))"
                        strokeWidth="1.5"
                      />
                    </marker>
                    <marker
                      id="ihg-ah-g"
                      markerWidth="9"
                      markerHeight="9"
                      refX="7"
                      refY="4.5"
                      orient="auto"
                    >
                      <path
                        d="M1 1 L7 4.5 L1 8"
                        fill="none"
                        stroke="hsl(var(--muted-foreground) / .5)"
                        strokeWidth="1.5"
                      />
                    </marker>
                  </defs>

                  {delta?.ghostEdges.map((edge) => {
                    const path = ghostEdgePath(edge.from, edge.to);
                    if (!path) return null;

                    return (
                      <path
                        key={`ghost-${edge.id}`}
                        data-ghost-edge={edge.id}
                        className="hg-edge-ghost"
                        d={path}
                        fill="none"
                        stroke="hsl(var(--muted-foreground) / .5)"
                        strokeWidth={1.5}
                        strokeDasharray="2 4"
                        markerEnd="url(#ihg-ah-g)"
                      />
                    );
                  })}

                  {[...routes.values()].map((route) => {
                    if (explicitLoopOwnedEdgeIds.has(route.hyperEdgeId)) return null;
                    const decision = decisionBySourceRoute.get(route.id);
                    const arm = decisionArmByRoute.get(route.id);
                    const boundary = boundaryByRouteId.get(route.id);
                    const hyperEdgeSubject: GraphSelectionSubject =
                      interactionModel.byKey.has(
                        `hyperedge:${route.hyperEdgeId}`,
                      )
                        ? { kind: 'hyperedge', id: route.hyperEdgeId }
                        : { kind: 'route', id: route.hyperEdgeId };
                    const subject: GraphSelectionSubject = boundary
                      ? { kind: 'boundary-route', id: boundary.id }
                      : decision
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
                          interactionModel.byKey.get(graphSubjectKey(subject))
                            ?.accessibleName
                        }
                        onMouseEnter={() => interaction.preview(subject)}
                        onMouseLeave={() =>
                          interaction.restorePreview(subject)
                        }
                        onClick={(event) => {
                          event.stopPropagation();
                          interaction.select(subject);
                        }}
                      />
                    );
                  })}

                  {rings.map((ring) => {
                    const facts = loopFactsById.get(ring.id)!;
                    const subject: GraphSelectionSubject = {
                      kind: 'loop-lane',
                      id: ring.id,
                    };
                    const selectedLane = sameGraphSelection(
                      interaction.selected,
                      subject,
                    );
                    const emphasizedLane = sameGraphSelection(
                      interaction.activeSubject,
                      subject,
                    );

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
                            interactionModel.byKey.get(
                              graphSubjectKey(subject),
                            )?.accessibleName
                          }
                          onMouseEnter={() => interaction.preview(subject)}
                          onMouseLeave={() =>
                            interaction.restorePreview(subject)
                          }
                          onClick={(event) => {
                            event.stopPropagation();
                            interaction.select(subject);
                          }}
                        />
                        {ring.segments.map((segment) => {
                          const currentSegment =
                            facts.currentSegmentId === segment.edgeId;
                          const added = addedEdge(segment.edgeId);
                          const stroke = currentSegment
                            ? 'hsl(var(--info))'
                            : added
                              ? 'hsl(var(--success))'
                              : 'hsl(var(--warning) / .7)';

                          return (
                            <path
                              key={segment.edgeId}
                              data-loop-segment={segment.edgeId}
                              data-current-segment={
                                currentSegment ? 'true' : undefined
                              }
                              data-added={added ? 'true' : undefined}
                              data-route-style="legacy-loop"
                              className={cx(added && 'hg-edge-added')}
                              d={segment.path}
                              fill="none"
                              stroke={stroke}
                              strokeWidth={
                                emphasizedLane || currentSegment || added
                                  ? 2
                                  : 1.5
                              }
                              strokeDasharray={
                                currentSegment ? undefined : '4 3'
                              }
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

                  {predicateDecisions.map((decision) => {
                    const sourceRoute = routes.get(decision.sourceRouteId);
                    if (!sourceRoute) return null;
                    const sourceActive = activeEdges.has(
                      decision.sourceRouteId,
                    );

                    return (
                      <g
                        key={decision.id}
                        data-predicate-decision-routes={decision.routingVar}
                        opacity={
                          dimEdge(decision.sourceRouteId) ? 0.3 : 1
                        }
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
                          const added = addedEdge(arm.edgeId);
                          const stroke = added
                            ? 'hsl(var(--success))'
                            : edge?.frontier
                              ? 'hsl(var(--foreground) / .85)'
                              : 'hsl(var(--muted-foreground) / .55)';

                          return (
                            <path
                              key={arm.edgeId}
                              data-edge={arm.edgeId}
                              data-decision-arm={arm.label}
                              data-route-style="solid"
                              data-frontier={
                                edge?.frontier ? 'true' : undefined
                              }
                              data-active={armActive ? 'true' : undefined}
                              data-added={added ? 'true' : undefined}
                              className={cx(added && 'hg-edge-added')}
                              d={route.path}
                              fill="none"
                              stroke={stroke}
                              strokeWidth={
                                armActive || added
                                  ? 2.5
                                  : edge?.frontier
                                    ? 2
                                    : 1.5
                              }
                              markerEnd={`url(#${
                                armActive ? 'ihg-ah-a' : 'ihg-ah'
                              })`}
                            />
                          );
                        })}
                      </g>
                    );
                  })}

                  {model.edges.map((edge) => {
                    const hyperEdgeId = routes.get(edge.id)?.hyperEdgeId ?? edge.id;
                    if (
                      decisionEdgeIds.has(edge.id) ||
                      explicitLoopOwnedEdgeIds.has(hyperEdgeId)
                    ) return null;

                    const fold = internalSeg.get(edge.id);
                    const segment = fold ?? edgeRoutes.get(edge.id);
                    if (!segment?.path) return null;

                    const active = activeEdges.has(edge.id);
                    const added = addedEdge(edge.id);
                    const projectedLoop = projectedLoopEdgeIds.has(edge.id);
                    const stroke = active
                      ? 'hsl(var(--primary))'
                      : added
                        ? 'hsl(var(--success))'
                        : projectedLoop
                          ? 'hsl(var(--warning) / .7)'
                          : edge.frontier
                            ? 'hsl(var(--foreground) / .85)'
                            : 'hsl(var(--muted-foreground) / .55)';

                    return (
                      <path
                        key={edge.id}
                        data-edge={edge.id}
                        data-serp-kind={fold?.serpKind}
                        data-route-style={
                          projectedLoop ? 'legacy-loop' : 'solid'
                        }
                        data-loop={projectedLoop ? 'true' : undefined}
                        data-frontier={
                          edge.frontier ? 'true' : undefined
                        }
                        data-active={active ? 'true' : undefined}
                        data-added={added ? 'true' : undefined}
                        className={cx(added && 'hg-edge-added')}
                        d={segment.path}
                        fill="none"
                        stroke={stroke}
                        strokeWidth={
                          active || added
                            ? 2.5
                            : edge.frontier
                              ? 2
                              : 1.5
                        }
                        strokeOpacity={dimEdge(edge.id) ? 0.3 : 1}
                        strokeDasharray={
                          projectedLoop ? '4 3' : undefined
                        }
                        markerEnd={`url(#${
                          active ? 'ihg-ah-a' : 'ihg-ah'
                        })`}
                      />
                    );
                  })}
                  <LoopRegionLayer
                    regions={paintedRegions}
                    boundaryRoutes={boundaryRoutes}
                    routes={routes}
                    boundaryFacts={boundaryInteractionFacts}
                    arrowMarkerId="ihg-ah"
                    activeArrowMarkerId="ihg-ah-a"
                    activationPaints={activationProjection.regions}
                    interactionModel={interactionModel}
                    interaction={interaction}
                    activeNodeIds={activeNodes}
                    activeEdgeIds={activeEdges}
                    hasSelection={hasSelection}
                  />
                </svg>

                {model.edges.map((edge) => {
                  const hyperEdgeId = routes.get(edge.id)?.hyperEdgeId ?? edge.id;
                  if (
                    decisionEdgeIds.has(edge.id) ||
                    edge.gates.length === 0 ||
                    projectedLoopEdgeIds.has(edge.id) ||
                    explicitLoopOwnedEdgeIds.has(hyperEdgeId)
                  ) {
                    return null;
                  }

                  const segment = edgeRoutes.get(edge.id);
                  if (!segment) return null;

                  return (
                    <div
                      key={`${edge.id}-gates`}
                      data-gate-edge={edge.id}
                      data-active={
                        activeEdges.has(edge.id) ? 'true' : undefined
                      }
                      className={cx(
                        'hg-node hg-badgewrap',
                        activeEdges.has(edge.id) && 'preview',
                        dimEdge(edge.id) && 'dim',
                      )}
                      style={{
                        left: segment.mid.x,
                        top: segment.mid.y - 26,
                      }}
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
                              sameGraphSelection(
                                interaction.selected,
                                subject,
                              ) && 'sel',
                              interaction.focusedKey ===
                                graphSubjectKey(subject) && 'kbd',
                            )}
                            data-graph-subject={graphSubjectKey(subject)}
                            tabIndex={-1}
                            aria-label={
                              interactionModel.byKey.get(
                                graphSubjectKey(subject),
                              )?.accessibleName
                            }
                            onMouseEnter={() =>
                              interaction.preview(subject)
                            }
                            onMouseLeave={() =>
                              interaction.restorePreview(subject)
                            }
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
                          interaction.focusedKey ===
                            graphSubjectKey(decisionSubject) && 'kbd',
                        )}
                        data-decision={decision.routingVar}
                        data-graph-subject={graphSubjectKey(
                          decisionSubject,
                        )}
                        aria-label={
                          interactionModel.byKey.get(
                            graphSubjectKey(decisionSubject),
                          )?.accessibleName
                        }
                        title={`${decision.alias} — ${decision.routingVar}`}
                        style={{
                          left: decision.marker.x,
                          top: decision.marker.y,
                        }}
                        onMouseEnter={() =>
                          interaction.preview(decisionSubject)
                        }
                        onMouseLeave={() =>
                          interaction.restorePreview(decisionSubject)
                        }
                        onClick={() =>
                          interaction.select(decisionSubject)
                        }
                      >
                        <span>{decision.alias}</span>
                      </button>

                      {decision.arms.map((arm) => {
                        const route = routes.get(arm.edgeId);
                        const label = route?.label;
                        if (!label) return null;

                        const state = arm.state
                          ? resolvedGateState(arm.state)
                          : null;
                        const token = state
                          ? TOKEN_VAR[GATE_STATE_TOKEN[state]]
                          : undefined;
                        const armSubject: GraphSelectionSubject = {
                          kind: 'predicate-arm',
                          id: arm.edgeId,
                        };
                        const armSelected = sameGraphSelection(
                          interaction.selected,
                          armSubject,
                        );

                        return (
                          <button
                            key={`${arm.edgeId}-label`}
                            type="button"
                            tabIndex={-1}
                            className={cx(
                              'hg-node hg-decision-arm',
                              model.current &&
                                state === 'dispatched' &&
                                'hg-gate-dispatched',
                              armSelected && 'sel',
                              interaction.focusedKey ===
                                graphSubjectKey(armSubject) && 'kbd',
                              dimEdge(arm.edgeId) && 'dim',
                            )}
                            data-decision-arm-label={arm.label}
                            data-gate-state={arm.state?.toLowerCase()}
                            data-graph-subject={graphSubjectKey(
                              armSubject,
                            )}
                            title={`${arm.expression}${
                              arm.state ? ` · ${arm.state}` : ''
                            }`}
                            aria-label={
                              interactionModel.byKey.get(
                                graphSubjectKey(armSubject),
                              )?.accessibleName
                            }
                            style={{
                              left: label.x,
                              top: label.y,
                              background: token
                                ? `hsl(${token} / .12)`
                                : undefined,
                            }}
                            onMouseEnter={() =>
                              interaction.preview(armSubject)
                            }
                            onMouseLeave={() =>
                              interaction.restorePreview(armSubject)
                            }
                            onClick={() =>
                              interaction.select(armSubject)
                            }
                          >
                            {arm.label}
                          </button>
                        );
                      })}
                    </div>
                  );
                })}

                {rings.map((ring) => {
                  const facts = loopFactsById.get(ring.id)!;

                  return (
                    <div
                      key={`loop-fact-${ring.id}`}
                      className={cx(
                        'hg-node hg-loop-fact',
                        ringDim(ring) && 'dim',
                      )}
                      style={{
                        left: ring.controlPoint.x,
                        top: ring.controlPoint.y,
                      }}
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

                {model.junctions.map((junction) => {
                  if (explicitLoopOwnedEdgeIds.has(junction.edgeId)) return null;
                  const point = pos[junction.id];
                  if (!point) return null;

                  const doneRing = rings.find(
                    (ring) => ring.doneEdgeId === junction.edgeId,
                  );
                  const subject: GraphSelectionSubject = {
                    kind: 'hyperedge',
                    id: junction.edgeId,
                  };
                  const junctionSelected = sameGraphSelection(
                    interaction.selected,
                    subject,
                  );
                  const added = addedEdge(junction.edgeId);

                  return (
                    <div
                      key={junction.id}
                      role="button"
                      data-junction={junction.edgeId}
                      data-loop-done={doneRing?.id}
                      data-active={
                        junctionSelected ? 'true' : undefined
                      }
                      data-added={added ? 'true' : undefined}
                      data-graph-subject={graphSubjectKey(subject)}
                      aria-label={
                        interactionModel.byKey.get(
                          graphSubjectKey(subject),
                        )?.accessibleName ??
                        `HyperEdge ${junction.edgeId}`
                      }
                      className={cx(
                        'hg-node hg-jwrap',
                        doneRing && 'hg-loop-done',
                        junctionSelected && 'sel',
                        interaction.focusedKey ===
                          graphSubjectKey(subject) && 'kbd',
                        added && 'hg-added',
                        dimNode(junction.id) && 'dim',
                      )}
                      style={{ left: point.x, top: point.y }}
                      onMouseEnter={() => interaction.preview(subject)}
                      onMouseLeave={() =>
                        interaction.restorePreview(subject)
                      }
                      onClick={() => interaction.select(subject)}
                    >
                      {doneRing ? (
                        <>
                          <span className="hg-loop-done-rhombus">
                            <span>{doneRing.alias}</span>
                          </span>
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
                                sameGraphSelection(
                                  interaction.selected,
                                  gateSubject,
                                ) && 'sel',
                                interaction.focusedKey ===
                                  graphSubjectKey(gateSubject) && 'kbd',
                              )}
                              data-graph-subject={graphSubjectKey(
                                gateSubject,
                              )}
                              tabIndex={-1}
                              aria-label={
                                interactionModel.byKey.get(
                                  graphSubjectKey(gateSubject),
                                )?.accessibleName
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

                {model.tasks.map((task) => {
                  const point = pos[task.id];
                  const lifecycle = taskLifecycleById.get(task.id);
                  const activationPaint = activationProjection.tasks.get(task.id);
                  if (!point || !lifecycle) return null;

                  const subject: GraphSelectionSubject = {
                    kind: 'task',
                    id: task.id,
                  };
                  const selectedTask = sameGraphSelection(
                    interaction.selected,
                    subject,
                  );
                  const previewedTask = sameGraphSelection(
                    interaction.previewed,
                    subject,
                  );
                  const descriptor = interactionModel.byKey.get(
                    graphSubjectKey(subject),
                  );
                  const kind = taskTypeView(task.taskType);
                  const openable = descriptor?.destination != null;
                  const runningTime =
                    model.current &&
                    task.animated &&
                    lifecycle.key === 'in_progress' &&
                    lifecycle.timeLabel != null;
                  const settledTime =
                    lifecycle.timeLabel != null && !runningTime;
                  const added = addedNode(task.id);
                  const afterVersionLabel = task.afterVersionActivity
                    ? `${task.name}: after this Instance version, transitioned to ${task.afterVersionActivity.state}${
                        task.afterVersionActivity.at
                          ? ` at ${task.afterVersionActivity.at}`
                          : ''
                      }.`
                    : undefined;

                  return (
                    <button
                      key={task.id}
                      type="button"
                      tabIndex={-1}
                      data-task={task.id}
                      data-task-kind={kind.kind ?? 'invalid'}
                      data-state={lifecycle.key}
                      data-token={lifecycle.token}
                      data-loop-activation-paint={activationPaint?.mode}
                      data-loop-activation-id={activationPaint?.activation?.activation_id}
                      data-loop-turn-id={activationPaint?.turn?.turn_id}
                      data-motion={
                        task.animated ? lifecycle.motion : 'none'
                      }
                      data-ghost={
                        lifecycle.ghost ? 'true' : undefined
                      }
                      data-carried={
                        lifecycle.carried ? 'true' : undefined
                      }
                      data-cancelled={
                        lifecycle.cancelled ? 'true' : undefined
                      }
                      data-hovered={
                        previewedTask ? 'true' : undefined
                      }
                      data-selected={
                        selectedTask ? 'true' : undefined
                      }
                      data-added={added ? 'true' : undefined}
                      data-graph-subject={graphSubjectKey(subject)}
                      className={cx(
                        'hg-node hg-task',
                        lifecycle.wash && 'touched',
                        lifecycle.ghost && 'ghost',
                        lifecycle.carried && 'carried',
                        lifecycle.cancelled && 'cancelled',
                        task.animated &&
                          lifecycle.motion === 'running' &&
                          'running',
                        selectedTask && 'sel',
                        interaction.focusedKey ===
                          graphSubjectKey(subject) && 'kbd',
                        openable && 'hg-navigable',
                        added && 'hg-added',
                        dimNode(task.id) && 'dim',
                      )}
                      style={{
                        left: point.x,
                        top: point.y,
                        width: point.width,
                        height: point.height,
                        '--tok': lifecycle.tokenVar,
                      } as React.CSSProperties}
                      title={
                        openable
                          ? 'Double-click to open Task instance'
                          : undefined
                      }
                      aria-label={descriptor?.accessibleName}
                      onMouseEnter={() => interaction.preview(subject)}
                      onMouseLeave={() =>
                        interaction.restorePreview(subject)
                      }
                      onClick={() => interaction.select(subject)}
                      onDoubleClick={
                        openable && descriptor
                          ? () => activateSubject(descriptor)
                          : undefined
                      }
                    >
                      {lifecycle.wash && (
                        <span className="hg-fill" aria-hidden />
                      )}
                      {task.afterVersionActivity && (
                        <span
                          className="hg-after-version"
                          data-after-version={
                            task.afterVersionActivity.state
                          }
                          aria-label={afterVersionLabel}
                          title={afterVersionLabel}
                        >
                          After
                        </span>
                      )}
                      <span className="hg-meta">
                        <span className="hg-title-row">
                          <span className="hg-name">{task.name}</span>
                          <TaskKindMarker view={kind} />
                          <span className="hg-var-rail">
                            {task.routingVars
                              .filter(
                                (name) =>
                                  !(
                                    ringMemberIds.has(task.id) &&
                                    name === LOOP_CONTROL
                                  ),
                              )
                              .map((name) => {
                                const alias =
                                  routingAliasByName.get(name) ?? name;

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
                        <span
                          className="hg-subline"
                          data-lifecycle-subline
                        >
                          <span
                            className={cx(
                              runningTime && 'hg-elapsed',
                              settledTime && 'hg-duration',
                            )}
                            data-elapsed={
                              runningTime ? 'true' : undefined
                            }
                            data-duration={
                              settledTime ? 'true' : undefined
                            }
                            title={
                              settledTime &&
                              model.historical &&
                              !task.completedAt
                                ? 'Elapsed through the closing Patch'
                                : settledTime
                                  ? 'Time to complete'
                                  : undefined
                            }
                          >
                            {lifecycle.subline}
                          </span>
                        </span>
                      </span>
                    </button>
                  );
                })}

                {patchMarkerPlacements.map(
                  ({ marker, x, y, anchorKind, key }) => {
                    const accessibleLabel = patchMarkerAccessibleLabel({
                      resultingVersion: marker.resultingVersion,
                      provenance: marker.provenance,
                      appliedAt: marker.appliedAt,
                      reason: marker.reason,
                      affectedRegionCount: marker.affectedRegionCount,
                    });

                    return (
                      <button
                        key={key}
                        type="button"
                        className={cx(
                          'hg-patch-marker',
                          marker.emphasis === 'outgoing' &&
                            'is-outgoing',
                        )}
                        style={{ left: x, top: y }}
                        data-patch-marker={marker.resultingVersion}
                        data-patch-key={marker.patchKey}
                        data-marker-version={marker.resultingVersion}
                        data-marker-region={marker.regionIndex}
                        data-marker-emphasis={marker.emphasis}
                        data-marker-anchor={anchorKind}
                        aria-label={accessibleLabel}
                        title={accessibleLabel}
                        onClick={(event) => {
                          event.stopPropagation();
                          activatePatch(marker.resultingVersion);
                        }}
                      >
                        <PatchMarker
                          version={marker.resultingVersion}
                          emphasis={marker.emphasis}
                        />
                      </button>
                    );
                  },
                )}

                {showCodes &&
                  model.tasks.map((task) => {
                    const point = pos[task.id];
                    if (!point) return null;

                    return (
                      <span
                        key={`code-${task.id}`}
                        data-node-code={task.code}
                        className={cx(
                          'hg-code hg-code-node',
                          dimNode(task.id) && 'dim',
                        )}
                        style={{
                          left: point.x - 89,
                          top: point.y - 27,
                        }}
                        title={`node ${task.code} · ${task.id}`}
                      >
                        {task.code}
                      </span>
                    );
                  })}

                {showCodes &&
                  model.junctions.map((junction) => {
                    if (explicitLoopOwnedEdgeIds.has(junction.edgeId)) return null;
                    const point = pos[junction.id];
                    if (!point) return null;

                    return (
                      <span
                        key={`code-${junction.id}`}
                        data-edge-code={junction.code}
                        className={cx(
                          'hg-code hg-code-edge',
                          dimNode(junction.id) && 'dim',
                        )}
                        style={{
                          left: point.x,
                          top: point.y - 22,
                        }}
                        title={`edge ${junction.code} · ${junction.edgeId}`}
                      >
                        {junction.code}
                      </span>
                    );
                  })}

                {showCodes &&
                  model.edges.map((edge) => {
                    if (!edge.code) return null;
                    const midpoint = edgeMid(edge);
                    if (!midpoint) return null;

                    return (
                      <span
                        key={`code-${edge.id}`}
                        data-edge-code={edge.code}
                        className={cx(
                          'hg-code hg-code-edge',
                          dimEdge(edge.id) && 'dim',
                        )}
                        style={{
                          left: midpoint.x,
                          top: midpoint.y + 13,
                        }}
                        title={`edge ${edge.code} · ${edge.id}`}
                      >
                        {edge.code}
                      </span>
                    );
                  })}
              </div>
            </div>

            <GraphInspector
              interaction={interaction}
              onActivate={activateSubject}
            />

            {visibleDiagnostics.length > 0 && (
              <div
                className="hg-diagnostics"
                role="status"
                aria-label="Graph diagnostics"
                tabIndex={0}
                data-invalid-loop-metadata={
                  visibleDiagnostics.some((item) => item.code === 'invalid-loop-region')
                    ? 'true'
                    : undefined
                }
              >
                {visibleDiagnostics.map((item, index) => (
                  <p key={`${item.code}:${item.subjectId ?? 'graph'}:${index}`}>
                    {item.message}
                  </p>
                ))}
              </div>
            )}
          </>
        )}
      </CardContent>
    </Card>
  );
}
