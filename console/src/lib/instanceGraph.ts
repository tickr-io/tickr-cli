import type {
  GateView,
  InstanceSnapshot,
  SnapshotGraph,
  SnapshotTaskInstance,
} from '@/api/client';
import {
  normalizeFlow,
  projectFlowTopology,
  type FlowDiagnostic,
  type FlowModel,
  type FlowTopology,
} from './flowModel';
import type { ChainFold, LayoutGraph } from './hyperGraph';
import type { SelectionGraph } from './producerGates';
import type { RingLane } from './loopLane';
import {
  computePatchRegions,
  currentVersion,
  type PatchChangedRegion,
} from './patchHistory';
import type { PredicateDecision, RoutingVariableAlias } from './predicateBranches';

export interface LiveGateBadge {
  kind: GateView['kind'];
  state?: GateView['state'];
  label: string;
  /** Historical gate evidence is always static, including Dispatched gates. */
  animated: boolean;
}

export interface AfterVersionActivity {
  taskInstanceId: string;
  state: string;
  at?: string;
}

export type InstanceVersionGraphAvailability =
  | 'available'
  | 'lifecycle-not-retained'
  | 'version-unavailable'
  | 'invalid-selection';

export interface LiveTaskNodeView {
  id: string;
  code: string;
  name: string;
  nix: string;
  taskType?: string;
  routingVars: string[];
  state?: string;
  cancelReason?: string;
  startedAt?: string;
  completedAt?: string;
  transitions: SnapshotTaskInstance['transitions'];
  running: boolean;
  /** Only current-version running state receives motion and a live clock. */
  animated: boolean;
  /** Frozen elapsed or terminal duration when retained evidence permits it. */
  durationMs?: number;
  taskInstanceId?: string;
  /** First retained activity after the selected version closed. */
  afterVersionActivity?: AfterVersionActivity;
  ghost: boolean;
  preGrounded: boolean;
  ground?: string;
}

export interface LiveJunctionView {
  id: string;
  edgeId: string;
  code: string;
  gates: LiveGateBadge[];
}

export interface LiveEdgeView {
  id: string;
  from: string;
  to: string;
  code?: string;
  gates: LiveGateBadge[];
  isLoop?: boolean;
  loopArc?: boolean;
  frontier?: boolean;
  turns?: number;
}

export interface PatchMarkerView {
  patchKey: string;
  resultingVersion: number;
  priorVersion: number;
  provenance: string;
  appliedAt: string;
  reason: string | null;
  affectedRegionCount: number;
  regionIndex: number;
  emphasis: 'incoming' | 'outgoing';
  region: PatchChangedRegion;
}

export interface InstanceGraphModel {
  flow: FlowModel;
  topology: FlowTopology;
  diagnostics: FlowDiagnostic[];
  /** Explicit selection resolved by this pure model; null input means current. */
  version: number;
  current: boolean;
  historical: boolean;
  boundaryAt?: string;
  availability: InstanceVersionGraphAvailability;
  /** Retained substrate topology used to build the normalized flow projection. */
  snapshotTopology?: SnapshotGraph;
  layout: LayoutGraph;
  tasks: LiveTaskNodeView[];
  junctions: LiveJunctionView[];
  edges: LiveEdgeView[];
  patchMarkers: PatchMarkerView[];
  routingAliases: RoutingVariableAlias[];
  decisions: PredicateDecision[];
  ringLanes: RingLane[];
  selection: SelectionGraph;
  chains: ChainFold[];
}

type TaskTransitions = NonNullable<SnapshotTaskInstance['transitions']>;

interface TaskProjection {
  id: string;
  state: string;
  cancelReason?: string;
  startedAt?: string;
  completedAt?: string;
  transitions: TaskTransitions;
  attempt: number;
  parks: number;
  durationMs?: number;
}

const TERMINAL_TASK_STATES: Record<string, true> = {
  Completed: true,
  Failed: true,
  Cancelled: true,
};

const EMPTY_GRAPH: SnapshotGraph = {
  start: '',
  end: '',
  nodes: [],
  edges: [],
};

export function gateLabel(gate: GateView): string {
  if (gate.kind === 'signal') return gate.signal_name ?? 'signal';
  if (gate.kind === 'predicate') {
    const value = gate.value != null ? JSON.stringify(gate.value.value) : '';
    return `${gate.routing_var ?? '?'} ${gate.op ?? ''} ${value}`.trim();
  }
  if (gate.kind === 'timer') {
    return gate.duration_secs != null ? `${gate.duration_secs}s` : 'timer';
  }
  return gate.kind;
}

function liveGate(
  kind: string,
  state: string | undefined,
  label: string,
  current: boolean,
): LiveGateBadge {
  const projectedState = state
    ? (state as GateView['state'])
    : current
      ? ('Idle' as GateView['state'])
      : undefined;

  return {
    kind: kind as GateView['kind'],
    state: projectedState,
    label,
    animated: current && projectedState === 'Dispatched',
  };
}

function transitionsOf(task: SnapshotTaskInstance): TaskTransitions {
  return (task.transitions ?? []) as TaskTransitions;
}

function normalizedState(state: string | undefined): string | undefined {
  return state?.toLowerCase().replaceAll('_', '').replaceAll(' ', '');
}

function isRunningState(state: string | undefined): boolean {
  const normalized = normalizedState(state);
  return normalized === 'running' || normalized === 'inprogress';
}

function isCompletedState(state: string | undefined): boolean {
  return normalizedState(state) === 'completed';
}

function durationBetween(
  start: string | undefined,
  end: string | undefined,
): number | undefined {
  if (!start || !end) return undefined;
  const startMs = new Date(start).getTime();
  const endMs = new Date(end).getTime();
  return Number.isFinite(startMs) && Number.isFinite(endMs)
    ? Math.max(0, endMs - startMs)
    : undefined;
}

function neutralTopology(topology: SnapshotGraph): SnapshotGraph {
  return {
    ...topology,
    nodes: topology.nodes.map((node) => ({
      ...node,
      ground: 'pending',
      grounded_at: null,
      ghost: false,
      pre_grounded: false,
    })),
    edges: topology.edges.map((edge) => ({
      ...edge,
      gates: edge.gates.map((gate) => ({
        ...gate,
        state: '',
        transitions: [],
      })),
    })),
  };
}

function projectClosingGraph(
  topology: SnapshotGraph,
  closing: SnapshotGraph,
): SnapshotGraph {
  const closingNodes = new Map(closing.nodes.map((node) => [node.id, node]));
  const closingEdges = new Map(closing.edges.map((edge) => [edge.id, edge]));

  return {
    ...topology,
    nodes: topology.nodes.map((node) => ({
      ...node,
      ...closingNodes.get(node.id),
    })),
    edges: topology.edges.map((edge) => {
      const projected = closingEdges.get(edge.id);
      return projected ? { ...edge, ...projected } : edge;
    }),
  };
}

function boundaryProjection(
  task: SnapshotTaskInstance,
  transitionCount: number,
  boundaryAt: string,
): TaskProjection {
  const allTransitions = transitionsOf(task);
  const retained = allTransitions.slice(0, transitionCount);
  const lastTransition = retained[retained.length - 1];
  const state = lastTransition?.to ?? allTransitions[0]?.from ?? task.state;
  const startedAt =
    retained.find((transition) => transition.to === 'Running')?.at ??
    (isRunningState(state) ? (task.started_at ?? undefined) : undefined);
  const completedAt = retained.find(
    (transition) => TERMINAL_TASK_STATES[transition.to],
  )?.at;

  return {
    id: task.id,
    state,
    cancelReason:
      normalizedState(state) === 'cancelled'
        ? (task.cancel_reason ?? undefined)
        : undefined,
    startedAt,
    completedAt,
    transitions: retained as TaskTransitions,
    attempt: task.attempt,
    parks: retained.filter((transition) => transition.to === 'Parked').length,
    durationMs: durationBetween(startedAt, completedAt ?? boundaryAt),
  };
}

function laterActivity(
  task: SnapshotTaskInstance,
  transitionCount: number,
): AfterVersionActivity | undefined {
  const transitions = transitionsOf(task);
  const transition = transitions[transitionCount];

  if (transition) {
    return {
      taskInstanceId: task.id,
      state: transition.to,
      at: transition.at,
    };
  }

  if (transitionCount === 0 && transitions.length === 0) {
    return {
      taskInstanceId: task.id,
      state: task.state,
      at: task.started_at ?? task.completed_at ?? undefined,
    };
  }

  return undefined;
}

function earlierActivity(
  current: AfterVersionActivity | undefined,
  candidate: AfterVersionActivity | undefined,
): AfterVersionActivity | undefined {
  if (!candidate || !current) return candidate ?? current;
  if (!candidate.at) return current;
  if (!current.at) return candidate;

  const candidateAt = new Date(candidate.at).getTime();
  const currentAt = new Date(current.at).getTime();
  if (!Number.isFinite(candidateAt)) return current;
  if (!Number.isFinite(currentAt)) return candidate;
  return candidateAt < currentAt ? candidate : current;
}

function buildPatchMarkers(
  snapshot: InstanceSnapshot,
  version: number,
  latestVersion: number,
  displayGraph: SnapshotGraph | undefined,
): PatchMarkerView[] {
  if (!displayGraph) return [];

  const patches = snapshot.applied_patches ?? [];
  const boundaries = [
    ...(version > 0
      ? patches
          .filter((patch) => patch.version === version)
          .map((patch) => ({
            patch,
            emphasis: 'incoming' as const,
          }))
      : []),
    ...(version < latestVersion
      ? patches
          .filter((patch) => patch.version === version + 1)
          .map((patch) => ({
            patch,
            emphasis: 'outgoing' as const,
          }))
      : []),
  ];

  return boundaries.flatMap(({ patch, emphasis }) => {
    const regions = computePatchRegions(snapshot, patch, displayGraph);
    return regions.map((region, regionIndex) => ({
      patchKey: patch.patch_key,
      resultingVersion: patch.version,
      priorVersion: patch.prior_version,
      provenance: patch.provenance,
      appliedAt: patch.applied_at,
      reason: patch.reason ?? null,
      affectedRegionCount: regions.length,
      regionIndex,
      emphasis,
      region,
    }));
  });
}

export function buildInstanceGraphModel(
  snapshot: InstanceSnapshot,
  selectedVersionOrGraph: number | null | SnapshotGraph = null,
): InstanceGraphModel {
  const latestVersion = currentVersion(snapshot);
  const explicitGraph =
    typeof selectedVersionOrGraph === 'object' &&
    selectedVersionOrGraph !== null
      ? selectedVersionOrGraph
      : undefined;
  const selectedVersion =
    typeof selectedVersionOrGraph === 'number'
      ? selectedVersionOrGraph
      : null;
  const version = selectedVersion ?? latestVersion;
  const invalidSelection = !Number.isSafeInteger(version) || version < 0;
  const versionInRange = !invalidSelection && version <= latestVersion;
  const current = explicitGraph != null || (versionInRange && version === latestVersion);
  const historical =
    explicitGraph == null && versionInRange && version < latestVersion;

  const snapshotTopology = explicitGraph
    ? explicitGraph
    : !versionInRange
      ? undefined
      : current
        ? snapshot.graph
        : snapshot.version_snapshots?.[String(version)];

  const closure = historical
    ? snapshot.version_closures?.[String(version)]
    : undefined;
  const taskByInstance = new Map(
    snapshot.task_instances.map((task) => [task.id, task]),
  );
  const closureIsComplete =
    closure != null &&
    closure.resulting_version === version + 1 &&
    Object.entries(closure.task_transition_boundaries).every(
      ([id, count]) =>
        Number.isSafeInteger(count) &&
        count >= 0 &&
        taskByInstance.has(id) &&
        count <= transitionsOf(taskByInstance.get(id)!).length,
    );

  const availability: InstanceVersionGraphAvailability = invalidSelection
    ? 'invalid-selection'
    : !snapshotTopology
      ? 'version-unavailable'
      : historical &&
          (snapshot.lifetime_evidence_availability !== 'available' ||
            !closureIsComplete)
        ? 'lifecycle-not-retained'
        : 'available';

  const graph =
    snapshotTopology == null
      ? EMPTY_GRAPH
      : historical && availability === 'available' && closure
        ? projectClosingGraph(snapshotTopology, closure.graph)
        : historical
          ? neutralTopology(snapshotTopology)
          : snapshotTopology;
  const boundaryAt =
    historical && availability === 'available'
      ? closure?.applied_at
      : undefined;
  const patchMarkers = buildPatchMarkers(
    snapshot,
    version,
    latestVersion,
    snapshotTopology,
  );

  const currentByTask = new Map<string, TaskProjection>();
  const afterByTask = new Map<string, AfterVersionActivity>();

  for (const task of snapshot.task_instances) {
    const transitions = transitionsOf(task);
    let projection: TaskProjection | undefined;

    if (current) {
      projection = {
        id: task.id,
        state: task.state,
        cancelReason: task.cancel_reason ?? undefined,
        startedAt: task.started_at ?? undefined,
        completedAt: task.completed_at ?? undefined,
        transitions,
        attempt: task.attempt,
        parks: transitions.filter((transition) => transition.to === 'Parked')
          .length,
        durationMs: durationBetween(
          task.started_at ?? undefined,
          task.completed_at ?? undefined,
        ),
      };
    } else if (
      historical &&
      availability === 'available' &&
      closure &&
      boundaryAt
    ) {
      const transitionCount = closure.task_transition_boundaries[task.id];

      if (transitionCount != null) {
        projection = boundaryProjection(task, transitionCount, boundaryAt);
        const activity = laterActivity(task, transitionCount);
        if (activity) {
          const earlier = earlierActivity(
            afterByTask.get(task.task_id),
            activity,
          );
          if (earlier) afterByTask.set(task.task_id, earlier);
        }
      } else {
        const activity = laterActivity(task, 0);
        if (activity) {
          const earlier = earlierActivity(
            afterByTask.get(task.task_id),
            activity,
          );
          if (earlier) afterByTask.set(task.task_id, earlier);
        }
      }
    }

    if (projection) {
      const seen = currentByTask.get(task.task_id);
      if (!seen || projection.attempt > seen.attempt) {
        currentByTask.set(task.task_id, projection);
      }
    }
  }

  const flowSnapshot =
    current || explicitGraph
      ? snapshot
      : {
          ...snapshot,
          routing_variables: {},
        };
  const flow = normalizeFlow({
    kind: 'instance',
    snapshot: flowSnapshot,
    graph,
  });
  const topology = projectFlowTopology(flow);
  const nodeById = new Map(flow.hyperNodes.map((node) => [node.id, node]));
  const definitionById = new Map(snapshot.tasks.map((task) => [task.id, task]));

  const tasks: LiveTaskNodeView[] = flow.tasks
    .filter((task) => nodeById.has(task.id))
    .map((task) => {
      const node = nodeById.get(task.id)!;
      const definition = definitionById.get(task.id);
      const projection = currentByTask.get(task.id);
      const running = isRunningState(projection?.state);

      return {
        id: task.id,
        code: node.code ?? '',
        name: task.name,
        nix: definition?.nix_expression_path ?? '',
        taskType: task.taskType,
        routingVars: task.routingVariables,
        state: projection?.state,
        cancelReason: projection?.cancelReason,
        startedAt: projection?.startedAt,
        completedAt: projection?.completedAt,
        transitions: projection?.transitions ?? ([] as TaskTransitions),
        running,
        animated: current && running,
        durationMs: projection?.durationMs,
        taskInstanceId: projection?.id,
        afterVersionActivity: afterByTask.get(task.id),
        ghost:
          availability === 'available' ? (node.ghost ?? false) : false,
        preGrounded:
          availability === 'available' ? (node.preGrounded ?? false) : false,
        ground: availability === 'available' ? node.ground : undefined,
      };
    });

  const taskIds = new Set(tasks.map((task) => task.id));
  const stateByTask = new Map(tasks.map((task) => [task.id, task.state]));
  const ownerById = new Map(
    flow.hyperEdges.map((edge) => [edge.id, edge]),
  );
  const parks = (id: string) => currentByTask.get(id)?.parks ?? 0;

  const edges: LiveEdgeView[] = topology.routes.map((route) => {
    const owner = ownerById.get(route.hyperEdgeId);
    const frontier =
      taskIds.has(route.from) &&
      taskIds.has(route.to) &&
      isCompletedState(stateByTask.get(route.from)) &&
      !currentByTask.has(route.to);

    return {
      id: route.id,
      from: route.from,
      to: route.to,
      code: route.id === route.hyperEdgeId ? owner?.code : undefined,
      gates: route.gates.map((gate) =>
        liveGate(gate.kind, gate.state, gate.label, current),
      ),
      isLoop: owner?.kind === 'loop' || undefined,
      loopArc: route.loopArc,
      frontier: frontier || undefined,
      turns: route.loopArc
        ? Math.max(parks(route.from), parks(route.to)) || undefined
        : undefined,
    };
  });

  const junctions: LiveJunctionView[] = topology.junctions.map((junction) => {
    const owner = ownerById.get(junction.hyperEdgeId);
    return {
      id: junction.id,
      edgeId: junction.hyperEdgeId,
      code: owner?.code ?? '',
      gates: junction.gates.map((gate) =>
        liveGate(gate.kind, gate.state, gate.label, current),
      ),
    };
  });

  return {
    flow,
    topology,
    diagnostics: [
      ...flow.diagnostics,
      ...topology.projectionDiagnostics,
    ],
    version,
    current,
    historical,
    boundaryAt,
    availability,
    snapshotTopology,
    layout: {
      nodes: topology.nodes,
      edges: topology.layoutEdges,
    },
    tasks,
    junctions,
    edges,
    patchMarkers,
    routingAliases: flow.routingAliases,
    decisions: topology.decisions,
    ringLanes: topology.ringLanes,
    selection: topology.selection,
    chains: topology.chains,
  };
}
