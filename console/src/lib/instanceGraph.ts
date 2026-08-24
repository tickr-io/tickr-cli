/**
 * Pure Instance-version graph model. Resolves one retained topology and its
 * exact lifetime evidence into render-ready task, HyperNode, gate, duration,
 * after-version activity, and availability projections.
 */

import type {
  InstanceSnapshot,
  SnapshotGraph,
  SnapshotTaskInstance,
  GateView,
} from '@/api/client';
import { detectChainsCore, type ChainFold, type LayoutGraph } from './hyperGraph';
import { routingVarNames } from './routingVars';
import { buildProducerGateAdjacency, type SelectionGraph } from './producerGates';
import { detectRingLanes, sequenceLoopEdges, type RingLane } from './loopLane';
import {
  computePatchRegions,
  currentVersion,
  type PatchChangedRegion,
} from './patchHistory';
import {
  buildRoutingVariableAliases,
  detectPredicateDecisions,
  type PredicateBranchEdgeInput,
  type PredicateConditionInput,
  type PredicateDecision,
  type RoutingVariableAlias,
} from './predicateBranches';

export interface LiveGateBadge {
  kind: GateView['kind'];
  state?: GateView['state'];
  /** Compact declared-condition label (signal name / predicate / duration). */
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
  /** The HyperNode's identity code — the short handle an operator reads off the
   * graph to name this node when authoring a patch. Projected server-side from
   * the node UUID; overlaid by the graph tab's identity-code toggle. */
  code: string;
  name: string;
  nix: string;
  routingVars: string[];
  /** State at the selected version boundary; undefined = no attempt then. */
  state?: string;
  /** Cancel provenance for the reason-aware canonical status resolver. */
  cancelReason?: string;
  /** Start time from the transition prefix retained for this version. */
  startedAt?: string;
  /** Terminal time from the transition prefix retained for this version. */
  completedAt?: string;
  /** State-at-boundary is Running, even when the selected history is frozen. */
  running: boolean;
  /** Only current-version Running state receives motion and a live clock. */
  animated: boolean;
  /** Frozen elapsed/terminal duration for historical versions and settled live tasks. */
  durationMs?: number;
  /** Latest attempt that existed within the selected version lifetime. */
  taskInstanceId?: string;
  /** First retained transition after the selected version closed. */
  afterVersionActivity?: AfterVersionActivity;
  /** A ghost node — grounded without a task instance ever running (a loop reap
   * or cancel cascade grounded a never-minted sibling). */
  ghost: boolean;
  /** A carried-forward HyperNode inherited grounded from the source run. */
  preGrounded: boolean;
  /** The node's ground kind (`success` / `failed` / `cancelled` / `pending`). */
  ground?: string;
}

export interface LiveJunctionView {
  id: string;
  edgeId: string;
  /** The HyperEdge's identity code — a fan-in/fan-out edge is rendered as a
   * junction, so its code is overlaid here. */
  code: string;
  gates: LiveGateBadge[];
}

export interface LiveEdgeView {
  id: string;
  from: string;
  to: string;
  /** The HyperEdge's identity code, for the identity-code toggle. A 1→1 edge
   * carries its own code; a junction leg (`${edgeId}:…`) carries none — the
   * whole HyperEdge's code rides its junction, not each leg. */
  code?: string;
  gates: LiveGateBadge[];
  /** A `kind = loop` edge — styled as a loop lane (dashed) rather than a plain
   * dependency arrow. */
  isLoop?: boolean;
  /** Draw this loop edge as an over-the-top arc (a self-loop, or the ring's
   * back-edge) instead of an inline bezier. Kept out of the dagre layout so the
   * layout graph stays acyclic. */
  loopArc?: boolean;
  /** A frontier edge: its source has grounded-success and its target has not
   * started, so this edge is the live boundary of the run. Statically
   * brightened (no animation — honest under the 5s poll). */
  frontier?: boolean;
  /** Completed loop turns, on a back-edge arc only: the count of transitions
   * into `Parked` on the arc endpoints' latest attempts. A loop turn parks and
   * re-queues the SAME instance (attempt never increments on a turn), so the
   * transition history is the one honest turn record the snapshot carries. */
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
  /** Explicit selection resolved by this pure model; null input means current. */
  version: number;
  current: boolean;
  historical: boolean;
  boundaryAt?: string;
  availability: InstanceVersionGraphAvailability;
  /** Retained topology for delta rendering; absent only for invalid/unavailable versions. */
  topology?: SnapshotGraph;
  layout: LayoutGraph;
  tasks: LiveTaskNodeView[];
  junctions: LiveJunctionView[];
  edges: LiveEdgeView[];
  /** Spatial boundaries for the selected version's producing/closing Patches. */
  patchMarkers: PatchMarkerView[];
  /** Stable short aliases used by task chips and the graph-level legend. */
  routingAliases: RoutingVariableAlias[];
  /** Display-only rails for simple, mutually exclusive predicate forks. */
  decisions: PredicateDecision[];
  /** Detected loop rings oriented as lanes (entry first, deterministic) — the
   * renderer collapses each multi-member lane into one dagre placeholder and
   * expands it as a single horizontal row, identical to the static tab. */
  ringLanes: RingLane[];
  /** producer↔gate adjacency for the producer→gate selection highlight. Derived
   * from definition topology only (the shared helper), so it is identical for
   * every instance of this workflow — liveness plays no part. */
  selection: SelectionGraph;
  /** Maximal linear chains, folded into serpentine blocks by the shared layout.
   * Detected off the snapshot's own edge kind + arity, so the live graph folds a
   * long spine identically to the static definition graph. */
  chains: ChainFold[];
}

export function gateLabel(g: GateView): string {
  if (g.kind === 'signal') return g.signal_name ?? 'signal';
  if (g.kind === 'predicate')
    return `${g.routing_var ?? '?'} ${g.op ?? ''} ${g.value != null ? JSON.stringify(g.value.value) : ''}`.trim();
  if (g.kind === 'timer') return g.duration_secs != null ? `${g.duration_secs}s` : 'timer';
  return g.kind;
}

function liveGates(gates: GateView[], animated: boolean): LiveGateBadge[] {
  return gates.map((g) => ({
    kind: g.kind,
    state: g.state || undefined,
    label: gateLabel(g),
    animated: animated && g.state === 'Dispatched',
  }));
}

function predicateCondition(gate: GateView): PredicateConditionInput | null {
  if (gate.kind !== 'predicate' || !gate.routing_var || !gate.op) return null;
  return {
    routingVar: gate.routing_var,
    op: gate.op,
    value: gate.value,
    expression: gate.predicate ?? undefined,
    state: gate.state,
  };
}

interface TaskProjection {
  id: string;
  state: string;
  cancel_reason?: string | null;
  started_at?: string;
  completed_at?: string;
  attempt: number;
  parks: number;
  durationMs?: number;
}

const TERMINAL_TASK_STATES: Record<string, true> = {
  Completed: true,
  Failed: true,
  Cancelled: true,
};

function durationBetween(start: string | undefined, end: string | undefined): number | undefined {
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
      gates: edge.gates.map((gate) => ({ ...gate, state: '', transitions: [] })),
    })),
  };
}

function projectClosingGraph(topology: SnapshotGraph, closing: SnapshotGraph): SnapshotGraph {
  const closingNodes = new Map(closing.nodes.map((node) => [node.id, node]));
  const closingEdges = new Map(closing.edges.map((edge) => [edge.id, edge]));
  return {
    ...topology,
    nodes: topology.nodes.map((node) => ({ ...node, ...closingNodes.get(node.id) })),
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
  const retained = task.transitions.slice(0, transitionCount);
  const state = retained.at(-1)?.to ?? task.transitions[0]?.from ?? task.state;
  const startedAt =
    retained.find((transition) => transition.to === 'Running')?.at ??
    (state === 'Running' ? (task.started_at ?? undefined) : undefined);
  const completedAt = retained.find((transition) =>
    TERMINAL_TASK_STATES[transition.to],
  )?.at;
  return {
    id: task.id,
    state,
    cancel_reason: state === 'Cancelled' ? task.cancel_reason : undefined,
    started_at: startedAt,
    completed_at: completedAt,
    attempt: task.attempt,
    parks: retained.filter((transition) => transition.to === 'Parked').length,
    durationMs: durationBetween(startedAt, completedAt ?? boundaryAt),
  };
}

function laterActivity(
  task: SnapshotTaskInstance,
  transitionCount: number,
): AfterVersionActivity | undefined {
  const transition = task.transitions[transitionCount];
  if (transition) {
    return { taskInstanceId: task.id, state: transition.to, at: transition.at };
  }
  if (transitionCount === 0 && task.transitions.length === 0) {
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
  return new Date(candidate.at).getTime() < new Date(current.at).getTime() ? candidate : current;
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
          .map((patch) => ({ patch, emphasis: 'incoming' as const }))
      : []),
    ...(version < latestVersion
      ? patches
          .filter((patch) => patch.version === version + 1)
          .map((patch) => ({ patch, emphasis: 'outgoing' as const }))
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

/**
 * Build one render-ready Instance-version graph. Historical topology, lifecycle,
 * durations, and later activity are cut by retained transition ordinals; missing
 * evidence stays explicit and never falls through to latest state.
 */
export function buildInstanceGraphModel(
  snapshot: InstanceSnapshot,
  selectedVersion: number | null = null,
): InstanceGraphModel {
  const latestVersion = currentVersion(snapshot);
  const version = selectedVersion ?? latestVersion;
  const invalidSelection =
    !Number.isSafeInteger(version) || version < 0;
  const versionInRange = !invalidSelection && version <= latestVersion;
  const current = versionInRange && version === latestVersion;
  const historical = versionInRange && version < latestVersion;
  const topology = !versionInRange
    ? undefined
    : current
      ? snapshot.graph
      : snapshot.version_snapshots?.[String(version)];
  const closure = historical ? snapshot.version_closures?.[String(version)] : undefined;
  const patchMarkers = buildPatchMarkers(snapshot, version, latestVersion, topology);
  const taskByInstance = new Map(snapshot.task_instances.map((task) => [task.id, task]));
  const closureIsComplete =
    closure != null &&
    closure.resulting_version === version + 1 &&
    Object.entries(closure.task_transition_boundaries).every(
      ([id, count]) =>
        Number.isSafeInteger(count) &&
        count >= 0 &&
        taskByInstance.has(id) &&
        count <= (taskByInstance.get(id)?.transitions.length ?? -1),
    );
  const availability: InstanceVersionGraphAvailability = invalidSelection
    ? 'invalid-selection'
    : !topology
      ? 'version-unavailable'
      : historical &&
          (snapshot.lifetime_evidence_availability !== 'available' || !closureIsComplete)
        ? 'lifecycle-not-retained'
        : 'available';
  const graph =
    topology == null
      ? { start: '', end: '', nodes: [], edges: [] }
      : historical && availability === 'available' && closure
        ? projectClosingGraph(topology, closure.graph)
        : historical
          ? neutralTopology(topology)
          : topology;
  const boundaryAt = historical && availability === 'available' ? closure?.applied_at : undefined;
  const defById = new Map(snapshot.tasks.map((task) => [task.id, task]));

  const currentByTask = new Map<string, TaskProjection>();
  const afterByTask = new Map<string, AfterVersionActivity>();
  for (const task of snapshot.task_instances) {
    let projection: TaskProjection | undefined;
    if (current) {
      projection = {
        id: task.id,
        state: task.state,
        cancel_reason: task.cancel_reason,
        started_at: task.started_at ?? undefined,
        completed_at: task.completed_at ?? undefined,
        attempt: task.attempt,
        parks: task.transitions.filter((transition) => transition.to === 'Parked').length,
        durationMs: durationBetween(
          task.started_at ?? undefined,
          task.completed_at ?? undefined,
        ),
      };
    } else if (historical && availability === 'available' && closure && boundaryAt) {
      const transitionCount = closure.task_transition_boundaries[task.id];
      if (transitionCount != null) {
        projection = boundaryProjection(task, transitionCount, boundaryAt);
        const activity = laterActivity(task, transitionCount);
        if (activity) {
          afterByTask.set(
            task.task_id,
            earlierActivity(afterByTask.get(task.task_id), activity)!,
          );
        }
      } else {
        const activity = laterActivity(task, 0);
        if (activity) {
          afterByTask.set(
            task.task_id,
            earlierActivity(afterByTask.get(task.task_id), activity)!,
          );
        }
      }
    }
    if (projection) {
      const seen = currentByTask.get(task.task_id);
      if (!seen || projection.attempt > seen.attempt) currentByTask.set(task.task_id, projection);
    }
  }

  const taskIds = new Set(graph.nodes.filter((node) => node.kind === 'task').map((node) => node.id));
  const codeByNode = new Map(graph.nodes.map((node) => [node.id, node.code]));
  const nodeById = new Map(graph.nodes.map((node) => [node.id, node]));

  const tasks: LiveTaskNodeView[] = [...taskIds].map((id) => {
    const def = defById.get(id);
    const task = currentByTask.get(id);
    const node = nodeById.get(id);
    const running = task?.state === 'Running';
    return {
      id,
      code: codeByNode.get(id) ?? '',
      name: def?.name ?? id,
      nix: def?.nix_expression_path ?? '',
      routingVars: routingVarNames(def?.routing_vars),
      state: task?.state,
      cancelReason: task?.cancel_reason ?? undefined,
      startedAt: task?.started_at,
      completedAt: task?.completed_at,
      running,
      animated: current && running,
      durationMs: task?.durationMs,
      taskInstanceId: task?.id,
      afterVersionActivity: afterByTask.get(id),
      ghost: availability === 'available' ? (node?.ghost ?? false) : false,
      preGrounded: availability === 'available' ? (node?.pre_grounded ?? false) : false,
      ground: availability === 'available' ? node?.ground : undefined,
    };
  });
  const routingAliases = buildRoutingVariableAliases(
    tasks.flatMap((task) => task.routingVars),
    current ? snapshot.routing_variables : {},
  );
  const producerRoutingVars = new Map(
    tasks.map((task) => [task.id, new Set(task.routingVars)]),
  );
  const branchEdges: PredicateBranchEdgeInput[] = graph.edges.map((edge) => ({
    id: edge.id,
    sources: edge.sources.filter((source) => taskIds.has(source)),
    targets: edge.targets.filter((target) => taskIds.has(target)),
    isLoop: edge.kind === 'loop',
    gates: edge.gates.map(predicateCondition),
  }));
  const decisions = detectPredicateDecisions(branchEdges, producerRoutingVars, routingAliases);

  const layoutNodes = new Set<string>(taskIds);
  const layoutEdges: { from: string; to: string }[] = [];
  const junctions: LiveJunctionView[] = [];
  const edges: LiveEdgeView[] = [];
  // 1→1 loop edges are deferred to a second pass: only once the acyclic base
  // graph is built can a forward ring step be told from the cycle's back-edge.
  const loopEdges: { id: string; code: string; from: string; to: string; gates: LiveGateBadge[] }[] =
    [];

  // Entry hints for ring-lane orientation: a member targeted by any non-loop
  // edge (including one from the start sentinel) is where control enters.
  const entryHints = new Set<string>();
  for (const e of graph.edges) {
    if (e.kind === 'loop') continue;
    for (const t of e.targets) if (taskIds.has(t)) entryHints.add(t);
  }

  for (const e of graph.edges) {
    // Start/end sentinels are structural and not drawn.
    const sources = e.sources.filter((s) => taskIds.has(s));
    const targets = e.targets.filter((t) => taskIds.has(t));
    if (sources.length === 0 || targets.length === 0) continue;

    const gates = liveGates(e.gates, current);

    if (e.kind === 'loop' && sources.length === 1 && targets.length === 1) {
      loopEdges.push({ id: e.id, code: e.code, from: sources[0], to: targets[0], gates });
      continue;
    }

    const isHyper = sources.length > 1 || targets.length > 1;

    if (isHyper) {
      const jid = `junction:${e.id}`;
      // The whole HyperEdge's identity code rides its junction; its legs carry
      // none, so the toggle labels each edge exactly once.
      junctions.push({ id: jid, edgeId: e.id, code: e.code, gates });
      layoutNodes.add(jid);
      for (const s of sources) {
        layoutEdges.push({ from: s, to: jid });
        edges.push({ id: `${e.id}:${s}->j`, from: s, to: jid, gates: [] });
      }
      for (const t of targets) {
        layoutEdges.push({ from: jid, to: t });
        edges.push({ id: `${e.id}:j->${t}`, from: jid, to: t, gates: [] });
      }
    } else {
      layoutEdges.push({ from: sources[0], to: targets[0] });
      edges.push({ id: e.id, code: e.code, from: sources[0], to: targets[0], gates });
    }
  }

  // Sequence the loop edges. A detected ring becomes a lane: forward steps
  // enter the layout (collapsed into the lane placeholder by the renderer),
  // and the DETERMINISTIC back-edge — last member into the entry — becomes the
  // over-the-top arc, carrying the turn counter (the loop's one temporal
  // answer, derived from the Parked history of the arc's endpoints). Loop
  // edges that don't form a clean ring fall back to reachability sequencing.
  const ringLanes = detectRingLanes(loopEdges, (id) => entryHints.has(id));
  const laneMember = new Set(ringLanes.flatMap((r) => r.members));
  const backIds = new Set(ringLanes.map((r) => r.backEdgeId));
  for (const le of loopEdges) {
    if (laneMember.has(le.from) && !backIds.has(le.id)) {
      layoutEdges.push({ from: le.from, to: le.to });
    }
  }
  const rest = loopEdges.filter((le) => !laneMember.has(le.from));
  const restArcs = sequenceLoopEdges(layoutEdges, rest);
  const restArcById = new Map(rest.map((le, i) => [le.id, restArcs[i]]));
  const parks = (id: string) => currentByTask.get(id)?.parks ?? 0;
  for (const le of loopEdges) {
    const arc = laneMember.has(le.from) ? backIds.has(le.id) : (restArcById.get(le.id) ?? false);
    const turns = arc ? Math.max(parks(le.from), parks(le.to)) : 0;
    edges.push({
      id: le.id,
      code: le.code,
      from: le.from,
      to: le.to,
      gates: le.gates,
      isLoop: true,
      loopArc: arc,
      turns: turns > 0 ? turns : undefined,
    });
  }

  // Frontier edges: a grounded-success source feeding a not-yet-started target —
  // the live boundary of the run. Marked here (liveness-derived) so the renderer
  // brightens them statically; junction legs never qualify (a junction id is not
  // a task id, so it is neither completed nor never-minted).
  const isCompleted = (id: string) => currentByTask.get(id)?.state === 'Completed';
  const isNeverStarted = (id: string) => taskIds.has(id) && !currentByTask.has(id);
  for (const e of edges) {
    if (isCompleted(e.from) && isNeverStarted(e.to)) e.frontier = true;
  }

  // selection-graph: producer↔gate adjacency via the same shared helper the
  // static detail graph reads, so the live producer→gate highlight can't drift
  // from the static one. This surface extracts each edge's predicate `reads`
  // from the typed `GateView.routing_var`, keyed by the substrate edge id.
  const selection = buildProducerGateAdjacency(
    tasks,
    graph.edges.map((e) => ({
      id: e.id,
      reads: e.gates
        .filter((g) => g.kind === 'predicate' && g.routing_var)
        .map((g) => g.routing_var as string),
    })),
  );

  // Chain folding off the snapshot's own edges — same detector the definition
  // graph runs, so a long serial spine folds into the same serpentine here.
  const chains = detectChainsCore(
    graph.edges.map((e) => ({
      sources: e.sources,
      targets: e.targets,
      isLoop: e.kind === 'loop',
    })),
    taskIds,
    graph.nodes.filter((n) => n.kind === 'task').map((n) => n.id),
  );

  return {
    version,
    current,
    historical,
    boundaryAt,
    availability,
    topology,
    layout: { nodes: [...layoutNodes], edges: layoutEdges },
    tasks,
    junctions,
    edges,
    routingAliases,
    patchMarkers,
    decisions,
    selection,
    ringLanes,
    chains,
  };
}

