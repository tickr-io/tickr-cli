/**
 * HyperGraphLayoutModel — the UI-side translation layer between the opaque
 * `workflow_definition` blob and the Task-graph / Definition renderers
 * (DC-0004 / DC-0005). Lives in the UI only; never reaches the wire.
 *
 * One builder constructs the model from the blob; consumers read its three
 * projections without re-walking the blob:
 *   - layout-graph  → dagre input (topology + synthetic junctions for hyperedges)
 *   - render-graph  → task nodes, junction nodes, edges, gate badges, routing chips
 *   - selection-graph → producer↔gate adjacency for highlighting
 *
 * Each renderable element carries the stable id it inherits from substrate
 * (task UUID, edge UUID, `junction:{edge.id}`) — no UI-side id minting.
 */

import { routingVarNames } from './routingVars';
import { buildProducerGateAdjacency, type SelectionGraph } from './producerGates';
import { detectRingLanes, sequenceLoopEdges, type RingLane } from './loopLane';
import {
  buildRoutingVariableAliases,
  detectPredicateDecisions,
  type PredicateBranchEdgeInput,
  type PredicateConditionInput,
  type PredicateDecision,
  type RoutingVariableAlias,
} from './predicateBranches';

export type { SelectionGraph } from './producerGates';

export type GateKind = 'signal' | 'timer' | 'predicate' | 'unknown';

export interface GateBadge {
  kind: GateKind;
  raw: unknown;
}

export interface TaskNodeView {
  id: string;
  name: string;
  nix: string;
  routingVars: string[];
}

export interface JunctionNodeView {
  id: string; // `junction:{edgeId}`
  edgeId: string;
  gate?: GateBadge;
}

export interface RenderEdgeView {
  id: string;
  from: string;
  to: string;
  /** Gate riding on a 1→1 edge (hyperedge gates live on the junction). */
  gate?: GateBadge;
  /** A `kind = Loop` edge — styled as the loop lane (dashed) rather than a
   * plain dependency arrow. */
  isLoop?: boolean;
  /** The cycle's back-edge (or a self-loop) — kept out of the dagre layout so
   * it stays acyclic, and drawn as an over-the-top arc. */
  loopArc?: boolean;
}

export interface LayoutGraph {
  nodes: string[];
  edges: { from: string; to: string }[];
}

export interface RenderGraph {
  tasks: TaskNodeView[];
  junctions: JunctionNodeView[];
  edges: RenderEdgeView[];
}

export interface HyperGraphLayoutModel {
  layout: LayoutGraph;
  render: RenderGraph;
  selection: SelectionGraph;
  /** Stable short aliases used by task chips and the graph-level legend. */
  routingAliases: RoutingVariableAlias[];
  /** Display-only rails for simple, mutually exclusive predicate forks. */
  decisions: PredicateDecision[];
  /** Detected loop rings, oriented as lanes (entry first, deterministic). The
   * renderer collapses each multi-member lane into one dagre placeholder and
   * expands it as a single horizontal row. */
  ringLanes: RingLane[];
  /** Maximal linear chains folded into serpentine blocks by the shared layout —
   * computed here so the two graph surfaces read the same `chains` field. */
  chains: ChainFold[];
}

interface RawEdge {
  id?: string;
  sources?: string[];
  targets?: string[];
  gates?: unknown[];
  /** Author-declared edge role: `Control` | `Data` | `Loop` after the API
   * boundary's `normalizeWorkflowDefinition` conversion. */
  kind?: string;
}

function gatePayload(gate: unknown, variant: string): Record<string, unknown> | undefined {
  if (!gate || typeof gate !== 'object' || Array.isArray(gate)) return undefined;
  // Workflow definitions are normalized once in `useWorkflowDetail`; this
  // assertion names that boundary invariant instead of recreating wire parsing.
  const normalizedGate = gate as Record<string, unknown>;
  const payload = normalizedGate[variant];
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return undefined;
  return payload as Record<string, unknown>;
}

/** Classify a normalized substrate gate by its `Gate` enum variant. */
function gateBadge(gates: unknown[] | undefined): GateBadge | undefined {
  if (!gates || gates.length === 0) return undefined;
  if (gates.length > 1) {
    // The substrate allows multiple ANDed gates per edge, but no DSL
    // constructor emits more than one today. Surface the case if it ever lands.
    console.warn(`edge has ${gates.length} gates; rendering the first (multi-gate UX deferred)`);
  }
  const gate = gates[0];
  let kind: GateKind = 'unknown';
  if (gate && typeof gate === 'object' && !Array.isArray(gate)) {
    const normalizedGate = gate as Record<string, unknown>;
    const key = Object.keys(normalizedGate)[0];
    if (key === 'SignalReceived' || key === 'Satisfied') kind = 'signal';
    else if (key === 'TimerElapsed') kind = 'timer';
    else if (key === 'PredicateHolds') kind = 'predicate';
  }
  return { kind, raw: gate };
}

/** Extract the routing variable read by a normalized predicate gate. */
function gateReads(gates: unknown[] | undefined): string[] {
  if (!gates) return [];
  const out: string[] = [];
  for (const gate of gates) {
    const routingVar = gatePayload(gate, 'PredicateHolds')?.routing_var;
    if (typeof routingVar === 'string') out.push(routingVar);
  }
  return out;
}

function predicateCondition(gate: unknown): PredicateConditionInput | null {
  const predicate = gatePayload(gate, 'PredicateHolds');
  if (!predicate) return null;
  const routingVar = predicate.routing_var;
  const rawOp = predicate.op;
  if (typeof routingVar !== 'string') return null;
  const op = rawOp === 0 ? 'Eq' : typeof rawOp === 'string' ? rawOp : `ProtoOp:${String(rawOp)}`;
  return { routingVar, op, value: predicate.value };
}

export function buildHyperGraphModel(
  definition: Record<string, unknown> | undefined,
): HyperGraphLayoutModel {
  const tasksRaw = (definition?.tasks as Record<string, Record<string, unknown>>) ?? {};
  const tg = (definition?.task_graph as Record<string, unknown>) ?? {};
  const edgesRaw = (tg.edges as Record<string, RawEdge>) ?? {};

  const taskIds = new Set(Object.keys(tasksRaw));
  const tasks: TaskNodeView[] = Object.entries(tasksRaw).map(([id, t]) => ({
    id,
    name: (t.name as string) ?? id,
    nix: (t.nix_expression_path as string) ?? '',
    routingVars: routingVarNames(t.routing_vars),
  }));
  const routingAliases = buildRoutingVariableAliases(tasks.flatMap((task) => task.routingVars));
  const producerRoutingVars = new Map(
    tasks.map((task) => [task.id, new Set(task.routingVars)]),
  );
  const branchEdges: PredicateBranchEdgeInput[] = Object.entries(edgesRaw).map(
    ([edgeId, edge]) => ({
      id: edgeId,
      sources: (edge.sources ?? []).filter((source) => taskIds.has(source)),
      targets: (edge.targets ?? []).filter((target) => taskIds.has(target)),
      isLoop: (edge.kind ?? '').toLowerCase() === 'loop',
      gates: (edge.gates ?? []).map(predicateCondition),
    }),
  );
  const decisions = detectPredicateDecisions(branchEdges, producerRoutingVars, routingAliases);

  const layoutNodes = new Set<string>(taskIds);
  const layoutEdges: { from: string; to: string }[] = [];
  const junctions: JunctionNodeView[] = [];
  const renderEdges: RenderEdgeView[] = [];
  // 1→1 loop edges are deferred to a second pass: only once the acyclic base
  // graph is built can a forward ring step be told from the cycle's back-edge.
  const loopEdges: { id: string; from: string; to: string; gate?: GateBadge }[] = [];

  // Entry hints for ring-lane orientation: a member targeted by any non-loop
  // edge is where control enters the ring. Read from the RAW edges (before
  // sentinel filtering) because the entry edge usually comes FROM the start
  // sentinel and would otherwise be invisible here.
  const entryHints = new Set<string>();
  for (const edge of Object.values(edgesRaw)) {
    if ((edge.kind ?? '').toLowerCase() === 'loop') continue;
    for (const target of edge.targets ?? []) if (taskIds.has(target)) entryHints.add(target);
  }

  for (const [edgeId, e] of Object.entries(edgesRaw)) {
    // Keep only task↔task endpoints; edges touching the start/end sentinels are
    // structural and not drawn.
    const sources = (e.sources ?? []).filter((s) => taskIds.has(s));
    const targets = (e.targets ?? []).filter((t) => taskIds.has(t));
    if (sources.length === 0 || targets.length === 0) continue;

    const gate = gateBadge(e.gates);

    if ((e.kind ?? '').toLowerCase() === 'loop' && sources.length === 1 && targets.length === 1) {
      loopEdges.push({ id: edgeId, from: sources[0], to: targets[0], gate });
      continue;
    }

    const isHyper = sources.length > 1 || targets.length > 1;

    if (isHyper) {
      const jid = `junction:${edgeId}`;
      junctions.push({ id: jid, edgeId, gate });
      layoutNodes.add(jid);
      for (const s of sources) {
        layoutEdges.push({ from: s, to: jid });
        renderEdges.push({ id: `${edgeId}:${s}->j`, from: s, to: jid });
      }
      for (const t of targets) {
        layoutEdges.push({ from: jid, to: t });
        renderEdges.push({ id: `${edgeId}:j->${t}`, from: jid, to: t });
      }
    } else {
      layoutEdges.push({ from: sources[0], to: targets[0] });
      renderEdges.push({ id: edgeId, from: sources[0], to: targets[0], gate });
    }
  }

  // Sequence the loop edges. A detected ring becomes a lane: its forward steps
  // enter the layout (and are later collapsed into the lane placeholder by the
  // renderer), and its DETERMINISTIC back-edge — last member into the entry,
  // never blob-iteration-order — becomes the over-the-top arc. Loop edges that
  // don't form a clean ring fall back to reachability sequencing.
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
  for (const le of loopEdges) {
    renderEdges.push({
      id: le.id,
      from: le.from,
      to: le.to,
      gate: le.gate,
      isLoop: true,
      loopArc: laneMember.has(le.from) ? backIds.has(le.id) : restArcById.get(le.id),
    });
  }

  // selection-graph: routing-var producer (task) ↔ predicate gate edge reading
  // it. `useWorkflowDetail` has already normalized the canonical protobuf JSON
  // into the named-variant shape consumed by `gateReads`.
  const selection: SelectionGraph = buildProducerGateAdjacency(
    tasks,
    Object.entries(edgesRaw).map(([edgeId, e]) => ({ id: edgeId, reads: gateReads(e.gates) })),
  );

  return {
    layout: { nodes: [...layoutNodes], edges: layoutEdges },
    render: { tasks, junctions, edges: renderEdges },
    selection,
    routingAliases,
    decisions,
    ringLanes,
    chains: detectChains(definition),
  };
}

// ─── Structure-aware chain folding ──────────────────────────────────────────
// Pure helpers (no React, no dagre): detect maximal linear chains in a workflow
// definition, then place a chain's members as a compact serpentine (boustrophedon)
// grid block. The renderer collapses each chain to one dagre node, lays out the
// skeleton, then expands the placeholder back into these positions — so a long
// `impl_01 → … → verify → commit` spine fills the viewport instead of sprawling
// along one axis. All geometry is unit-testable without a layout engine.

/** Card metrics + intra-block gaps for a serpentine grid. */
export interface Cell {
  w: number;
  h: number;
  gapX: number;
  gapY: number;
}

/** A foldable linear chain: ordered head→tail task ids. */
export interface ChainFold {
  members: string[];
}

/** Connector kind between two consecutive serpentine members. */
export type SerpKind = 'h-lr' | 'h-rl' | 'turn-r' | 'turn-l';

/**
 * Detect maximal linear chains over the RAW definition blob (chain detection
 * needs `edge.kind` and true source/target arity, both dropped by
 * `buildHyperGraphModel`'s layout projection). Branch points, join points, and
 * hyperedge/loop boundaries remain explicit layout nodes; the maximal linear
 * regions between them fold independently. A mid-chain gate does NOT break the
 * chain (a gate is an edge property, not a structural fan). Only runs of
 * `minLen`+ fold. Loop-ring members never fold: every `mkLoop` ring step is
 * tagged `kind:Loop`, so each member touches a loop edge and is excluded here.
 */
export function detectChains(
  definition: Record<string, unknown> | undefined,
  minLen = 5,
): ChainFold[] {
  const tasksRaw = (definition?.tasks as Record<string, unknown>) ?? {};
  const tg = (definition?.task_graph as Record<string, unknown>) ?? {};
  const edgesRaw = (tg.edges as Record<string, RawEdge>) ?? {};
  const taskIds = new Set(Object.keys(tasksRaw));
  const edges: NormChainEdge[] = Object.values(edgesRaw).map((edge) => ({
    sources: edge.sources ?? [],
    targets: edge.targets ?? [],
    isLoop: (edge.kind ?? '').toLowerCase() === 'loop',
  }));
  return detectChainsCore(edges, taskIds, Object.keys(tasksRaw), minLen);
}

/** The edge shape chain detection reads: endpoints + whether it is a loop step.
 * Both the definition blob and the instance snapshot normalize into it, so one
 * detector serves both surfaces (the instance graph gained chain folding this
 * way — the snapshot already carries edge kind and arity). */
export interface NormChainEdge {
  sources: string[];
  targets: string[];
  isLoop: boolean;
}

/**
 * Chain detection over already-normalized edges. It first identifies explicit
 * structural boundaries (forks, joins, hyperedges, loops), then walks maximal
 * linear regions between them. `taskIds` bounds the endpoints (sentinels are
 * excluded); `taskOrder` makes head iteration deterministic.
 */
export function detectChainsCore(
  edges: NormChainEdge[],
  taskIds: Set<string>,
  taskOrder: string[],
  minLen = 5,
): ChainFold[] {
  const simpleOut = new Map<string, string[]>();
  const simpleIn = new Map<string, string[]>();
  const touchesHyperOrLoop = new Set<string>();

  for (const e of edges) {
    const sources = e.sources.filter((s) => taskIds.has(s));
    const targets = e.targets.filter((t) => taskIds.has(t));
    if (sources.length === 0 || targets.length === 0) continue;
    const isHyper = sources.length > 1 || targets.length > 1;
    if (isHyper || e.isLoop) {
      for (const s of sources) touchesHyperOrLoop.add(s);
      for (const t of targets) touchesHyperOrLoop.add(t);
      continue;
    }
    const u = sources[0];
    const v = targets[0];
    if (!simpleOut.has(u)) simpleOut.set(u, []);
    simpleOut.get(u)!.push(v);
    if (!simpleIn.has(v)) simpleIn.set(v, []);
    simpleIn.get(v)!.push(u);
  }

  const outDeg = (id: string) => (simpleOut.get(id) ?? []).length;
  const inDeg = (id: string) => (simpleIn.get(id) ?? []).length;
  const isBoundary = (id: string) =>
    inDeg(id) > 1 || outDeg(id) > 1 || touchesHyperOrLoop.has(id);
  const isFoldMember = (id: string) => !isBoundary(id);

  const visited = new Set<string>();
  const chains: ChainFold[] = [];
  // A maximal region begins where there is no eligible predecessor: at the
  // graph's head or immediately after an explicit fork/join/loop boundary.
  for (const start of taskOrder) {
    if (visited.has(start) || !isFoldMember(start)) continue;
    const predecessors = simpleIn.get(start) ?? [];
    if (predecessors.length === 1 && isFoldMember(predecessors[0])) continue;

    const chain: string[] = [];
    let current = start;
    while (!visited.has(current) && isFoldMember(current)) {
      chain.push(current);
      visited.add(current);
      const successors = simpleOut.get(current) ?? [];
      if (successors.length !== 1 || !isFoldMember(successors[0])) break;
      current = successors[0];
    }
    if (chain.length >= minLen) chains.push({ members: chain });
  }
  return chains;
}

/** Column count for a chain of `n`, minimizing |aspect − target| (landscape). */
export function chainColumns(n: number, cell: Cell, targetAspect = 2.0): number {
  let best = 2;
  let bestErr = Infinity;
  const hi = Math.max(2, n - 1);
  for (let k = 2; k <= hi; k++) {
    const { width, height } = serpentineBlockSize(n, k, cell, 0);
    const err = Math.abs(width / height - targetAspect);
    if (err < bestErr) {
      bestErr = err;
      best = k;
    }
  }
  return best;
}

/**
 * Serpentine member CENTERS in boustrophedon order: even rows L→R, odd rows R→L,
 * so the row turn drops straight down (`col` mirrors on odd rows keeping turns
 * vertical). `origin` is the top-left of the member grid.
 */
export function serpentinePositions(
  n: number,
  k: number,
  origin: { x: number; y: number },
  cell: Cell,
): { x: number; y: number }[] {
  const out: { x: number; y: number }[] = [];
  for (let i = 0; i < n; i++) {
    const row = Math.floor(i / k);
    const inRow = i % k;
    const col = row % 2 === 0 ? inRow : k - 1 - inRow;
    out.push({
      x: origin.x + cell.w / 2 + col * (cell.w + cell.gapX),
      y: origin.y + cell.h / 2 + row * (cell.h + cell.gapY),
    });
  }
  return out;
}

/** Padded bounding box for the placeholder (grid + U-bend turn margins L/R). */
export function serpentineBlockSize(
  n: number,
  k: number,
  cell: Cell,
  turnMargin: number,
): { width: number; height: number } {
  const cols = Math.min(n, k);
  const rows = Math.ceil(n / k);
  const gridW = cols * cell.w + (cols - 1) * cell.gapX;
  const gridH = rows * cell.h + (rows - 1) * cell.gapY;
  return { width: gridW + 2 * turnMargin, height: gridH };
}

/** Connector kind per consecutive member pair (length n-1). */
export function serpentineConnectors(n: number, k: number): SerpKind[] {
  const out: SerpKind[] = [];
  for (let i = 0; i < n - 1; i++) {
    const row = Math.floor(i / k);
    const isRowEnd = i % k === k - 1; // last column of this row (turn down)
    if (isRowEnd) out.push(row % 2 === 0 ? 'turn-r' : 'turn-l');
    else out.push(row % 2 === 0 ? 'h-lr' : 'h-rl');
  }
  return out;
}
