import {
  normalizeFlow,
  projectFlowTopology,
  type FlowDiagnostic,
  type FlowGateKind,
  type FlowModel,
  type FlowTopology,
} from './flowModel';
import type { PredicateDecision, RoutingVariableAlias } from './predicateBranches';
import type { SelectionGraph } from './producerGates';
import type { RingLane } from './loopLane';

export type { SelectionGraph } from './producerGates';

export type GateKind = FlowGateKind;

export interface GateBadge {
  index: number;
  kind: GateKind;
  label: string;
  raw: unknown;
}

export interface TaskNodeView {
  id: string;
  name: string;
  taskType?: string;
  routingVars: string[];
}

export interface JunctionNodeView {
  id: string;
  edgeId: string;
  gates: GateBadge[];
}

export interface RenderEdgeView {
  id: string;
  from: string;
  to: string;
  gates: GateBadge[];
  isLoop?: boolean;
  loopArc?: boolean;
}

export interface LayoutGraph {
  nodes: string[];
  edges: Array<{ from: string; to: string }>;
}

export interface RenderGraph {
  tasks: TaskNodeView[];
  junctions: JunctionNodeView[];
  edges: RenderEdgeView[];
}

export interface HyperGraphLayoutModel {
  flow: FlowModel;
  topology: FlowTopology;
  diagnostics: FlowDiagnostic[];
  layout: LayoutGraph;
  render: RenderGraph;
  selection: SelectionGraph;
  routingAliases: RoutingVariableAlias[];
  decisions: PredicateDecision[];
  ringLanes: RingLane[];
  chains: ChainFold[];
}

export function buildHyperGraphModel(
  definition: Record<string, unknown> | undefined,
): HyperGraphLayoutModel {
  const flow = normalizeFlow({ kind: 'workflow', definition });
  const topology = projectFlowTopology(flow);
  const edgeById = new Map(flow.hyperEdges.map((edge) => [edge.id, edge]));

  return {
    flow,
    topology,
    diagnostics: [...flow.diagnostics, ...topology.projectionDiagnostics],
    layout: { nodes: topology.nodes, edges: topology.layoutEdges },
    render: {
      tasks: flow.tasks
        .filter((task) => flow.hyperNodes.some((node) => node.taskId === task.id))
        .map((task) => ({
          id: task.id,
          name: task.name,
          taskType: task.taskType,
          routingVars: task.routingVariables,
        })),
      junctions: topology.junctions.map((junction) => ({
        id: junction.id,
        edgeId: junction.hyperEdgeId,
        gates: junction.gates.map((gate) => ({
          index: gate.index,
          kind: gate.kind,
          label: gate.label,
          raw: gate.raw,
        })),
      })),
      edges: topology.routes.map((route) => {
        const owner = edgeById.get(route.hyperEdgeId);
        return {
          id: route.id,
          from: route.from,
          to: route.to,
          gates: route.gates.map((gate) => ({
            index: gate.index,
            kind: gate.kind,
            label: gate.label,
            raw: gate.raw,
          })),
          isLoop: owner?.kind === 'loop' || undefined,
          loopArc: route.loopArc,
        };
      }),
    },
    selection: topology.selection,
    routingAliases: flow.routingAliases,
    decisions: topology.decisions,
    ringLanes: topology.ringLanes,
    chains: topology.chains,
  };
}

export interface Cell {
  w: number;
  h: number;
  gapX: number;
  gapY: number;
}

export interface ChainFold {
  members: string[];
}

export type SerpKind = 'h-lr' | 'h-rl' | 'turn-r' | 'turn-l';

export interface NormChainEdge {
  sources: string[];
  targets: string[];
  isLoop: boolean;
}

export function detectChains(
  definition: Record<string, unknown> | undefined,
  minLen = 5,
): ChainFold[] {
  const flow = normalizeFlow({ kind: 'workflow', definition });
  const taskIds = new Set(flow.hyperNodes.map((node) => node.id));
  return detectChainsCore(
    flow.hyperEdges.map((edge) => ({
      sources: edge.sources,
      targets: edge.targets,
      isLoop: edge.kind === 'loop',
    })),
    taskIds,
    flow.tasks.map((task) => task.id),
    minLen,
  );
}

export function detectChainsCore(
  edges: NormChainEdge[],
  taskIds: Set<string>,
  taskOrder: string[],
  minLen = 5,
): ChainFold[] {
  const simpleOut = new Map<string, string[]>();
  const simpleIn = new Map<string, string[]>();
  const touchesHyperOrLoop = new Set<string>();

  for (const edge of edges) {
    const sources = edge.sources.filter((source) => taskIds.has(source));
    const targets = edge.targets.filter((target) => taskIds.has(target));
    if (sources.length === 0 || targets.length === 0) continue;
    if (sources.length > 1 || targets.length > 1 || edge.isLoop) {
      sources.forEach((source) => touchesHyperOrLoop.add(source));
      targets.forEach((target) => touchesHyperOrLoop.add(target));
      continue;
    }
    const [source] = sources;
    const [target] = targets;
    const outgoing = simpleOut.get(source) ?? [];
    outgoing.push(target);
    simpleOut.set(source, outgoing);
    const incoming = simpleIn.get(target) ?? [];
    incoming.push(source);
    simpleIn.set(target, incoming);
  }

  const isFoldMember = (id: string) =>
    (simpleOut.get(id)?.length ?? 0) <= 1
    && (simpleIn.get(id)?.length ?? 0) <= 1
    && !touchesHyperOrLoop.has(id);
  const visited = new Set<string>();
  const chains: ChainFold[] = [];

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

export function chainColumns(n: number, cell: Cell, targetAspect = 2): number {
  let best = 2;
  let bestError = Infinity;
  const upperBound = Math.max(2, n - 1);
  for (let columns = 2; columns <= upperBound; columns += 1) {
    const { width, height } = serpentineBlockSize(n, columns, cell, 0);
    const error = Math.abs(width / height - targetAspect);
    if (error < bestError) {
      bestError = error;
      best = columns;
    }
  }
  return best;
}

export function serpentinePositions(
  n: number,
  columns: number,
  origin: { x: number; y: number },
  cell: Cell,
): Array<{ x: number; y: number }> {
  const positions: Array<{ x: number; y: number }> = [];
  for (let index = 0; index < n; index += 1) {
    const row = Math.floor(index / columns);
    const offset = index % columns;
    const column = row % 2 === 0 ? offset : columns - 1 - offset;
    positions.push({
      x: origin.x + cell.w / 2 + column * (cell.w + cell.gapX),
      y: origin.y + cell.h / 2 + row * (cell.h + cell.gapY),
    });
  }
  return positions;
}

export function serpentineBlockSize(
  n: number,
  columns: number,
  cell: Cell,
  turnMargin: number,
): { width: number; height: number } {
  const visibleColumns = Math.min(n, columns);
  const rows = Math.ceil(n / columns);
  return {
    width: visibleColumns * cell.w + (visibleColumns - 1) * cell.gapX + 2 * turnMargin,
    height: rows * cell.h + (rows - 1) * cell.gapY,
  };
}

export function serpentineConnectors(n: number, columns: number): SerpKind[] {
  const connectors: SerpKind[] = [];
  for (let index = 0; index < n - 1; index += 1) {
    const row = Math.floor(index / columns);
    const rowEnd = index % columns === columns - 1;
    connectors.push(rowEnd
      ? row % 2 === 0 ? 'turn-r' : 'turn-l'
      : row % 2 === 0 ? 'h-lr' : 'h-rl');
  }
  return connectors;
}
