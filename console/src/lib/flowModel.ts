import type { InstanceSnapshot, SnapshotGraph } from '@/api/client';
import { buildRoutingVariableAliases, detectPredicateDecisions, formatRoutingValue, type PredicateBranchEdgeInput, type PredicateConditionInput, type PredicateDecision, type RoutingVariableAlias } from './predicateBranches';
import { detectLegacyLoopLanes, sequenceLoopEdges, type LegacyLoopExit, type LoopPredicate, type RingLane } from './loopLane';
import { buildProducerGateAdjacency, type SelectionGraph } from './producerGates';
import { routingVarNames } from './routingVars';

export type FlowDiagnosticCode =
  | 'malformed-task'
  | 'duplicate-task'
  | 'missing-reference'
  | 'malformed-edge'
  | 'unsupported-edge-kind'
  | 'unsupported-gate'
  | 'unsupported-node-kind'
  | 'legacy-loop-projection';

export interface FlowDiagnostic {
  code: FlowDiagnosticCode;
  message: string;
  subject: 'task' | 'hypernode' | 'hyperedge' | 'gate';
  subjectId?: string;
}

export interface FlowTask {
  id: string;
  name: string;
  taskType?: string;
  nixExpressionPath: string;
  routingVariables: string[];
  authoredIndex: number;
}

export interface FlowHyperNode {
  id: string;
  taskId: string;
  code?: string;
  ground?: string;
  ghost?: boolean;
  preGrounded?: boolean;
}

export type FlowGateKind = 'signal' | 'timer' | 'predicate' | 'unknown';

export interface FlowGate {
  edgeId: string;
  index: number;
  kind: FlowGateKind;
  label: string;
  routingVariable?: string;
  predicate?: PredicateConditionInput;
  state?: string;
  raw: unknown;
}

export interface FlowHyperEdge {
  id: string;
  code?: string;
  kind: 'ordinary' | 'loop' | 'loop-boundary' | 'unsupported';
  rawKind?: string;
  sources: string[];
  targets: string[];
  gates: FlowGate[];
  authoredIndex: number;
}

export interface FlowModel {
  tasks: FlowTask[];
  hyperNodes: FlowHyperNode[];
  hyperEdges: FlowHyperEdge[];
  startId?: string;
  endId?: string;
  routingAliases: RoutingVariableAlias[];
  diagnostics: FlowDiagnostic[];
}

export type FlowSource =
  | { kind: 'workflow'; definition: Record<string, unknown> | undefined }
  | { kind: 'instance'; snapshot: InstanceSnapshot; graph?: SnapshotGraph };

export interface FlowJunction {
  id: string;
  hyperEdgeId: string;
  gates: FlowGate[];
}

export interface FlowRoute {
  id: string;
  hyperEdgeId: string;
  from: string;
  to: string;
  gates: FlowGate[];
  isLoop: boolean;
  loopArc: boolean;
}

export interface FlowTopology {
  flow: FlowModel;
  nodes: string[];
  layoutEdges: Array<{ from: string; to: string }>;
  routes: FlowRoute[];
  junctions: FlowJunction[];
  ringLanes: RingLane[];
  projectionDiagnostics: FlowDiagnostic[];
  decisions: PredicateDecision[];
  chains: Array<{ members: string[] }>;
  selection: SelectionGraph;
}

type RawWorkflowEdge = {
  id?: unknown;
  kind?: unknown;
  sources?: unknown;
  targets?: unknown;
  gates?: unknown;
};

function diagnostic(
  diagnostics: FlowDiagnostic[],
  code: FlowDiagnosticCode,
  subject: FlowDiagnostic['subject'],
  message: string,
  subjectId?: string,
): void {
  diagnostics.push({ code, subject, message, subjectId });
}

function workflowGate(
  edgeId: string,
  index: number,
  raw: unknown,
  diagnostics: FlowDiagnostic[],
): FlowGate {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    diagnostic(diagnostics, 'unsupported-gate', 'gate', `HyperEdge ${edgeId} gate ${index} is malformed`, `${edgeId}:${index}`);
    return { edgeId, index, kind: 'unknown', label: 'unknown gate', raw };
  }

  const variants = Object.keys(raw as Record<string, unknown>);
  if (variants.length !== 1) {
    diagnostic(diagnostics, 'unsupported-gate', 'gate', `HyperEdge ${edgeId} gate ${index} has no single semantic variant`, `${edgeId}:${index}`);
    return { edgeId, index, kind: 'unknown', label: 'unknown gate', raw };
  }

  const variant = variants[0];
  const value = (raw as Record<string, unknown>)[variant];
  const payload = value && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};

  if (variant === 'SignalReceived' || variant === 'Satisfied') {
    const label = typeof payload.signal_name === 'string' ? payload.signal_name : 'signal';
    return { edgeId, index, kind: 'signal', label, state: typeof payload.state === 'string' ? payload.state : undefined, raw };
  }
  if (variant === 'TimerElapsed') {
    const seconds = payload.duration_secs;
    const label = typeof seconds === 'number' ? `${seconds}s` : 'timer';
    return { edgeId, index, kind: 'timer', label, state: typeof payload.state === 'string' ? payload.state : undefined, raw };
  }
  if (variant === 'PredicateHolds') {
    const routingVariable = typeof payload.routing_var === 'string' ? payload.routing_var : undefined;
    const rawOp = payload.op;
    const op = rawOp === 0 ? 'Eq' : typeof rawOp === 'string' ? rawOp : `ProtoOp:${String(rawOp)}`;
    const predicate = routingVariable
      ? { routingVar: routingVariable, op, value: payload.value } satisfies PredicateConditionInput
      : undefined;
    if (!routingVariable) {
      diagnostic(diagnostics, 'unsupported-gate', 'gate', `HyperEdge ${edgeId} predicate gate ${index} has no routing-variable identity`, `${edgeId}:${index}`);
    }
    const valueLabel = payload.value == null ? '' : ` ${formatRoutingValue(payload.value)}`;
    return {
      edgeId,
      index,
      kind: 'predicate',
      label: `${routingVariable ?? '?'} ${op}${valueLabel}`.trim(),
      routingVariable,
      predicate,
      state: typeof payload.state === 'string' ? payload.state : undefined,
      raw,
    };
  }

  diagnostic(diagnostics, 'unsupported-gate', 'gate', `HyperEdge ${edgeId} gate ${index} uses unsupported variant ${variant}`, `${edgeId}:${index}`);
  return { edgeId, index, kind: 'unknown', label: variant, raw };
}

function instanceGate(
  edgeId: string,
  index: number,
  raw: SnapshotGraph['edges'][number]['gates'][number],
  diagnostics: FlowDiagnostic[],
): FlowGate {
  const kind: FlowGateKind = raw.kind === 'signal' || raw.kind === 'timer' || raw.kind === 'predicate'
    ? raw.kind
    : 'unknown';
  if (kind === 'unknown') {
    diagnostic(diagnostics, 'unsupported-gate', 'gate', `HyperEdge ${edgeId} gate ${index} uses unsupported kind ${raw.kind}`, `${edgeId}:${index}`);
  }
  const value = raw.value == null ? '' : ` ${formatRoutingValue(raw.value.value)}`;
  const label = kind === 'signal'
    ? raw.signal_name ?? 'signal'
    : kind === 'timer'
      ? raw.duration_secs != null ? `${raw.duration_secs}s` : 'timer'
      : kind === 'predicate'
        ? `${raw.routing_var ?? '?'} ${raw.op ?? ''}${value}`.trim()
        : raw.kind;
  const predicate = kind === 'predicate' && raw.routing_var && raw.op
    ? {
        routingVar: raw.routing_var,
        op: raw.op,
        value: raw.value,
        expression: raw.predicate ?? undefined,
        state: raw.state,
      } satisfies PredicateConditionInput
    : undefined;
  return {
    edgeId,
    index,
    kind,
    label,
    routingVariable: raw.routing_var ?? undefined,
    predicate,
    state: raw.state,
    raw,
  };
}

function taskRows(source: FlowSource, diagnostics: FlowDiagnostic[]): FlowTask[] {
  const rows = source.kind === 'workflow' ? source.definition?.tasks : source.snapshot.tasks;
  if (!Array.isArray(rows)) {
    diagnostic(diagnostics, 'malformed-task', 'task', 'Workflow tasks must be an authored ordered list');
    return [];
  }
  const seen = new Set<string>();
  const tasks: FlowTask[] = [];
  rows.forEach((value, authoredIndex) => {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      diagnostic(diagnostics, 'malformed-task', 'task', `Task at authored index ${authoredIndex} is malformed`);
      return;
    }
    const row = value as Record<string, unknown>;
    if (typeof row.id !== 'string' || row.id.length === 0) {
      diagnostic(diagnostics, 'malformed-task', 'task', `Task at authored index ${authoredIndex} has no stable identity`);
      return;
    }
    if (seen.has(row.id)) {
      diagnostic(diagnostics, 'duplicate-task', 'task', `Task identity ${row.id} appears more than once in authored order`, row.id);
      return;
    }
    seen.add(row.id);
    if (row.task_type === 'AddTask') {
      diagnostic(
        diagnostics,
        'malformed-task',
        'task',
        `Task ${row.id} carries corrupt legacy Task kind AddTask`,
        row.id,
      );
    }
    tasks.push({
      id: row.id,
      name: typeof row.name === 'string' ? row.name : row.id,
      taskType: typeof row.task_type === 'string' ? row.task_type : undefined,
      nixExpressionPath: typeof row.nix_expression_path === 'string' ? row.nix_expression_path : '',
      routingVariables: routingVarNames(row.routing_vars),
      authoredIndex,
    });
  });
  return tasks;
}

function normalizeKind(raw: unknown, edgeId: string, diagnostics: FlowDiagnostic[]): FlowHyperEdge['kind'] {
  const kind = raw == null ? '' : String(raw).toLowerCase();
  if (kind === '' || kind === 'ordinary' || kind === 'control' || kind === 'data') return 'ordinary';
  if (kind === 'loop') return 'loop';
  if (kind === 'loop-boundary' || kind === 'loopboundary' || kind === '3') return 'loop-boundary';
  diagnostic(diagnostics, 'unsupported-edge-kind', 'hyperedge', `HyperEdge ${edgeId} uses unsupported kind ${String(raw)}`, edgeId);
  return 'unsupported';
}

function stableEndpoints(values: unknown, taskOrder: ReadonlyMap<string, number>): string[] | null {
  if (!Array.isArray(values) || values.some((value) => typeof value !== 'string')) return null;
  return [...values as string[]].sort((a, b) => {
    const ai = taskOrder.get(a) ?? Number.MAX_SAFE_INTEGER;
    const bi = taskOrder.get(b) ?? Number.MAX_SAFE_INTEGER;
    return ai - bi || a.localeCompare(b);
  });
}

export function normalizeFlow(source: FlowSource): FlowModel {
  const diagnostics: FlowDiagnostic[] = [];
  const tasks = taskRows(source, diagnostics);
  const taskOrder = new Map(tasks.map((task) => [task.id, task.authoredIndex]));
  const graph = source.kind === 'workflow'
    ? (source.definition?.task_graph && typeof source.definition.task_graph === 'object'
        ? source.definition.task_graph as Record<string, unknown>
        : {})
    : (source.graph ?? source.snapshot.graph);
  const startId = typeof graph.start === 'string' ? graph.start : undefined;
  const endId = typeof graph.end === 'string' ? graph.end : undefined;
  const sentinels = new Set([startId, endId].filter((id): id is string => id != null));

  const hyperNodes: FlowHyperNode[] = [];
  if (source.kind === 'workflow') {
    for (const task of tasks) hyperNodes.push({ id: task.id, taskId: task.id });
  } else {
    const nodes = source.graph?.nodes ?? source.snapshot.graph.nodes;
    for (const node of nodes) {
      if (node.kind !== 'task') {
        if (node.id !== startId && node.id !== endId) {
          diagnostic(diagnostics, 'unsupported-node-kind', 'hypernode', `HyperNode ${node.id} uses unsupported kind ${node.kind}`, node.id);
        }
        continue;
      }
      if (!taskOrder.has(node.id)) {
        diagnostic(diagnostics, 'missing-reference', 'hypernode', `HyperNode ${node.id} has no Task in authored order`, node.id);
        continue;
      }
      hyperNodes.push({
        id: node.id,
        taskId: node.id,
        code: node.code,
        ground: node.ground,
        ghost: node.ghost ?? false,
        preGrounded: node.pre_grounded ?? false,
      });
    }
  }
  hyperNodes.sort((a, b) =>
    (taskOrder.get(a.taskId) ?? Number.MAX_SAFE_INTEGER)
    - (taskOrder.get(b.taskId) ?? Number.MAX_SAFE_INTEGER)
  );

  const nodeIds = new Set(hyperNodes.map((node) => node.id));
  const edgeRows: Array<{ key: string; value: RawWorkflowEdge | SnapshotGraph['edges'][number] }> = source.kind === 'workflow'
    ? Object.entries(
        graph.edges && typeof graph.edges === 'object' && !Array.isArray(graph.edges)
          ? graph.edges as Record<string, RawWorkflowEdge>
          : {},
      ).map(([key, value]) => ({ key, value }))
    : (source.graph?.edges ?? source.snapshot.graph.edges).map((value) => ({ key: value.id, value }));

  const hyperEdges: FlowHyperEdge[] = [];
  edgeRows.forEach(({ key, value }, authoredIndex) => {
    const id = typeof value.id === 'string' && value.id.length > 0 ? value.id : key;
    const sources = stableEndpoints(value.sources, taskOrder);
    const targets = stableEndpoints(value.targets, taskOrder);
    if (!sources || !targets) {
      diagnostic(diagnostics, 'malformed-edge', 'hyperedge', `HyperEdge ${id} must carry source and target identity lists`, id);
      return;
    }
    for (const endpoint of [...sources, ...targets]) {
      if (!nodeIds.has(endpoint) && !sentinels.has(endpoint)) {
        diagnostic(diagnostics, 'missing-reference', 'hyperedge', `HyperEdge ${id} references missing HyperNode ${endpoint}`, id);
      }
    }
    const rawGates = Array.isArray(value.gates) ? value.gates : [];
    if (value.gates != null && !Array.isArray(value.gates)) {
      diagnostic(diagnostics, 'malformed-edge', 'hyperedge', `HyperEdge ${id} gates must be a list`, id);
    }
    const gates = source.kind === 'workflow'
      ? rawGates.map((gate, index) => workflowGate(id, index, gate, diagnostics))
      : (rawGates as SnapshotGraph['edges'][number]['gates']).map((gate, index) => instanceGate(id, index, gate, diagnostics));
    hyperEdges.push({
      id,
      code: source.kind === 'instance' ? (value as SnapshotGraph['edges'][number]).code : undefined,
      kind: normalizeKind(value.kind, id, diagnostics),
      rawKind: typeof value.kind === 'string' ? value.kind : undefined,
      sources,
      targets,
      gates,
      authoredIndex,
    });
  });

  hyperEdges.sort((a, b) => {
    const first = (ids: string[]) => Math.min(...ids.map((id) => taskOrder.get(id) ?? Number.MAX_SAFE_INTEGER));
    return first(a.sources) - first(b.sources)
      || first(a.targets) - first(b.targets)
      || a.id.localeCompare(b.id);
  });

  return {
    tasks,
    hyperNodes,
    hyperEdges,
    startId,
    endId,
    routingAliases: buildRoutingVariableAliases(
      tasks.flatMap((task) => task.routingVariables),
      source.kind === 'instance' ? source.snapshot.routing_variables : undefined,
    ),
    diagnostics,
  };
}

function detectChains(
  edges: FlowHyperEdge[],
  taskIds: ReadonlySet<string>,
  taskOrder: string[],
  minLen = 5,
): Array<{ members: string[] }> {
  const loopMembers = new Set<string>();
  const incoming = new Map<string, string[]>();
  const outgoing = new Map<string, string[]>();
  for (const id of taskIds) {
    incoming.set(id, []);
    outgoing.set(id, []);
  }
  for (const edge of edges) {
    const endpoints = [...edge.sources, ...edge.targets].filter((id) => taskIds.has(id));
    if (edge.kind === 'loop') endpoints.forEach((id) => loopMembers.add(id));
    if (edge.kind !== 'ordinary' || edge.sources.length !== 1 || edge.targets.length !== 1) continue;
    const [source] = edge.sources;
    const [target] = edge.targets;
    if (!taskIds.has(source) || !taskIds.has(target)) continue;
    outgoing.get(source)!.push(target);
    incoming.get(target)!.push(source);
  }

  const result: Array<{ members: string[] }> = [];
  const consumed = new Set<string>();
  for (const start of taskOrder) {
    if (consumed.has(start) || loopMembers.has(start)) continue;
    const previous = incoming.get(start) ?? [];
    const predecessorContinues = previous.length === 1
      && (outgoing.get(previous[0])?.length ?? 0) === 1
      && !loopMembers.has(previous[0]);
    if (predecessorContinues) continue;
    const members = [start];
    let cursor = start;
    const local = new Set([start]);
    while (true) {
      const next = outgoing.get(cursor) ?? [];
      if (next.length !== 1) break;
      const candidate = next[0];
      if ((incoming.get(candidate)?.length ?? 0) !== 1 || loopMembers.has(candidate) || local.has(candidate)) break;
      members.push(candidate);
      local.add(candidate);
      cursor = candidate;
    }
    if (members.length >= minLen) {
      result.push({ members });
      members.forEach((id) => consumed.add(id));
    }
  }
  return result;
}

export function projectFlowTopology(flow: FlowModel): FlowTopology {
  const nodeIds = new Set(flow.hyperNodes.map((node) => node.id));
  const nodes = [
    ...flow.tasks.map((task) => task.id).filter((id) => nodeIds.has(id)),
    ...flow.hyperNodes.map((node) => node.id).filter((id) => !flow.tasks.some((task) => task.id === id)),
  ];
  const knownEndpointIds = new Set([
    ...nodeIds,
    ...(flow.startId ? [flow.startId] : []),
    ...(flow.endId ? [flow.endId] : []),
  ]);
  const layoutEdges: Array<{ from: string; to: string }> = [];
  const routes: FlowRoute[] = [];
  const junctions: FlowJunction[] = [];
  const loopEdges: Array<{ id: string; from: string; to: string; predicate?: LoopPredicate }> = [];

  const predicateFor = (edge: FlowHyperEdge): LoopPredicate | undefined => {
    if (edge.gates.length !== 1 || !edge.gates[0].predicate) return undefined;
    const predicate = edge.gates[0].predicate;
    return {
      routingVariable: predicate.routingVar,
      op: predicate.op,
      value: formatRoutingValue(predicate.value, false),
      expression: predicate.expression,
    };
  };

  for (const edge of flow.hyperEdges) {
    const sources = edge.sources.filter((id) => nodeIds.has(id));
    const targets = edge.targets.filter((id) => nodeIds.has(id));
    if (edge.kind === 'loop' && sources.length === 1 && targets.length === 1) {
      loopEdges.push({
        id: edge.id,
        from: sources[0],
        to: targets[0],
        predicate: predicateFor(edge),
      });
    }
  }

  const otherEdges: LegacyLoopExit[] = flow.hyperEdges
    .filter((edge) => edge.kind !== 'loop')
    .map((edge) => ({
      id: edge.id,
      sources: edge.sources.filter((id) => knownEndpointIds.has(id)),
      targets: edge.targets.filter((id) => knownEndpointIds.has(id)),
      predicate: predicateFor(edge),
    }));
  const projection = detectLegacyLoopLanes({
    loopEdges,
    otherEdges,
    tasks: flow.tasks.map((task) => ({
      id: task.id,
      routingVariables: task.routingVariables,
    })),
    taskOrder: flow.tasks.map((task) => task.id),
    aliases: new Map(flow.routingAliases.map((entry) => [entry.name, entry.alias])),
  });
  const projectedLoopEdgeIds = new Set(projection.lanes.flatMap((lane) => lane.edgeIds));

  for (const edge of flow.hyperEdges) {
    const doneLane = projection.lanes.find((lane) => lane.doneEdgeId === edge.id);
    const sources = edge.sources.filter((id) => nodeIds.has(id));
    const targets = edge.targets.filter(
      (id) => nodeIds.has(id) || (doneLane != null && knownEndpointIds.has(id)),
    );
    if (doneLane) {
      for (const target of targets) {
        if (!nodes.includes(target)) nodes.push(target);
      }
    }
    if (sources.length === 0 || targets.length === 0 || edge.kind === 'loop') continue;
    if (sources.length > 1 || targets.length > 1) {
      const junctionId = `junction:${edge.id}`;
      nodes.push(junctionId);
      junctions.push({ id: junctionId, hyperEdgeId: edge.id, gates: edge.gates });
      for (const source of sources) {
        layoutEdges.push({ from: source, to: junctionId });
        routes.push({
          id: `${edge.id}:${source}->j`,
          hyperEdgeId: edge.id,
          from: source,
          to: junctionId,
          gates: [],
          isLoop: false,
          loopArc: false,
        });
      }
      for (const target of targets) {
        layoutEdges.push({ from: junctionId, to: target });
        routes.push({
          id: `${edge.id}:j->${target}`,
          hyperEdgeId: edge.id,
          from: junctionId,
          to: target,
          gates: [],
          isLoop: false,
          loopArc: false,
        });
      }
    } else {
      layoutEdges.push({ from: sources[0], to: targets[0] });
      routes.push({
        id: edge.id,
        hyperEdgeId: edge.id,
        from: sources[0],
        to: targets[0],
        gates: edge.gates,
        isLoop: false,
        loopArc: false,
      });
    }
  }

  const malformedLoopEdges = loopEdges.filter((edge) => !projectedLoopEdgeIds.has(edge.id));
  const malformedArcFlags = sequenceLoopEdges(layoutEdges, malformedLoopEdges);
  const malformedArcById = new Map(
    malformedLoopEdges.map((edge, index) => [edge.id, malformedArcFlags[index]]),
  );
  for (const edge of loopEdges) {
    const owner = flow.hyperEdges.find((candidate) => candidate.id === edge.id)!;
    const lane = projection.lanes.find((candidate) => candidate.edgeIds.includes(edge.id));
    if (lane && edge.id !== lane.backEdgeId) {
      layoutEdges.push({ from: edge.from, to: edge.to });
    }
    routes.push({
      id: edge.id,
      hyperEdgeId: edge.id,
      from: edge.from,
      to: edge.to,
      gates: owner.gates,
      isLoop: true,
      loopArc: lane ? edge.id === lane.backEdgeId : (malformedArcById.get(edge.id) ?? false),
    });
  }

  const producerRoutingVariables = new Map(
    flow.tasks.map((task) => [task.id, new Set(task.routingVariables)]),
  );
  const branchEdges: PredicateBranchEdgeInput[] = flow.hyperEdges.map((edge) => ({
    id: edge.id,
    sources: edge.sources.filter((id) => nodeIds.has(id)),
    targets: edge.targets.filter((id) => nodeIds.has(id)),
    isLoop: edge.kind === 'loop',
    gates: edge.gates.map((gate) => gate.predicate ?? null),
  }));
  const decisions = detectPredicateDecisions(branchEdges, producerRoutingVariables, flow.routingAliases);
  const selection = buildProducerGateAdjacency(
    flow.tasks.map((task) => ({ id: task.id, routingVars: task.routingVariables })),
    flow.hyperEdges.map((edge) => ({
      id: edge.id,
      reads: edge.gates.flatMap((gate) => gate.routingVariable ? [gate.routingVariable] : []),
    })),
  );
  const projectionDiagnostics: FlowDiagnostic[] = projection.diagnostics.map((item) => ({
    code: 'legacy-loop-projection',
    subject: 'hyperedge',
    subjectId: item.edgeIds[0],
    message: item.message,
  }));

  return {
    flow,
    nodes,
    layoutEdges,
    routes,
    junctions,
    ringLanes: projection.lanes,
    projectionDiagnostics,
    decisions,
    chains: detectChains(flow.hyperEdges, nodeIds, flow.tasks.map((task) => task.id)),
    selection,
  };
}
