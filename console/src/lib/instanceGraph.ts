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
import type { PredicateDecision, RoutingVariableAlias } from './predicateBranches';

export interface LiveGateBadge {
  kind: GateView['kind'];
  state: GateView['state'];
  label: string;
}

export interface LiveTaskNodeView {
  id: string;
  code: string;
  name: string;
  taskType?: string;
  routingVars: string[];
  state?: string;
  cancelReason?: string;
  startedAt?: string;
  completedAt?: string;
  transitions: SnapshotTaskInstance['transitions'];
  running: boolean;
  taskInstanceId?: string;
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

export interface InstanceGraphModel {
  flow: FlowModel;
  topology: FlowTopology;
  diagnostics: FlowDiagnostic[];
  layout: LayoutGraph;
  tasks: LiveTaskNodeView[];
  junctions: LiveJunctionView[];
  edges: LiveEdgeView[];
  routingAliases: RoutingVariableAlias[];
  decisions: PredicateDecision[];
  ringLanes: RingLane[];
  selection: SelectionGraph;
  chains: ChainFold[];
}

export function gateLabel(gate: GateView): string {
  if (gate.kind === 'signal') return gate.signal_name ?? 'signal';
  if (gate.kind === 'predicate') {
    const value = gate.value != null ? JSON.stringify(gate.value.value) : '';
    return `${gate.routing_var ?? '?'} ${gate.op ?? ''} ${value}`.trim();
  }
  if (gate.kind === 'timer') return gate.duration_secs != null ? `${gate.duration_secs}s` : 'timer';
  return gate.kind;
}

function liveGate(kind: string, state: string | undefined, label: string): LiveGateBadge {
  return { kind, state: state ?? 'Idle', label };
}

export function buildInstanceGraphModel(
  snapshot: InstanceSnapshot,
  graph: SnapshotGraph = snapshot.graph,
): InstanceGraphModel {
  const flow = normalizeFlow({ kind: 'instance', snapshot, graph });
  const topology = projectFlowTopology(flow);
  const nodeById = new Map(flow.hyperNodes.map((node) => [node.id, node]));
  const currentByTask = new Map<
    string,
    {
      id: string;
      state: string;
      cancelReason?: string;
      startedAt?: string;
      completedAt?: string;
      transitions: SnapshotTaskInstance['transitions'];
      attempt: number;
      parks: number;
    }
  >();

  for (const taskInstance of snapshot.task_instances) {
    const seen = currentByTask.get(taskInstance.task_id);
    if (!seen || taskInstance.attempt > seen.attempt) {
      currentByTask.set(taskInstance.task_id, {
        id: taskInstance.id,
        state: taskInstance.state,
        cancelReason: taskInstance.cancel_reason ?? undefined,
        startedAt: taskInstance.started_at ?? undefined,
        completedAt: taskInstance.completed_at ?? undefined,
        transitions: taskInstance.transitions ?? [],
        attempt: taskInstance.attempt,
        parks: (taskInstance.transitions ?? []).filter((transition) => transition.to === 'Parked').length,
      });
    }
  }

  const tasks: LiveTaskNodeView[] = flow.tasks
    .filter((task) => nodeById.has(task.id))
    .map((task) => {
      const node = nodeById.get(task.id)!;
      const current = currentByTask.get(task.id);
      const normalizedState = current?.state.toLowerCase().replaceAll('_', '').replaceAll(' ', '');
      return {
        id: task.id,
        code: node.code ?? '',
        name: task.name,
        taskType: task.taskType,
        routingVars: task.routingVariables,
        state: current?.state,
        cancelReason: current?.cancelReason,
        startedAt: current?.startedAt,
        completedAt: current?.completedAt,
        transitions: current?.transitions ?? [],
        running: normalizedState === 'inprogress' || normalizedState === 'running',
        taskInstanceId: current?.id,
        ghost: node.ghost ?? false,
        preGrounded: node.preGrounded ?? false,
        ground: node.ground,
      };
    });

  const stateByTask = new Map(tasks.map((task) => [task.id, task.state]));
  const ownerById = new Map(flow.hyperEdges.map((edge) => [edge.id, edge]));
  const parks = (id: string) => currentByTask.get(id)?.parks ?? 0;
  const edges: LiveEdgeView[] = topology.routes.map((route) => {
    const owner = ownerById.get(route.hyperEdgeId);
    const sourceState = stateByTask.get(route.from)?.toLowerCase().replaceAll('_', '').replaceAll(' ', '');
    const targetState = stateByTask.get(route.to);
    return {
      id: route.id,
      from: route.from,
      to: route.to,
      code: route.id === route.hyperEdgeId ? owner?.code : undefined,
      gates: route.gates.map((gate) => liveGate(gate.kind, gate.state, gate.label)),
      isLoop: owner?.kind === 'loop' || undefined,
      loopArc: route.loopArc,
      frontier: sourceState === 'completed' && targetState == null || undefined,
      turns: route.loopArc ? Math.max(parks(route.from), parks(route.to)) || undefined : undefined,
    };
  });

  return {
    flow,
    topology,
    diagnostics: [...flow.diagnostics, ...topology.projectionDiagnostics],
    layout: { nodes: topology.nodes, edges: topology.layoutEdges },
    tasks,
    junctions: topology.junctions.map((junction) => {
      const owner = ownerById.get(junction.hyperEdgeId);
      return {
        id: junction.id,
        edgeId: junction.hyperEdgeId,
        code: owner?.code ?? '',
        gates: junction.gates.map((gate) => liveGate(gate.kind, gate.state, gate.label)),
      };
    }),
    edges,
    routingAliases: flow.routingAliases,
    decisions: topology.decisions,
    ringLanes: topology.ringLanes,
    selection: topology.selection,
    chains: topology.chains,
  };
}
