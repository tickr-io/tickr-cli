import type { FlowHyperEdge, FlowTopology } from './flowModel';
import { taskTypeView } from './taskType';

export type GraphSubjectKind =
  | 'task'
  | 'hyperedge'
  | 'gate'
  | 'predicate-decision'
  | 'predicate-arm'
  | 'loop-lane'
  | 'route';

export interface GraphSelectionSubject {
  kind: GraphSubjectKind;
  id: string;
}

export interface GraphInspectionFact {
  label: string;
  value: string;
}

export interface GraphTaskInteractionFacts {
  state?: string;
  reason?: string;
  time?: string;
  execution?: string;
  destination?: string;
}

export interface GraphLoopInteractionFacts {
  turn?: number;
  cap?: number;
  terminalCause?: 'done' | 'failed' | 'cancelled' | 'timed out';
}

export interface GraphSemanticSubject {
  selection: GraphSelectionSubject;
  key: string;
  accessibleName: string;
  heading: string;
  facts: GraphInspectionFact[];
  nodeIds: string[];
  edgeIds: string[];
  destination?: string;
  focusOrder: readonly number[];
}

export interface GraphInteractionModel {
  subjects: GraphSemanticSubject[];
  byKey: ReadonlyMap<string, GraphSemanticSubject>;
}

export interface GraphInteractionOptions {
  mode: 'static' | 'live';
  taskFacts?: ReadonlyMap<string, GraphTaskInteractionFacts>;
  loopFacts?: ReadonlyMap<string, GraphLoopInteractionFacts>;
}

export function graphSubjectKey(subject: GraphSelectionSubject): string {
  return `${subject.kind}:${subject.id}`;
}

export function sameGraphSelection(
  left: GraphSelectionSubject | null,
  right: GraphSelectionSubject,
): boolean {
  return left?.kind === right.kind && left.id === right.id;
}

export function toggleGraphSelection(
  current: GraphSelectionSubject | null,
  next: GraphSelectionSubject,
): GraphSelectionSubject | null {
  return sameGraphSelection(current, next) ? null : next;
}

/**
 * Semantic identity is inherited from normalized graph facts. Geometry is
 * deliberately absent: responsive reflow may move paint, but it cannot rename,
 * reorder, or replace the subject an operator selected.
 */
export function buildGraphInteractionModel(
  topology: FlowTopology,
  options: GraphInteractionOptions,
): GraphInteractionModel {
  const subjects: GraphSemanticSubject[] = [];
  const taskById = new Map(topology.flow.tasks.map((task) => [task.id, task]));
  const authoredIndex = new Map(
    topology.flow.tasks.map((task) => [task.id, task.authoredIndex]),
  );
  const edgeRoutes = new Map<string, string[]>();
  for (const route of topology.routes) {
    const routes = edgeRoutes.get(route.hyperEdgeId) ?? [];
    routes.push(route.id);
    edgeRoutes.set(route.hyperEdgeId, routes);
  }

  const taskNames = (ids: readonly string[]) =>
    ids.map((id) => taskById.get(id)?.name ?? id).join(', ');
  const edgeRank = (edge: FlowHyperEdge) =>
    Math.min(
      ...[...edge.sources, ...edge.targets].map(
        (id) => authoredIndex.get(id) ?? Number.MAX_SAFE_INTEGER,
      ),
    );
  const add = (
    selection: GraphSelectionSubject,
    accessibleName: string,
    heading: string,
    facts: GraphInspectionFact[],
    nodeIds: string[],
    edgeIds: string[],
    focusOrder: readonly number[],
    destination?: string,
  ) => {
    subjects.push({
      selection,
      key: graphSubjectKey(selection),
      accessibleName,
      heading,
      facts,
      nodeIds: [...new Set(nodeIds)],
      edgeIds: [...new Set(edgeIds)],
      destination,
      focusOrder,
    });
  };

  for (const task of topology.flow.tasks) {
    const kind = taskTypeView(task.taskType);
    const runtime = options.taskFacts?.get(task.id);
    const facts: GraphInspectionFact[] = [
      { label: 'Task', value: task.name },
      { label: 'Identity', value: task.id },
      { label: 'Kind', value: `${kind.label} Task` },
    ];
    if (task.routingVariables.length > 0) {
      facts.push({ label: 'Routing variables', value: task.routingVariables.join(', ') });
    }
    if (runtime?.state) facts.push({ label: 'State', value: runtime.state });
    if (runtime?.reason) facts.push({ label: 'Reason', value: runtime.reason });
    if (runtime?.time) facts.push({ label: 'Time', value: runtime.time });
    if (runtime?.execution) facts.push({ label: 'Execution', value: runtime.execution });
    const connectedEdgeIds = new Set([
      ...topology.flow.hyperEdges
        .filter((edge) => edge.sources.includes(task.id) || edge.targets.includes(task.id))
        .map((edge) => edge.id),
      ...(topology.selection.taskToGates[task.id] ?? []),
    ]);
    const connectedEdges = topology.flow.hyperEdges.filter((edge) =>
      connectedEdgeIds.has(edge.id));
    const neighbourhoodNodes = [
      task.id,
      ...connectedEdges.flatMap((edge) => [
        ...edge.sources,
        ...(edge.sources.length > 1 || edge.targets.length > 1
          ? [`junction:${edge.id}`]
          : []),
        ...edge.targets,
      ]),
    ];
    const neighbourhoodEdges = [
      ...connectedEdges.flatMap((edge) => edgeRoutes.get(edge.id) ?? [edge.id]),
      ...topology.decisions
        .filter((decision) => decision.source === task.id)
        .flatMap((decision) => [
          `${decision.id}:source`,
          ...decision.arms.map((arm) => arm.edgeId),
        ]),
    ];
    add(
      { kind: 'task', id: task.id },
      `${task.name}, ${kind.label} Task`,
      task.name,
      facts,
    neighbourhoodNodes,
    neighbourhoodEdges,
      [task.authoredIndex, 0, 0],
      runtime?.destination,
    );
  }

  const loopEdgeIds = new Set(topology.ringLanes.flatMap((lane) => lane.edgeIds));
  const decisionArmIds = new Set(
    topology.decisions.flatMap((decision) => decision.arms.map((arm) => arm.edgeId)),
  );

  for (const lane of topology.ringLanes) {
    const runtime = options.loopFacts?.get(lane.id);
    const facts: GraphInspectionFact[] = [
      { label: 'Loop lane', value: lane.id },
      { label: 'Alias', value: lane.alias },
      { label: 'Expression', value: lane.canonicalExpression },
      { label: 'Ordered participants', value: taskNames(lane.members) },
      { label: 'Exit', value: lane.doneExpression },
    ];
    if (runtime?.turn != null) {
      facts.push({
        label: 'Turn',
        value: runtime.cap == null ? String(runtime.turn) : `${runtime.turn} / ${runtime.cap}`,
      });
    }
    if (runtime?.terminalCause) {
      facts.push({ label: 'Terminal cause', value: runtime.terminalCause });
    }
    add(
      { kind: 'loop-lane', id: lane.id },
      `Loop lane ${lane.alias}, ${taskNames(lane.members)}`,
      `Loop ${lane.alias}`,
      facts,
      lane.members,
      lane.edgeIds,
      [
        Math.min(...lane.members.map((id) => authoredIndex.get(id) ?? Number.MAX_SAFE_INTEGER)),
        1,
        0,
      ],
    );
  }

  for (const decision of topology.decisions) {
    const decisionEdges = [
      `${decision.id}:source`,
      ...decision.arms.map((arm) => arm.edgeId),
    ];
    add(
      { kind: 'predicate-decision', id: decision.id },
      `Predicate decision ${decision.alias}, routing variable ${decision.routingVar}`,
      `Predicate decision ${decision.alias}`,
      [
        { label: 'Routing alias', value: decision.alias },
        { label: 'Routing variable', value: decision.routingVar },
        { label: 'Producer', value: taskNames([decision.source]) },
        {
          label: 'Arms',
          value: decision.arms.map((arm) => arm.expression).join('; '),
        },
      ],
      [decision.source, decision.id, ...decision.arms.map((arm) => arm.target)],
      decisionEdges,
      [authoredIndex.get(decision.source) ?? Number.MAX_SAFE_INTEGER, 2, 0],
    );
    decision.arms.forEach((arm, armIndex) => {
      add(
        { kind: 'predicate-arm', id: arm.edgeId },
        `Predicate arm ${arm.expression}`,
        `Predicate arm ${arm.label}`,
        [
          { label: 'Expression', value: arm.expression },
          { label: 'Source', value: taskNames([decision.source]) },
          { label: 'Target', value: taskNames([arm.target]) },
          ...(arm.state ? [{ label: 'Traversal', value: arm.state }] : []),
        ],
        [decision.source, arm.target],
        [arm.edgeId],
        [authoredIndex.get(decision.source) ?? Number.MAX_SAFE_INTEGER, 3, armIndex],
      );
    });
  }

  for (const edge of topology.flow.hyperEdges) {
    if (edge.kind === 'unsupported' || loopEdgeIds.has(edge.id)) continue;
    const rank = edgeRank(edge);
    const routes = edgeRoutes.get(edge.id) ?? [edge.id];
    const sourceTargetFacts: GraphInspectionFact[] = [
      { label: 'Source', value: taskNames(edge.sources) },
      { label: 'Target', value: taskNames(edge.targets) },
    ];
    const isDecisionArm = decisionArmIds.has(edge.id);
    const isHyperEdge = edge.sources.length > 1 || edge.targets.length > 1;

    if (!isDecisionArm) {
      if (isHyperEdge) {
        add(
          { kind: 'hyperedge', id: edge.id },
          `HyperEdge ${edge.id}, ${taskNames(edge.sources)} to ${taskNames(edge.targets)}`,
          `HyperEdge ${edge.id}`,
          [
            { label: 'Identity', value: edge.id },
            ...sourceTargetFacts,
            ...(edge.gates.length > 0
              ? [{ label: 'Gates', value: edge.gates.map((gate) => gate.label).join(', ') }]
              : []),
          ],
          [...edge.sources, `junction:${edge.id}`, ...edge.targets],
          routes,
          [rank, 4, edge.authoredIndex],
        );
      } else {
        add(
          { kind: 'route', id: edge.id },
          `Ordinary route ${edge.id}, ${taskNames(edge.sources)} to ${taskNames(edge.targets)}`,
          `Route ${edge.id}`,
          [{ label: 'Identity', value: edge.id }, ...sourceTargetFacts],
          [...edge.sources, ...edge.targets],
          routes,
          [rank, 4, edge.authoredIndex],
        );
      }
    }

    if (isDecisionArm || loopEdgeIds.has(edge.id)) continue;
    edge.gates.forEach((gate) => {
      const id = `${edge.id}:gate:${gate.index}`;
      add(
        { kind: 'gate', id },
        `${gate.kind} Gate ${gate.label}, ${taskNames(edge.sources)} to ${taskNames(edge.targets)}`,
        `${gate.kind} Gate`,
        [
          { label: 'Identity', value: id },
          { label: 'Gate', value: gate.label },
          ...sourceTargetFacts,
          ...(gate.state ? [{ label: 'Traversal', value: gate.state }] : []),
        ],
        [...edge.sources, ...edge.targets],
        routes,
        [rank, 5, edge.authoredIndex, gate.index],
      );
    });
  }

  // A producer owns its decision immediately after itself; otherwise authored
  // task and edge indices provide the stable semantic traversal tie-break.
  subjects.sort((left, right) => {
    const length = Math.max(left.focusOrder.length, right.focusOrder.length);
    for (let index = 0; index < length; index += 1) {
      const delta = (left.focusOrder[index] ?? 0) - (right.focusOrder[index] ?? 0);
      if (delta !== 0) return delta;
    }
    return left.key.localeCompare(right.key);
  });

  return { subjects, byKey: new Map(subjects.map((subject) => [subject.key, subject])) };
}

export function graphSelectionEmphasis(
  model: GraphInteractionModel,
  subject: GraphSelectionSubject | null,
): { nodeIds: Set<string>; edgeIds: Set<string> } {
  const descriptor = subject ? model.byKey.get(graphSubjectKey(subject)) : undefined;
  return {
    nodeIds: new Set(descriptor?.nodeIds ?? []),
    edgeIds: new Set(descriptor?.edgeIds ?? []),
  };
}

export function activateGraphSelection(
  event: React.KeyboardEvent,
  select: () => void,
  activate?: () => void,
): void {
  if (event.key !== 'Enter' && event.key !== ' ') return;
  event.preventDefault();
  if (event.key === 'Enter' && activate) {
    activate();
    return;
  }
  select();
}
