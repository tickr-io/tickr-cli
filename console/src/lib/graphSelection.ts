import type { FlowHyperEdge, FlowTopology } from './flowModel';
import { taskTypeView } from './taskType';
import type {
  LoopBoundaryRouteLayout,
  LoopBoundaryRouteKind,
} from './graphLayout';
import type { LoopRegionLayout } from './loopRegionLayout';

export type GraphSubjectKind =
  | 'task'
  | 'hyperedge'
  | 'gate'
  | 'predicate-decision'
  | 'predicate-arm'
  | 'loop-region'
  | 'loop-lane'
  | 'boundary-route'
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

export type GraphBoundaryRouteFact =
  | 'candidate'
  | 'traversed'
  | 'coalesced'
  | 'Succeeded'
  | 'Exhausted';

export interface GraphBoundaryRouteInteractionFacts {
  fact?: GraphBoundaryRouteFact;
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
  taskOrder?: readonly string[];
  taskFacts?: ReadonlyMap<string, GraphTaskInteractionFacts>;
  loopFacts?: ReadonlyMap<string, GraphLoopInteractionFacts>;
  loopRegions?: readonly LoopRegionLayout[];
  boundaryRoutes?: readonly LoopBoundaryRouteLayout[];
  boundaryFacts?: ReadonlyMap<string, GraphBoundaryRouteInteractionFacts>;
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
 * Semantic identity is inherited from normalized graph and explicit Loop facts.
 * Responsive reflow may move paint, but coordinates never rename, reorder, or
 * replace the subject an operator selected.
 */
export function buildGraphInteractionModel(
  topology: FlowTopology,
  options: GraphInteractionOptions,
): GraphInteractionModel {
  const subjects: GraphSemanticSubject[] = [];
  const taskById = new Map(topology.flow.tasks.map((task) => [task.id, task]));
  const defaultTaskOrder = [...topology.flow.tasks]
    .sort(
      (left, right) =>
        left.authoredIndex - right.authoredIndex || left.id.localeCompare(right.id),
    )
    .map((task) => task.id);
  const authoredIndex = new Map(
    (options.taskOrder ?? defaultTaskOrder).map((taskId, index) => [taskId, index]),
  );
  for (const task of topology.flow.tasks) {
    if (!authoredIndex.has(task.id)) authoredIndex.set(task.id, authoredIndex.size);
  }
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
      [authoredIndex.get(task.id) ?? Number.MAX_SAFE_INTEGER, 0, 0],
      runtime?.destination,
    );
  }

  const loopEdgeIds = new Set(topology.ringLanes.flatMap((lane) => lane.edgeIds));
  const decisionArmIds = new Set(
    topology.decisions.flatMap((decision) => decision.arms.map((arm) => arm.edgeId)),
  );
  const boundaryHyperEdgeIds = new Set(
    (options.boundaryRoutes ?? []).map((route) => route.hyperEdgeId),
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

  const explicitRegions = options.loopRegions ?? [];
  const explicitRegionById = new Map(explicitRegions.map((region) => [region.id, region]));
  const descendantTasksByRegion = new Map<string, Set<string>>();
  const descendantTasks = (region: LoopRegionLayout): Set<string> => {
    const cached = descendantTasksByRegion.get(region.id);
    if (cached) return cached;
    const tasks = new Set<string>();
    descendantTasksByRegion.set(region.id, tasks);
    for (const member of region.directMembers) {
      if (member.kind === 'task') tasks.add(member.id);
      else {
        const child = explicitRegionById.get(member.id);
        if (child) descendantTasks(child).forEach((taskId) => tasks.add(taskId));
      }
    }
    return tasks;
  };
  const boundaryByRegion = new Map<string, LoopBoundaryRouteLayout[]>();
  for (const boundary of options.boundaryRoutes ?? []) {
    const routes = boundaryByRegion.get(boundary.regionId) ?? [];
    routes.push(boundary);
    boundaryByRegion.set(boundary.regionId, routes);
  }

  for (const region of explicitRegions) {
    const allTasks = [...descendantTasks(region)];
    const containedRegions = explicitRegions.filter((candidate) => {
      for (
        let current: LoopRegionLayout | undefined = candidate;
        current;
        current = current.parentId
          ? explicitRegionById.get(current.parentId)
          : undefined
      ) {
        if (current.id === region.id) return true;
      }
      return false;
    });
    const boundaries = containedRegions.flatMap(
      (contained) => boundaryByRegion.get(contained.id) ?? [],
    );
    const ancestors: string[] = [];
    for (
      let parent = region.parentId ? explicitRegionById.get(region.parentId) : undefined;
      parent;
      parent = parent.parentId ? explicitRegionById.get(parent.parentId) : undefined
    ) {
      ancestors.push(parent.id);
    }
    const rank = Math.min(
      ...allTasks.map((id) => authoredIndex.get(id) ?? Number.MAX_SAFE_INTEGER),
    );
    const directMemberNames = region.directMembers.map((member) =>
      member.kind === 'task'
        ? taskById.get(member.id)?.name ?? member.id
        : explicitRegionById.get(member.id)?.name ?? member.id);
    add(
      { kind: 'loop-region', id: region.id },
      `Loop region ${region.name}, containing ${allTasks.length} Tasks`,
      `Loop region ${region.name}`,
      [
        { label: 'Region', value: region.name },
        { label: 'Identity', value: region.id },
        { label: 'Direct members', value: directMemberNames.join(', ') },
        { label: 'Depth', value: String(region.depth) },
      ],
      [...allTasks, ...containedRegions.map((contained) => contained.id), ...ancestors],
      [
        ...containedRegions.flatMap((contained) =>
          contained.segments.map((segment) => segment.edgeId)),
        ...boundaries.map((boundary) => boundary.routeId),
      ],
      [rank, 1, 0],
    );
    add(
      { kind: 'loop-lane', id: region.id },
      `Loop lane ${region.name}, ordered members ${directMemberNames.join(', ')}`,
      `Loop lane ${region.name}`,
      [
        { label: 'Loop lane', value: region.name },
        { label: 'Ordered direct members', value: directMemberNames.join(', ') },
      ],
      region.directMembers.map((member) => member.id),
      region.segments.map((segment) => segment.edgeId),
      [rank, 1, 1],
    );
  }

  const boundaryKindLabel: Record<LoopBoundaryRouteKind, string> = {
    entry: 'Entry',
    succeeded: 'Succeeded',
    exhausted: 'Exhausted',
  };
  for (const boundary of options.boundaryRoutes ?? []) {
    const runtime = options.boundaryFacts?.get(boundary.id);
    const rank = Math.min(
      ...boundary.endpointIds.map(
        (id) => authoredIndex.get(id) ?? Number.MAX_SAFE_INTEGER,
      ),
    );
    const label =
      boundary.kind === 'entry'
        ? `Entry ${(boundary.entryOrdinal ?? 0) + 1}`
        : boundaryKindLabel[boundary.kind];
    add(
      { kind: 'boundary-route', id: boundary.id },
      `${label} boundary route for Loop ${boundary.regionName}`,
      `${boundary.regionName} · ${label}`,
      [
        { label: 'Boundary', value: label },
        { label: 'Route', value: boundary.routeId },
        { label: 'From', value: taskNames([boundary.fromMemberId]) },
        { label: 'To', value: taskNames([boundary.toMemberId]) },
        { label: 'Crossing', value: `${boundary.crossingSide} boundary` },
        ...(runtime?.fact ? [{ label: 'Fact', value: runtime.fact }] : []),
      ],
      [...boundary.endpointIds, boundary.regionId],
      [boundary.routeId],
      [rank, 1, 2, boundary.entryOrdinal ?? (boundary.kind === 'succeeded' ? 1_000 : 1_001)],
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

    if (!isDecisionArm && !boundaryHyperEdgeIds.has(edge.id)) {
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

  // Expand valid containment before sorting every semantic subject. This gives
  // hulls, lanes, boundary routes, and Tasks one recursive authored keyboard
  // sequence while retaining each related subject's existing local tie-break.
  const focusPositionBySubject = new Map<string, number>();
  let nextFocusPosition = 0;
  const recordFocusPosition = (key: string): void => {
    if (focusPositionBySubject.has(key)) return;
    focusPositionBySubject.set(key, nextFocusPosition);
    nextFocusPosition += 1;
  };
  const emitRegionFocus = (region: LoopRegionLayout): void => {
    recordFocusPosition(`loop-region:${region.id}`);
    recordFocusPosition(`loop-lane:${region.id}`);
    [...(boundaryByRegion.get(region.id) ?? [])]
      .sort(
        (left, right) =>
          (left.entryOrdinal ?? Number.MAX_SAFE_INTEGER) -
            (right.entryOrdinal ?? Number.MAX_SAFE_INTEGER) ||
          left.id.localeCompare(right.id),
      )
      .forEach((boundary) => recordFocusPosition(`boundary-route:${boundary.id}`));
    for (const member of region.directMembers) {
      if (member.kind === 'task') recordFocusPosition(`task:${member.id}`);
      else {
        const child = explicitRegionById.get(member.id);
        if (child) emitRegionFocus(child);
      }
    }
  };

  const containedTaskIds = new Set(
    explicitRegions.flatMap((region) =>
      region.directMembers.flatMap((member) => (member.kind === 'task' ? [member.id] : [])),
    ),
  );
  const topLevelUnits: Array<{
    key: string;
    firstTaskIndex: number;
    region?: LoopRegionLayout;
    taskId?: string;
  }> = [
    ...explicitRegions
      .filter((region) => region.parentId === null)
      .map((region) => ({
        key: `region:${region.id}`,
        firstTaskIndex: Math.min(
          ...[...descendantTasks(region)].map(
            (taskId) => authoredIndex.get(taskId) ?? Number.MAX_SAFE_INTEGER,
          ),
        ),
        region,
      })),
    ...topology.flow.tasks
      .filter((task) => !containedTaskIds.has(task.id))
      .map((task) => ({
        key: `task:${task.id}`,
        firstTaskIndex: authoredIndex.get(task.id) ?? Number.MAX_SAFE_INTEGER,
        taskId: task.id,
      })),
  ];
  topLevelUnits
    .sort(
      (left, right) =>
        left.firstTaskIndex - right.firstTaskIndex || left.key.localeCompare(right.key),
    )
    .forEach((unit) => {
      if (unit.region) emitRegionFocus(unit.region);
      else if (unit.taskId) recordFocusPosition(`task:${unit.taskId}`);
    });
  topology.flow.tasks.forEach((task) => recordFocusPosition(`task:${task.id}`));

  const taskIdByOrder = new Map([...authoredIndex].map(([taskId, index]) => [index, taskId]));
  subjects.forEach((subject) => {
    const exactPosition = focusPositionBySubject.get(subject.key);
    const rankedTaskId = taskIdByOrder.get(subject.focusOrder[0]);
    const inheritedPosition = rankedTaskId
      ? focusPositionBySubject.get(`task:${rankedTaskId}`)
      : undefined;
    const position = exactPosition ?? inheritedPosition;
    if (position !== undefined) {
      subject.focusOrder = [position, ...subject.focusOrder.slice(1)];
    }
  });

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

export function graphContainmentPath(
  regions: readonly LoopRegionLayout[],
  subject: GraphSemanticSubject | undefined,
): LoopRegionLayout[] {
  if (!subject || regions.length === 0) return [];

  const regionById = new Map(regions.map((region) => [region.id, region]));
  const descendantTasksByRegion = new Map<string, Set<string>>();
  const descendantTasks = (region: LoopRegionLayout): Set<string> => {
    const cached = descendantTasksByRegion.get(region.id);
    if (cached) return cached;
    const tasks = new Set<string>();
    descendantTasksByRegion.set(region.id, tasks);
    for (const member of region.directMembers) {
      if (member.kind === 'task') tasks.add(member.id);
      else {
        const child = regionById.get(member.id);
        if (child) descendantTasks(child).forEach((taskId) => tasks.add(taskId));
      }
    }
    return tasks;
  };

  let selectedRegion =
    subject.selection.kind === 'loop-region' || subject.selection.kind === 'loop-lane'
      ? regionById.get(subject.selection.id)
      : subject.nodeIds
          .map((id) => regionById.get(id))
          .filter((region): region is LoopRegionLayout => region != null)
          .sort((left, right) => right.depth - left.depth || left.id.localeCompare(right.id))[0];

  if (!selectedRegion) {
    const knownTaskIds = new Set(regions.flatMap((region) => [...descendantTasks(region)]));
    const subjectTaskIds =
      subject.selection.kind === 'task'
        ? [subject.selection.id]
        : subject.nodeIds.filter((id) => knownTaskIds.has(id));
    selectedRegion = regions
      .filter(
        (region) =>
          subjectTaskIds.length > 0 &&
          subjectTaskIds.every((taskId) => descendantTasks(region).has(taskId)),
      )
      .sort((left, right) => right.depth - left.depth || left.id.localeCompare(right.id))[0];
  }

  if (!selectedRegion) return [];
  const path: LoopRegionLayout[] = [];
  const seen = new Set<string>();
  for (
    let current: LoopRegionLayout | undefined = selectedRegion;
    current && !seen.has(current.id);
    current = current.parentId ? regionById.get(current.parentId) : undefined
  ) {
    seen.add(current.id);
    path.push(current);
  }
  return path.reverse();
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
