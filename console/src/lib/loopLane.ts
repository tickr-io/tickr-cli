/**
 * Fail-closed projection and deterministic geometry for shipped SCC-derived
 * `kind = loop` topology. Runtime gates remain authoritative; this module only
 * replaces a proven compiled Loop's repetitive paint with one semantic lane.
 */
export interface Box {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface Point {
  x: number;
  y: number;
}

export interface LoopPredicate {
  routingVariable: string;
  op: string;
  value: string;
  expression?: string;
}

export interface LegacyLoopEdge {
  id: string;
  from: string;
  to: string;
  predicate?: LoopPredicate;
}

export interface LegacyLoopExit {
  id: string;
  sources: string[];
  targets: string[];
  predicate?: LoopPredicate;
}

export interface LoopTaskFact {
  id: string;
  routingVariables: readonly string[];
}

export interface RingLane {
  /** A real substrate edge identity used as the lane selection identity. */
  id: string;
  /** Participants in authored traversal order, with the ingress target first. */
  members: string[];
  /** Real `continue` edge identities in traversal order. */
  edgeIds: string[];
  /** Real edge closing the authored traversal. */
  backEdgeId: string;
  producerId: string;
  routingVariable: string;
  alias: string;
  canonicalExpression: string;
  doneEdgeId: string;
  doneExpression: string;
}

export interface LoopProjectionDiagnostic {
  edgeIds: string[];
  message: string;
}

export interface LegacyLoopProjection {
  lanes: RingLane[];
  diagnostics: LoopProjectionDiagnostic[];
}

export type LoopSilhouette =
  | 'self-loop'
  | 'italic-ellipse'
  | 'triangle'
  | 'circle'
  | 'horizontal-ellipse'
  | 'serpentine';

export interface LoopSegmentGeometry {
  edgeId: string;
  path: string;
  mid: Point;
  rotDeg: number;
}

export interface LoopLaneGeometry {
  silhouette: LoopSilhouette;
  center: Point;
  controlPoint: Point;
  bounds: Box;
  memberPositions: ReadonlyMap<string, Point>;
  segments: LoopSegmentGeometry[];
  path: string;
  hitPath: string;
  chevrons: Array<Point & { rotDeg: number }>;
}

export type LoopTerminalCause = 'done' | 'failed' | 'cancelled' | 'timed out';

export interface LoopControlFacts {
  turn?: number;
  cap?: number;
  terminalCause?: LoopTerminalCause;
}

const isEquality = (op: string): boolean => {
  const normalized = op.toLowerCase();
  return normalized === 'eq' || normalized === 'equals' || normalized === '==';
};

const sameMembers = (left: readonly string[], right: ReadonlySet<string>): boolean =>
  left.length === right.size && left.every((id) => right.has(id));

const stableByAuthoredOrder = (taskOrder: readonly string[]) => {
  const index = new Map(taskOrder.map((id, authoredIndex) => [id, authoredIndex]));
  return (left: string, right: string): number =>
    (index.get(left) ?? Number.MAX_SAFE_INTEGER) - (index.get(right) ?? Number.MAX_SAFE_INTEGER)
    || left.localeCompare(right);
};

/**
 * Prove the exact legacy `mkLoop` shape. Participant count is deliberately not
 * evidence: malformed or ambiguous candidates stay ordinary topology and emit
 * one typed diagnostic outside the canvas.
 */
export function detectLegacyLoopLanes(input: {
  loopEdges: readonly LegacyLoopEdge[];
  otherEdges: readonly LegacyLoopExit[];
  tasks: readonly LoopTaskFact[];
  taskOrder: readonly string[];
  aliases: ReadonlyMap<string, string>;
}): LegacyLoopProjection {
  const { loopEdges, otherEdges, tasks, taskOrder, aliases } = input;
  const compareMembers = stableByAuthoredOrder(taskOrder);
  const incident = new Map<string, LegacyLoopEdge[]>();
  for (const edge of loopEdges) {
    incident.set(edge.from, [...(incident.get(edge.from) ?? []), edge]);
    incident.set(edge.to, [...(incident.get(edge.to) ?? []), edge]);
  }

  const components: LegacyLoopEdge[][] = [];
  const visitedEdges = new Set<string>();
  for (const seed of [...loopEdges].sort((a, b) => a.id.localeCompare(b.id))) {
    if (visitedEdges.has(seed.id)) continue;
    const component: LegacyLoopEdge[] = [];
    const pending = [seed];
    while (pending.length > 0) {
      const edge = pending.pop()!;
      if (visitedEdges.has(edge.id)) continue;
      visitedEdges.add(edge.id);
      component.push(edge);
      for (const endpoint of [edge.from, edge.to]) {
        for (const neighbour of incident.get(endpoint) ?? []) pending.push(neighbour);
      }
    }
    components.push(component);
  }

  const lanes: RingLane[] = [];
  const diagnostics: LoopProjectionDiagnostic[] = [];
  const reject = (edges: readonly LegacyLoopEdge[], reason: string): void => {
    const edgeIds = edges.map((edge) => edge.id).sort();
    diagnostics.push({
      edgeIds,
      message: `Legacy Loop projection rejected for ${edgeIds.join(', ')}: ${reason}; rendering ordinary topology`,
    });
  };

  for (const component of components) {
    const members = new Set(component.flatMap((edge) => [edge.from, edge.to]));
    const predicates = component.map((edge) => edge.predicate);
    if (
      predicates.some((predicate) =>
        !predicate || !isEquality(predicate.op) || predicate.value !== 'continue'
      )
    ) {
      reject(component, 'every loop edge must carry one equality `continue` Gate');
      continue;
    }

    const routingVariables = new Set(predicates.map((predicate) => predicate!.routingVariable));
    if (routingVariables.size !== 1) {
      reject(component, 'loop edges do not read one consistent producer routing variable');
      continue;
    }
    const routingVariable = [...routingVariables][0];
    const producers = tasks.filter(
      (task) => members.has(task.id) && task.routingVariables.includes(routingVariable),
    );
    if (producers.length !== 1) {
      reject(component, 'the candidate does not have exactly one declared control producer');
      continue;
    }

    const outgoing = new Map<string, LegacyLoopEdge[]>();
    const incoming = new Map<string, LegacyLoopEdge[]>();
    for (const member of members) {
      outgoing.set(member, []);
      incoming.set(member, []);
    }
    for (const edge of component) {
      outgoing.get(edge.from)!.push(edge);
      incoming.get(edge.to)!.push(edge);
    }
    if (
      [...members].some(
        (member) => outgoing.get(member)!.length !== 1 || incoming.get(member)!.length !== 1,
      )
    ) {
      reject(component, 'the candidate is branchy or only partially overlaps a cycle');
      continue;
    }

    const authoredMembers = taskOrder.filter((id) => members.has(id));
    if (authoredMembers.length !== members.size) {
      reject(component, 'participant order is missing or internally inconsistent');
      continue;
    }

    const ingressTargets = new Set(
      otherEdges.flatMap((edge) =>
        edge.targets.filter(
          (target) => members.has(target) && edge.sources.some((source) => !members.has(source)),
        )
      ),
    );
    if (members.size > 1 && ingressTargets.size !== 1) {
      reject(component, 'the candidate does not have one unambiguous ingress');
      continue;
    }
    const entry = ingressTargets.size === 1 ? [...ingressTargets][0] : authoredMembers[0];
    if (entry !== authoredMembers[0]) {
      reject(component, 'ingress disagrees with authored participant order');
      continue;
    }

    const walkedMembers: string[] = [];
    const walkedEdges: LegacyLoopEdge[] = [];
    const seen = new Set<string>();
    let cursor = entry;
    while (!seen.has(cursor)) {
      seen.add(cursor);
      walkedMembers.push(cursor);
      const edge = outgoing.get(cursor)![0];
      walkedEdges.push(edge);
      cursor = edge.to;
    }
    if (
      cursor !== entry
      || walkedMembers.length !== members.size
      || walkedMembers.some((member, index) => member !== authoredMembers[index])
    ) {
      reject(component, 'cycle traversal disagrees with authored participant order');
      continue;
    }

    const doneCandidates = otherEdges.filter((edge) => {
      const predicate = edge.predicate;
      return predicate != null
        && predicate.routingVariable === routingVariable
        && isEquality(predicate.op)
        && predicate.value === 'done'
        && sameMembers(edge.sources, members)
        && edge.targets.length === 1
        && !members.has(edge.targets[0]);
    });
    const controlEdges = otherEdges.filter(
      (edge) =>
        edge.predicate?.routingVariable === routingVariable
        && edge.sources.some((source) => members.has(source)),
    );
    if (doneCandidates.length !== 1 || controlEdges.length !== 1) {
      reject(component, 'the candidate does not have exactly one whole-body `done` exit');
      continue;
    }

    const done = doneCandidates[0];
    const backEdge = walkedEdges[walkedEdges.length - 1];
    const continuePredicate = walkedEdges[0].predicate!;
    lanes.push({
      id: backEdge.id,
      members: walkedMembers,
      edgeIds: walkedEdges.map((edge) => edge.id),
      backEdgeId: backEdge.id,
      producerId: producers[0].id,
      routingVariable,
      alias: aliases.get(routingVariable) ?? routingVariable,
      canonicalExpression:
        continuePredicate.expression ?? `${routingVariable} == ${JSON.stringify('continue')}`,
      doneEdgeId: done.id,
      doneExpression:
        done.predicate!.expression ?? `${routingVariable} == ${JSON.stringify('done')}`,
    });
  }

  lanes.sort((left, right) => compareMembers(left.members[0], right.members[0]));
  return { lanes, diagnostics };
}

/**
 * Keep malformed Loop edges truthful without feeding their cycles to the base
 * layout. Acyclic steps enter layout; only cycle-closing edges become arcs.
 */
export function sequenceLoopEdges(
  layoutEdges: Array<{ from: string; to: string }>,
  loops: readonly { from: string; to: string }[],
): boolean[] {
  const canReach = (start: string, goal: string): boolean => {
    const stack = [start];
    const seen = new Set<string>();
    while (stack.length > 0) {
      const current = stack.pop()!;
      if (current === goal) return true;
      if (seen.has(current)) continue;
      seen.add(current);
      for (const edge of layoutEdges) {
        if (edge.from === current) stack.push(edge.to);
      }
    }
    return false;
  };

  return loops.map((edge) => {
    const closesCycle = edge.from === edge.to || canReach(edge.to, edge.from);
    if (!closesCycle) layoutEdges.push({ from: edge.from, to: edge.to });
    return closesCycle;
  });
}

export function loopSilhouette(participantCount: number): LoopSilhouette {
  if (participantCount <= 1) return 'self-loop';
  if (participantCount === 2) return 'italic-ellipse';
  if (participantCount === 3) return 'triangle';
  if (participantCount === 4) return 'circle';
  if (participantCount <= 8) return 'horizontal-ellipse';
  return 'serpentine';
}

function pointOnCard(box: Box, toward: Point): Point {
  const dx = toward.x - box.x;
  const dy = toward.y - box.y;
  const scale = 1 / Math.max(
    Math.abs(dx) / Math.max(1, box.width / 2),
    Math.abs(dy) / Math.max(1, box.height / 2),
  );
  return { x: box.x + dx * scale, y: box.y + dy * scale };
}

const pathMidpoint = (from: Point, to: Point): Point => ({
  x: (from.x + to.x) / 2,
  y: (from.y + to.y) / 2,
});

const rotation = (from: Point, to: Point): number =>
  Math.atan2(to.y - from.y, to.x - from.x) * 180 / Math.PI;

function ellipsePoint(center: Point, rx: number, ry: number, angle: number, tilt = 0): Point {
  const x = rx * Math.cos(angle);
  const y = ry * Math.sin(angle);
  const cosine = Math.cos(tilt);
  const sine = Math.sin(tilt);
  return {
    x: center.x + x * cosine - y * sine,
    y: center.y + x * sine + y * cosine,
  };
}

function geometryBounds(points: readonly Point[], boxes: readonly Box[]): Box {
  const minX = Math.min(
    ...points.map((point) => point.x),
    ...boxes.map((box) => box.x - box.width / 2),
  ) - 28;
  const minY = Math.min(
    ...points.map((point) => point.y),
    ...boxes.map((box) => box.y - box.height / 2),
  ) - 28;
  const maxX = Math.max(
    ...points.map((point) => point.x),
    ...boxes.map((box) => box.x + box.width / 2),
  ) + 28;
  const maxY = Math.max(
    ...points.map((point) => point.y),
    ...boxes.map((box) => box.y + box.height / 2),
  ) + 28;
  return {
    x: (minX + maxX) / 2,
    y: (minY + maxY) / 2,
    width: maxX - minX,
    height: maxY - minY,
  };
}

/**
 * Build count-selected geometry from fixed authored inputs. `measuredWidth`
 * and runtime state are intentionally absent, so neither can rotate, stretch,
 * reorder, or substitute a Loop silhouette.
 */
export function buildLoopLaneGeometry(
  lane: RingLane,
  memberBoxes: ReadonlyMap<string, Box>,
  center: Point,
): LoopLaneGeometry {
  const boxes = lane.members.map((member) => memberBoxes.get(member)!);
  const maxWidth = Math.max(...boxes.map((box) => box.width));
  const maxHeight = Math.max(...boxes.map((box) => box.height));
  const silhouette = loopSilhouette(lane.members.length);
  const memberPositions = new Map<string, Point>();
  const guidePoints: Point[] = [];
  const segmentGuides: Point[][] = [];

  if (silhouette === 'self-loop') {
    memberPositions.set(lane.members[0], center);
  } else if (silhouette === 'triangle') {
    const rx = Math.max(230, maxWidth * 1.25);
    const ry = Math.max(150, maxHeight * 2.2);
    const points = [
      { x: center.x, y: center.y - ry },
      { x: center.x + rx, y: center.y + ry },
      { x: center.x - rx, y: center.y + ry },
    ];
    lane.members.forEach((member, index) => memberPositions.set(member, points[index]));
  } else if (silhouette === 'serpentine') {
    const columns = 4;
    const gapX = maxWidth + 76;
    const gapY = maxHeight + 94;
    const rows = Math.ceil(lane.members.length / columns);
    lane.members.forEach((member, index) => {
      const row = Math.floor(index / columns);
      const offset = index % columns;
      const count = Math.min(columns, lane.members.length - row * columns);
      const column = row % 2 === 0 ? offset : count - 1 - offset;
      memberPositions.set(member, {
        x: center.x + (column - (columns - 1) / 2) * gapX,
        y: center.y + (row - (rows - 1) / 2) * gapY,
      });
    });
  } else {
    const isCircle = silhouette === 'circle';
    const isItalic = silhouette === 'italic-ellipse';
    const rx = isCircle
      ? Math.max(210, maxWidth * 1.25)
      : isItalic
        ? Math.max(230, maxWidth * 1.35)
        : Math.max(330, maxWidth * 1.8);
    const ry = isCircle ? rx : Math.max(130, maxHeight * 2);
    const tilt = isItalic ? -Math.PI / 14 : 0;
    const start = isItalic ? -5 * Math.PI / 6 : -Math.PI / 2;
    lane.members.forEach((member, index) => {
      const angle = start + index * 2 * Math.PI / lane.members.length;
      memberPositions.set(member, ellipsePoint(center, rx, ry, angle, tilt));
    });
    lane.members.forEach((_, index) => {
      const angle = start + (index + 0.5) * 2 * Math.PI / lane.members.length;
      segmentGuides[index] = [ellipsePoint(center, rx, ry, angle, tilt)];
    });
  }

  const positionedBoxes = lane.members.map((member, index) => ({
    ...boxes[index],
    ...memberPositions.get(member)!,
  }));

  const segments: LoopSegmentGeometry[] = [];
  if (silhouette === 'self-loop') {
    const box = positionedBoxes[0];
    const top = box.y - box.height / 2;
    const rise = Math.max(72, box.height + 28);
    const from = { x: box.x - Math.min(28, box.width / 4), y: top };
    const to = { x: box.x + Math.min(28, box.width / 4), y: top };
    const left = { x: box.x - box.width / 2 - 48, y: top - rise };
    const right = { x: box.x + box.width / 2 + 48, y: top - rise };
    const mid = { x: box.x, y: top - rise };
    guidePoints.push(from, left, right, to, mid);
    segments.push({
      edgeId: lane.edgeIds[0],
      path: `M ${from.x} ${from.y} C ${left.x} ${left.y}, ${right.x} ${right.y}, ${to.x} ${to.y}`,
      mid,
      rotDeg: 0,
    });
  } else {
    lane.members.forEach((_member, index) => {
      const nextIndex = (index + 1) % lane.members.length;
      const fromBox = positionedBoxes[index];
      const toBox = positionedBoxes[nextIndex];
      let guides = segmentGuides[index] ?? [];
      if (silhouette === 'serpentine' && nextIndex === 0) {
        const left = Math.min(...positionedBoxes.map((box) => box.x - box.width / 2)) - 54;
        const top = positionedBoxes[0].y - positionedBoxes[0].height / 2 - 54;
        guides = [
          { x: left, y: fromBox.y },
          { x: left, y: top },
          { x: positionedBoxes[0].x, y: top },
        ];
      }
      const firstGuide = guides[0] ?? { x: toBox.x, y: toBox.y };
      const lastGuide = guides[guides.length - 1] ?? { x: fromBox.x, y: fromBox.y };
      const from = pointOnCard(fromBox, firstGuide);
      const to = pointOnCard(toBox, lastGuide);
      const points = [from, ...guides, to];
      guidePoints.push(...points);
      const path = guides.length === 1 && silhouette !== 'triangle' && silhouette !== 'serpentine'
        ? `M ${from.x} ${from.y} Q ${guides[0].x} ${guides[0].y} ${to.x} ${to.y}`
        : points.map((point, pointIndex) =>
            `${pointIndex === 0 ? 'M' : 'L'} ${point.x} ${point.y}`
          ).join(' ');
      const middleIndex = Math.floor((points.length - 1) / 2);
      const mid = pathMidpoint(points[middleIndex], points[middleIndex + 1]);
      segments.push({
        edgeId: lane.edgeIds[index],
        path,
        mid,
        rotDeg: rotation(points[middleIndex], points[middleIndex + 1]),
      });
    });
  }

  const path = segments.map((segment) => segment.path).join(' ');
  const chevronSegments = segments.filter((_, index) =>
    lane.members.length <= 4
    || index === 0
    || index === segments.length - 1
    || (silhouette === 'serpentine' && (index + 1) % 4 === 0)
  );
  const bounds = geometryBounds(guidePoints, positionedBoxes);
  const controlPoint = silhouette === 'self-loop'
    ? { x: center.x, y: bounds.y - bounds.height / 2 + 44 }
    : center;

  return {
    silhouette,
    center,
    controlPoint,
    bounds,
    memberPositions,
    segments,
    path,
    hitPath: path,
    chevrons: chevronSegments.map((segment) => ({ ...segment.mid, rotDeg: segment.rotDeg })),
  };
}

export function formatLoopControlFact(alias: string, facts: LoopControlFacts = {}): string {
  const prefix = facts.terminalCause ? `${alias} · ${facts.terminalCause}` : `↻ ${alias}`;
  if (facts.turn == null) return prefix;
  return `${prefix} · turn ${facts.turn}${facts.cap == null ? '' : ` / ${facts.cap}`}`;
}
