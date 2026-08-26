import {
  buildLoopLaneGeometry,
  type Box,
  type LoopLaneGeometry,
  type RingLane,
} from './loopLane';
import {
  layoutExplicitLoopRegions,
  type LoopRegionLayout,
  type LoopRegionMember,
} from './loopRegionLayout';
import type { FlowDiagnostic, FlowRoute, FlowTopology } from './flowModel';
import type { SerpKind } from './hyperGraph';

export const TASK_W = 178;
export const TASK_H = 54;
export const JUNCTION = 20;
export const CHAIN_MIN = 5;
const PREDICATE_DECISION_SIZE = 34;
const GATE_BADGE_WIDTH = 168;
const GATE_BADGE_HEIGHT = 28;
const GATE_BADGE_GAP = 4;

const MIN_CARD_W = 160;
const MIN_CARD_H = 54;
const GAP_X = 56;
const GAP_Y = 76;
const MARGIN = 24;
const ROUTE_CLEARANCE = 10;
const ROUTE_TRACK_GAP = 14;
const LABEL_GAP = 18;
const HIT_WIDTH = 12;
const BRIDGE_RADIUS = 6;

export type { Box } from './loopLane';

export type PortSide = 'north' | 'east' | 'south' | 'west';

export interface Point {
  x: number;
  y: number;
}

export interface Seg {
  path: string;
  mid: Point;
  serpKind?: SerpKind;
}

export interface CardFootprint {
  width: number;
  height: number;
}

export interface PerimeterPort extends Point {
  id: string;
  nodeId: string;
  routeId: string;
  role: 'source' | 'target';
  side: PortSide;
}

export interface LabelCell extends Box {
  routeId: string;
  text: string;
}

export interface RouteBridge extends Point {
  radius: number;
}

export interface RouteGeometry extends Seg {
  id: string;
  hyperEdgeId: string;
  from: string;
  to: string;
  points: Point[];
  sourcePort: PerimeterPort;
  targetPort: PerimeterPort;
  hitPath: string;
  hitWidth: number;
  bridges: RouteBridge[];
  label?: LabelCell;
}

export type LoopBoundaryRouteKind = 'entry' | 'succeeded' | 'exhausted';

export interface LoopBoundaryPort extends Point {
  id: string;
  side: PortSide;
}

export interface LoopBoundaryRouteLayout {
  id: string;
  regionId: string;
  regionName: string;
  kind: LoopBoundaryRouteKind;
  entryOrdinal?: number;
  fromMemberId: string;
  toMemberId: string;
  routeId: string;
  hyperEdgeId: string;
  endpointIds: readonly string[];
  port: LoopBoundaryPort;
  crossingSide: PortSide;
  label: LabelCell;
  labelStraight: readonly [Point, Point];
  path: string;
  hitPath: string;
  hitWidth: number;
}

export interface JunctionGeometry extends Box {
  id: string;
  hyperEdgeId: string;
  ports: PerimeterPort[];
}

export interface FitBounds {
  minX: number;
  minY: number;
  maxX: number;
  maxY: number;
  width: number;
  height: number;
}

export interface GraphLayoutDiagnostic {
  code: 'cyclic-topology' | 'invalid-loop-region' | 'unroutable-edge';
  message: string;
  subjectId?: string;
}

export interface RingLayout extends RingLane, LoopLaneGeometry {}

export interface PredicateDecisionArmLayout {
  edgeId: string;
  target: string;
  label: string;
  expression: string;
  state?: string;
}

export interface PredicateDecisionLayout {
  id: string;
  source: string;
  routingVar: string;
  alias: string;
  marker: Point;
  sourceRouteId: string;
  arms: PredicateDecisionArmLayout[];
}

export interface GraphLayoutInput {
  topology: FlowTopology;
  measuredWidth: number;
  cardFootprints?: ReadonlyMap<string, CardFootprint>;
  junctionFootprints?: ReadonlyMap<string, CardFootprint>;
  loopRegions?: unknown;
  activeMemberByLoop?: ReadonlyMap<string, string>;
}

export interface GraphLayout {
  pos: Record<string, Box>;
  cards: ReadonlyMap<string, Box>;
  ports: readonly PerimeterPort[];
  junctions: readonly JunctionGeometry[];
  routes: ReadonlyMap<string, RouteGeometry>;
  labels: ReadonlyMap<string, LabelCell>;
  fitBounds: FitBounds;
  diagnostics: ReadonlyArray<FlowDiagnostic | GraphLayoutDiagnostic>;
  width: number;
  height: number;
  rings: RingLayout[];
  regions: LoopRegionLayout[];
  boundaryRoutes: LoopBoundaryRouteLayout[];
  predicateDecisions: PredicateDecisionLayout[];
  internalSeg: Map<string, Seg>;
  ringStepIds: Set<string>;
  edgeRoutes: Map<string, Seg>;
  arcLanes: Map<string, number>;
}

export function gateChipBox(labels: string[]): CardFootprint {
  return {
    width: Math.max(
      JUNCTION,
      labels.length * GATE_BADGE_WIDTH + Math.max(0, labels.length - 1) * GATE_BADGE_GAP,
    ),
    height: GATE_BADGE_HEIGHT,
  };
}

function taskFootprint(id: string, footprints?: ReadonlyMap<string, CardFootprint>): CardFootprint {
  const footprint = footprints?.get(id);
  return {
    width: Math.max(MIN_CARD_W, footprint?.width ?? TASK_W),
    height: Math.max(MIN_CARD_H, footprint?.height ?? TASK_H),
  };
}

function stableTopologicalOrder(topology: FlowTopology): {
  order: string[];
  cyclic: string[];
} {
  const authored = topology.flow.tasks
    .filter((task) => topology.flow.hyperNodes.some((node) => node.id === task.id))
    .map((task) => task.id);
  const authoredIndex = new Map(authored.map((id, index) => [id, index]));
  const outgoing = new Map(authored.map((id) => [id, new Set<string>()]));
  const indegree = new Map(authored.map((id) => [id, 0]));

  const projectedLoopEdgeIds = new Set(topology.ringLanes.flatMap((lane) => lane.edgeIds));
  for (const edge of topology.flow.hyperEdges) {
    if (projectedLoopEdgeIds.has(edge.id)) continue;
    if (edge.kind === 'loop') continue;
    const sources = edge.sources.filter((id) => indegree.has(id));
    const targets = edge.targets.filter((id) => indegree.has(id));
    for (const source of sources) {
      for (const target of targets) {
        if (source === target || outgoing.get(source)!.has(target)) continue;
        outgoing.get(source)!.add(target);
        indegree.set(target, indegree.get(target)! + 1);
      }
    }
  }

  const ready = authored.filter((id) => indegree.get(id) === 0);
  const order: string[] = [];
  while (ready.length > 0) {
    ready.sort((a, b) => authoredIndex.get(a)! - authoredIndex.get(b)!);
    const next = ready.shift()!;
    order.push(next);
    for (const target of outgoing.get(next)!) {
      const remaining = indegree.get(target)! - 1;
      indegree.set(target, remaining);
      if (remaining === 0) ready.push(target);
    }
  }
  const placed = new Set(order);
  const cyclic = authored.filter((id) => !placed.has(id));
  return { order: [...order, ...cyclic], cyclic };
}

function placeTasks(
  topology: FlowTopology,
  measuredWidth: number,
  footprints?: ReadonlyMap<string, CardFootprint>,
): { pos: Record<string, Box>; columns: number; order: string[]; diagnostics: GraphLayoutDiagnostic[] } {
  const availableWidth = Math.max(MIN_CARD_W + MARGIN * 2, Math.floor(measuredWidth || 900));
  const topological = stableTopologicalOrder(topology);
  const decisionsBySource = new Map<string, string[]>();
  for (const decision of topology.decisions) {
    const ids = decisionsBySource.get(decision.source) ?? [];
    ids.push(decision.id);
    decisionsBySource.set(decision.source, ids);
  }
  const order = topological.order.flatMap((id) => [
    id,
    ...(decisionsBySource.get(id) ?? []).sort((left, right) => left.localeCompare(right)),
  ]);
  const decisionIds = new Set(topology.decisions.map((decision) => decision.id));
  const footprintFor = (id: string): CardFootprint =>
    decisionIds.has(id)
      ? { width: PREDICATE_DECISION_SIZE, height: PREDICATE_DECISION_SIZE }
      : taskFootprint(id, footprints);
  const widest = Math.max(MIN_CARD_W, ...order.map((id) => footprintFor(id).width));
  const columns = Math.max(
    1,
    Math.floor((availableWidth - MARGIN * 2 + GAP_X) / (widest + GAP_X)),
  );
  const rowHeights: number[] = [];
  for (let index = 0; index < order.length; index += 1) {
    const row = Math.floor(index / columns);
    rowHeights[row] = Math.max(rowHeights[row] ?? 0, footprintFor(order[index]).height);
  }
  const rowTop: number[] = [];
  rowHeights.forEach((_, row) => {
    rowTop[row] = row === 0 ? MARGIN : rowTop[row - 1] + rowHeights[row - 1] + GAP_Y;
  });

  const pos: Record<string, Box> = {};
  order.forEach((id, index) => {
    const row = Math.floor(index / columns);
    const offset = index % columns;
    const countInRow = Math.min(columns, order.length - row * columns);
    const column = row % 2 === 0 ? offset : countInRow - 1 - offset;
    const footprint = footprintFor(id);
    pos[id] = {
      x: MARGIN + widest / 2 + column * (widest + GAP_X),
      y: rowTop[row] + footprint.height / 2,
      width: footprint.width,
      height: footprint.height,
    };
  });

  return {
    pos,
    order,
    columns,
    diagnostics: topological.cyclic.length > 0
      ? [{
          code: 'cyclic-topology',
          message: `Ordinary topology contains a cycle through ${topological.cyclic.join(', ')}; authored order retained for truthful rendering`,
        }]
      : [],
  };
}

function placeRings(topology: FlowTopology, pos: Record<string, Box>): RingLayout[] {
  const rings: RingLayout[] = [];
  for (const lane of topology.ringLanes) {
    const memberBoxes = new Map(
      lane.members
        .map((member) => [member, pos[member]] as const)
        .filter((entry): entry is readonly [string, Box] => entry[1] != null),
    );
    if (memberBoxes.size !== lane.members.length) continue;

    const desiredY = lane.members.reduce((sum, member) => sum + pos[member].y, 0)
      / lane.members.length;
    let center = { x: 0, y: desiredY };
    let geometry = buildLoopLaneGeometry(lane, memberBoxes, center);
    const top = geometry.bounds.y - geometry.bounds.height / 2;
    center = {
      x: MARGIN - (geometry.bounds.x - geometry.bounds.width / 2),
      y: desiredY + Math.max(0, MARGIN - top),
    };
    geometry = buildLoopLaneGeometry(lane, memberBoxes, center);

    const unrelated = Object.entries(pos)
      .filter(([id]) => !lane.members.includes(id))
      .map(([, box]) => box);
    while (
      [...geometry.memberPositions].some(([member, point]) =>
        unrelated.some((box) => boxesIntersect({ ...pos[member], ...point }, box))
      )
    ) {
      center = { ...center, y: center.y + geometry.bounds.height + GAP_Y };
      geometry = buildLoopLaneGeometry(lane, memberBoxes, center);
    }

    for (const [member, point] of geometry.memberPositions) {
      pos[member] = { ...pos[member], ...point };
    }
    rings.push({ ...lane, ...geometry });
  }
  return rings;
}

function placeJunctions(
  topology: FlowTopology,
  pos: Record<string, Box>,
  footprints?: ReadonlyMap<string, CardFootprint>,
): void {
  for (const junction of topology.junctions) {
    const owner = topology.flow.hyperEdges.find((edge) => edge.id === junction.hyperEdgeId);
    if (!owner) continue;
    const sourceBoxes = owner.sources.map((id) => pos[id]).filter((box): box is Box => box != null);
    const targetBoxes = owner.targets.map((id) => pos[id]).filter((box): box is Box => box != null);
    if (sourceBoxes.length === 0 || targetBoxes.length === 0) continue;
    const footprint = footprints?.get(junction.id) ?? (junction.gates.length > 0
      ? gateChipBox(junction.gates.map((gate) => gate.label))
      : { width: JUNCTION, height: JUNCTION });
    const sourceRight = Math.max(...sourceBoxes.map((box) => box.x + box.width / 2));
    const sourceBottom = Math.max(...sourceBoxes.map((box) => box.y + box.height / 2));
    const targetLeft = Math.min(...targetBoxes.map((box) => box.x - box.width / 2));
    const targetTop = Math.min(...targetBoxes.map((box) => box.y - box.height / 2));
    let x = (sourceRight + targetLeft) / 2;
    let y = [...sourceBoxes, ...targetBoxes].reduce((sum, box) => sum + box.y, 0)
      / (sourceBoxes.length + targetBoxes.length);
    const candidate = { x, y, width: footprint.width, height: footprint.height };
    const noHorizontalCorridor =
      targetLeft - sourceRight < footprint.width + 4 * (ROUTE_CLEARANCE + 1);
    if (
      noHorizontalCorridor
      || [...sourceBoxes, ...targetBoxes].some((box) =>
        boxesIntersect(candidate, inflate(box, ROUTE_CLEARANCE))
      )
    ) {
      x = sourceBoxes.reduce((sum, box) => sum + box.x, 0) / sourceBoxes.length;
      const verticalCorridor = targetTop - sourceBottom;
      y = verticalCorridor >= footprint.height + 4 * (ROUTE_CLEARANCE + 1)
        ? (sourceBottom + targetTop) / 2
        : sourceBottom
          + footprint.height / 2
          + 2 * (ROUTE_CLEARANCE + 1)
          + ROUTE_TRACK_GAP;
    }
    pos[junction.id] = { x, y, width: footprint.width, height: footprint.height };
  }
}

function inflate(box: Box, amount: number): Box {
  return { ...box, width: box.width + amount * 2, height: box.height + amount * 2 };
}

function boxesIntersect(a: Box, b: Box): boolean {
  return Math.abs(a.x - b.x) * 2 < a.width + b.width
    && Math.abs(a.y - b.y) * 2 < a.height + b.height;
}

function sideToward(from: Box, to: Box): PortSide {
  const dx = to.x - from.x;
  const dy = to.y - from.y;
  if (Math.abs(dx) >= Math.abs(dy)) return dx >= 0 ? 'east' : 'west';
  return dy >= 0 ? 'south' : 'north';
}

function pointOnSide(box: Box, side: PortSide, offset: number): Point {
  if (side === 'east') return { x: box.x + box.width / 2, y: box.y + offset };
  if (side === 'west') return { x: box.x - box.width / 2, y: box.y + offset };
  if (side === 'south') return { x: box.x + offset, y: box.y + box.height / 2 };
  return { x: box.x + offset, y: box.y - box.height / 2 };
}

function routePorts(routes: FlowRoute[], pos: Record<string, Box>): PerimeterPort[] {
  const declarations: Array<Omit<PerimeterPort, 'x' | 'y'> & { box: Box }> = [];
  for (const route of routes) {
    const source = pos[route.from];
    const target = pos[route.to];
    if (!source || !target) continue;
    declarations.push({
      id: `${route.from}:${route.id}:source`,
      nodeId: route.from,
      routeId: route.id,
      role: 'source',
      side: sideToward(source, target),
      box: source,
    });
    declarations.push({
      id: `${route.to}:${route.id}:target`,
      nodeId: route.to,
      routeId: route.id,
      role: 'target',
      side: sideToward(target, source),
      box: target,
    });
  }

  const groups = new Map<string, typeof declarations>();
  for (const declaration of declarations) {
    const key = `${declaration.nodeId}:${declaration.side}`;
    const group = groups.get(key) ?? [];
    group.push(declaration);
    groups.set(key, group);
  }

  const ports: PerimeterPort[] = [];
  for (const group of groups.values()) {
    group.sort((a, b) => a.routeId.localeCompare(b.routeId) || a.role.localeCompare(b.role));
    group.forEach((declaration, index) => {
      const span = declaration.side === 'east' || declaration.side === 'west'
        ? Math.max(0, declaration.box.height - 18)
        : Math.max(0, declaration.box.width - 24);
      const offset = group.length === 1 ? 0 : -span / 2 + span * index / (group.length - 1);
      ports.push({ ...declaration, ...pointOnSide(declaration.box, declaration.side, offset), box: undefined } as PerimeterPort);
    });
  }
  return ports;
}

function segmentIntersectsBox(a: Point, b: Point, box: Box): boolean {
  const left = box.x - box.width / 2;
  const right = box.x + box.width / 2;
  const top = box.y - box.height / 2;
  const bottom = box.y + box.height / 2;
  if (a.y === b.y) {
    return a.y > top && a.y < bottom && Math.max(a.x, b.x) > left && Math.min(a.x, b.x) < right;
  }
  if (a.x === b.x) {
    return a.x > left && a.x < right && Math.max(a.y, b.y) > top && Math.min(a.y, b.y) < bottom;
  }
  return true;
}

function routeIsClear(points: Point[], obstacles: Box[]): boolean {
  for (let index = 0; index < points.length - 1; index += 1) {
    if (obstacles.some((box) => segmentIntersectsBox(points[index], points[index + 1], box))) return false;
  }
  return true;
}

function compactPoints(points: Point[]): Point[] {
  const compacted: Point[] = [];
  for (const point of points) {
    const previous = compacted.at(-1);
    if (previous && previous.x === point.x && previous.y === point.y) continue;
    compacted.push(point);
    while (compacted.length >= 3) {
      const a = compacted.at(-3)!;
      const b = compacted.at(-2)!;
      const c = compacted.at(-1)!;
      if ((a.x === b.x && b.x === c.x) || (a.y === b.y && b.y === c.y)) compacted.splice(-2, 1);
      else break;
    }
  }
  return compacted;
}

function polylinePath(points: Point[]): string {
  return points.map((point, index) => `${index === 0 ? 'M' : 'L'} ${point.x} ${point.y}`).join(' ');
}

function midpoint(points: Point[]): Point {
  const lengths = points.slice(0, -1).map((point, index) => Math.abs(points[index + 1].x - point.x) + Math.abs(points[index + 1].y - point.y));
  const half = lengths.reduce((sum, length) => sum + length, 0) / 2;
  let walked = 0;
  for (let index = 0; index < lengths.length; index += 1) {
    if (walked + lengths[index] >= half) {
      const a = points[index];
      const b = points[index + 1];
      const fraction = lengths[index] === 0 ? 0 : (half - walked) / lengths[index];
      return { x: a.x + (b.x - a.x) * fraction, y: a.y + (b.y - a.y) * fraction };
    }
    walked += lengths[index];
  }
  return points.at(-1) ?? { x: 0, y: 0 };
}

function visibilityPath(source: Point, target: Point, obstacles: Box[]): Point[] | null {
  const xs = [...new Set([
    source.x,
    target.x,
    ...obstacles.flatMap((box) => [
      box.x - box.width / 2 - 1,
      box.x + box.width / 2 + 1,
    ]),
  ])].sort((a, b) => a - b);
  const ys = [...new Set([
    source.y,
    target.y,
    ...obstacles.flatMap((box) => [
      box.y - box.height / 2 - 1,
      box.y + box.height / 2 + 1,
    ]),
  ])].sort((a, b) => a - b);
  const key = (point: Point) => `${point.x}:${point.y}`;
  const points = new Map<string, Point>();
  for (const x of xs) {
    for (const y of ys) {
      const point = { x, y };
      const insideObstacle = obstacles.some((box) => {
        const left = box.x - box.width / 2;
        const right = box.x + box.width / 2;
        const top = box.y - box.height / 2;
        const bottom = box.y + box.height / 2;
        return x > left && x < right && y > top && y < bottom;
      });
      if (!insideObstacle) points.set(key(point), point);
    }
  }

  const adjacency = new Map<string, string[]>();
  const connectVisible = (line: Point[]) => {
    for (let index = 0; index < line.length - 1; index += 1) {
      const a = line[index];
      const b = line[index + 1];
      if (!routeIsClear([a, b], obstacles)) continue;
      const aKey = key(a);
      const bKey = key(b);
      adjacency.set(aKey, [...(adjacency.get(aKey) ?? []), bKey]);
      adjacency.set(bKey, [...(adjacency.get(bKey) ?? []), aKey]);
    }
  };
  for (const y of ys) {
    connectVisible([...points.values()].filter((point) => point.y === y).sort((a, b) => a.x - b.x));
  }
  for (const x of xs) {
    connectVisible([...points.values()].filter((point) => point.x === x).sort((a, b) => a.y - b.y));
  }

  const start = key(source);
  const finish = key(target);
  const queue = [start];
  const previous = new Map<string, string | null>([[start, null]]);
  while (queue.length > 0 && !previous.has(finish)) {
    const current = queue.shift()!;
    for (const next of adjacency.get(current) ?? []) {
      if (previous.has(next)) continue;
      previous.set(next, current);
      queue.push(next);
    }
  }
  if (!previous.has(finish)) return null;
  const path: Point[] = [];
  for (let cursor: string | null = finish; cursor != null; cursor = previous.get(cursor) ?? null) {
    path.push(points.get(cursor) ?? (cursor === start ? source : target));
  }
  return compactPoints(path.reverse());
}

function routeConflictScore(points: Point[], existingRoutes: Point[][]): number {
  let score = 0;
  for (let index = 0; index < points.length - 1; index += 1) {
    const a = points[index];
    const b = points[index + 1];
    for (const existing of existingRoutes) {
      for (let existingIndex = 0; existingIndex < existing.length - 1; existingIndex += 1) {
        const c = existing[existingIndex];
        const d = existing[existingIndex + 1];
        if (a.y === b.y && c.y === d.y && a.y === c.y) {
          const overlap = Math.min(Math.max(a.x, b.x), Math.max(c.x, d.x))
            - Math.max(Math.min(a.x, b.x), Math.min(c.x, d.x));
          if (overlap > 0) score += 10;
          continue;
        }
        if (a.x === b.x && c.x === d.x && a.x === c.x) {
          const overlap = Math.min(Math.max(a.y, b.y), Math.max(c.y, d.y))
            - Math.max(Math.min(a.y, b.y), Math.min(c.y, d.y));
          if (overlap > 0) score += 10;
          continue;
        }
        const horizontalA = a.y === b.y;
        const horizontalC = c.y === d.y;
        if (horizontalA === horizontalC) continue;
        const horizontalStart = horizontalA ? a : c;
        const horizontalEnd = horizontalA ? b : d;
        const verticalStart = horizontalA ? c : a;
        const verticalEnd = horizontalA ? d : b;
        const crosses =
          verticalStart.x > Math.min(horizontalStart.x, horizontalEnd.x)
          && verticalStart.x < Math.max(horizontalStart.x, horizontalEnd.x)
          && horizontalStart.y > Math.min(verticalStart.y, verticalEnd.y)
          && horizontalStart.y < Math.max(verticalStart.y, verticalEnd.y);
        if (crosses) score += 1;
      }
    }
  }
  return score;
}

function routePoints(
  source: PerimeterPort,
  target: PerimeterPort,
  obstacles: Box[],
  routeIndex: number,
  existingRoutes: Point[][],
): Point[] | null {
  const outside = (port: PerimeterPort): Point => {
    const distance = ROUTE_CLEARANCE + 1;
    if (port.side === 'east') return { x: port.x + distance, y: port.y };
    if (port.side === 'west') return { x: port.x - distance, y: port.y };
    if (port.side === 'south') return { x: port.x, y: port.y + distance };
    return { x: port.x, y: port.y - distance };
  };
  const sourceOutside = outside(source);
  const targetOutside = outside(target);
  const candidates: Point[][] = [];

  if (
    (sourceOutside.x === targetOutside.x || sourceOutside.y === targetOutside.y)
    && routeIsClear([sourceOutside, targetOutside], obstacles)
  ) {
    candidates.push([sourceOutside, targetOutside]);
  }

  const lane = (routeIndex % 7 - 3) * ROUTE_TRACK_GAP;
  const horizontalMid = Math.max(MARGIN, (sourceOutside.x + targetOutside.x) / 2 + lane);
  const verticalMid = Math.max(MARGIN, (sourceOutside.y + targetOutside.y) / 2 + lane);
  for (const candidate of [
    [
      sourceOutside,
      { x: horizontalMid, y: sourceOutside.y },
      { x: horizontalMid, y: targetOutside.y },
      targetOutside,
    ],
    [
      sourceOutside,
      { x: sourceOutside.x, y: verticalMid },
      { x: targetOutside.x, y: verticalMid },
      targetOutside,
    ],
  ]) {
    const compacted = compactPoints(candidate);
    if (routeIsClear(compacted, obstacles)) candidates.push(compacted);
  }

  const bottom = Math.max(
    sourceOutside.y,
    targetOutside.y,
    ...obstacles.map((box) => box.y + box.height / 2),
  ) + GAP_Y / 2 + routeIndex * ROUTE_TRACK_GAP;
  const fallback = compactPoints([
    sourceOutside,
    { x: sourceOutside.x, y: bottom },
    { x: targetOutside.x, y: bottom },
    targetOutside,
  ]);
  if (routeIsClear(fallback, obstacles)) candidates.push(fallback);
  const visible = visibilityPath(sourceOutside, targetOutside, obstacles);
  if (visible) candidates.push(visible);
  if (candidates.length === 0) return null;

  const routeLength = (points: Point[]) => points.slice(0, -1).reduce(
    (sum, point, index) =>
      sum + Math.abs(points[index + 1].x - point.x) + Math.abs(points[index + 1].y - point.y),
    0,
  );
  candidates.sort((a, b) =>
    routeConflictScore(a, existingRoutes) - routeConflictScore(b, existingRoutes)
    || routeLength(a) - routeLength(b)
  );
  return compactPoints([source, ...candidates[0], target]);
}

function crossingBridges(routes: Array<{ id: string; points: Point[] }>): Map<string, RouteBridge[]> {
  const bridges = new Map<string, RouteBridge[]>();
  for (const horizontalRoute of routes) {
    for (let horizontalIndex = 0; horizontalIndex < horizontalRoute.points.length - 1; horizontalIndex += 1) {
      const a = horizontalRoute.points[horizontalIndex];
      const b = horizontalRoute.points[horizontalIndex + 1];
      if (a.y !== b.y) continue;
      for (const verticalRoute of routes) {
        if (verticalRoute.id === horizontalRoute.id) continue;
        for (let verticalIndex = 0; verticalIndex < verticalRoute.points.length - 1; verticalIndex += 1) {
          const c = verticalRoute.points[verticalIndex];
          const d = verticalRoute.points[verticalIndex + 1];
          if (c.x !== d.x) continue;
          const withinHorizontal = c.x > Math.min(a.x, b.x) + BRIDGE_RADIUS && c.x < Math.max(a.x, b.x) - BRIDGE_RADIUS;
          const withinVertical = a.y > Math.min(c.y, d.y) + BRIDGE_RADIUS && a.y < Math.max(c.y, d.y) - BRIDGE_RADIUS;
          if (!withinHorizontal || !withinVertical) continue;
          const list = bridges.get(horizontalRoute.id) ?? [];
          if (!list.some((bridge) => bridge.x === c.x && bridge.y === a.y)) {
            list.push({ x: c.x, y: a.y, radius: BRIDGE_RADIUS });
            bridges.set(horizontalRoute.id, list);
          }
        }
      }
    }
  }
  return bridges;
}

function bridgedPath(points: Point[], bridges: RouteBridge[]): string {
  let path = `M ${points[0].x} ${points[0].y}`;
  for (let index = 0; index < points.length - 1; index += 1) {
    const a = points[index];
    const b = points[index + 1];
    if (a.y !== b.y) {
      path += ` L ${b.x} ${b.y}`;
      continue;
    }
    const direction = Math.sign(b.x - a.x) || 1;
    const crossings = bridges
      .filter((bridge) => bridge.y === a.y && bridge.x > Math.min(a.x, b.x) && bridge.x < Math.max(a.x, b.x))
      .sort((left, right) => direction * (left.x - right.x));
    for (const bridge of crossings) {
      path += ` L ${bridge.x - direction * bridge.radius} ${a.y}`;
      path += ` Q ${bridge.x} ${a.y - bridge.radius} ${bridge.x + direction * bridge.radius} ${a.y}`;
    }
    path += ` L ${b.x} ${b.y}`;
  }
  return path;
}

function labelCell(routeId: string, text: string, points: Point[], obstacles: Box[]): LabelCell {
  let longestIndex = 0;
  let longest = -1;
  for (let index = 0; index < points.length - 1; index += 1) {
    const length = Math.abs(points[index + 1].x - points[index].x) + Math.abs(points[index + 1].y - points[index].y);
    if (length > longest) {
      longest = length;
      longestIndex = index;
    }
  }
  const a = points[longestIndex];
  const b = points[longestIndex + 1];
  const width = Math.min(176, Math.max(48, text.length * 6.4 + 28));
  const height = 28;
  const horizontal = a.y === b.y;
  let cell: LabelCell = {
    routeId,
    text,
    x: (a.x + b.x) / 2 + (horizontal ? 0 : LABEL_GAP + width / 2),
    y: (a.y + b.y) / 2 + (horizontal ? -LABEL_GAP - height / 2 : 0),
    width,
    height,
  };
  if (obstacles.some((obstacle) => boxesIntersect(cell, obstacle))) {
    cell = {
      ...cell,
      x: (a.x + b.x) / 2 + (horizontal ? 0 : -LABEL_GAP - width / 2),
      y: (a.y + b.y) / 2 + (horizontal ? LABEL_GAP + height / 2 : 0),
    };
  }
  return cell;
}

export function computeEdgeRoutes(
  routes: FlowRoute[],
  pos: Record<string, Box>,
  regionObstacles: readonly Box[] = [],
): {
  routes: Map<string, RouteGeometry>;
  ports: PerimeterPort[];
  labels: Map<string, LabelCell>;
  diagnostics: GraphLayoutDiagnostic[];
} {
  const ports = routePorts(routes, pos);
  const portByRouteRole = new Map(ports.map((port) => [`${port.routeId}:${port.role}`, port]));
  const nodeObstacles = Object.values(pos).map((box) => inflate(box, ROUTE_CLEARANCE));
  const explicitRegionObstacles = regionObstacles.map((box) => ({
    box,
    inflated: inflate(box, ROUTE_CLEARANCE),
  }));
  const drafts: Array<{
    route: FlowRoute;
    sourcePort: PerimeterPort;
    targetPort: PerimeterPort;
    points: Point[];
    label?: LabelCell;
  }> = [];
  const routedPoints: Point[][] = [];
  const labels = new Map<string, LabelCell>();
  const diagnostics: GraphLayoutDiagnostic[] = [];

  routes.forEach((route, routeIndex) => {
    const sourcePort = portByRouteRole.get(`${route.id}:source`);
    const targetPort = portByRouteRole.get(`${route.id}:target`);
    if (!sourcePort || !targetPort) return;
    const obstacles = [
      ...nodeObstacles,
      ...explicitRegionObstacles
        .filter(
          ({ box }) =>
            !pointInsideBox(sourcePort, box) && !pointInsideBox(targetPort, box),
        )
        .map(({ inflated }) => inflated),
    ];
    const points = routePoints(
      sourcePort,
      targetPort,
      obstacles,
      routeIndex,
      routedPoints,
    );
    if (!points) {
      diagnostics.push({ code: 'unroutable-edge', message: `No obstacle-safe route exists for ${route.id}`, subjectId: route.id });
      return;
    }
    const labelText = route.gates.map((gate) => gate.label).join(' · ');
    const label = labelText.length > 0 ? labelCell(route.id, labelText, points, [...obstacles, ...labels.values()]) : undefined;
    if (label) labels.set(route.id, label);
    drafts.push({ route, sourcePort, targetPort, points, label });
    routedPoints.push(points);
  });

  const bridgesByRoute = crossingBridges(drafts.map((draft) => ({ id: draft.route.id, points: draft.points })));
  const geometry = new Map<string, RouteGeometry>();
  for (const draft of drafts) {
    const bridges = bridgesByRoute.get(draft.route.id) ?? [];
    const path = bridgedPath(draft.points, bridges);
    geometry.set(draft.route.id, {
      id: draft.route.id,
      hyperEdgeId: draft.route.hyperEdgeId,
      from: draft.route.from,
      to: draft.route.to,
      points: draft.points,
      sourcePort: draft.sourcePort,
      targetPort: draft.targetPort,
      path,
      hitPath: polylinePath(draft.points),
      hitWidth: HIT_WIDTH,
      bridges,
      label: draft.label,
      mid: midpoint(draft.points),
    });
  }
  return { routes: geometry, ports, labels, diagnostics };
}

function pointInsideBox(point: Point, box: Box): boolean {
  return (
    point.x >= box.x - box.width / 2 &&
    point.x <= box.x + box.width / 2 &&
    point.y >= box.y - box.height / 2 &&
    point.y <= box.y + box.height / 2
  );
}


function boundaryLabel(
  id: string,
  text: string,
  points: readonly Point[],
  port: PerimeterPort,
  entry: boolean,
): { label: LabelCell; straight: readonly [Point, Point] } {
  const outside = entry ? points.at(-2) : points[1];
  if (!outside) {
    throw new Error(`Boundary route ${id} has no outside straight`);
  }
  const width = Math.min(144, Math.max(96, text.length * 6.4 + 20));
  const height = 22;
  const horizontal = outside.y === port.y;
  const center = {
    x: (outside.x + port.x) / 2,
    y: (outside.y + port.y) / 2,
  };
  return {
    label: {
      routeId: id,
      text,
      x: center.x + (horizontal ? 0 : LABEL_GAP + width / 2),
      y: center.y + (horizontal ? -LABEL_GAP - height / 2 : 0),
      width,
      height,
    },
    straight: [outside, port],
  };
}

function buildLoopBoundaryRoutes(
  topology: FlowTopology,
  regions: readonly LoopRegionLayout[],
  routes: ReadonlyMap<string, RouteGeometry>,
): { routes: LoopBoundaryRouteLayout[]; diagnostics: GraphLayoutDiagnostic[] } {
  const regionById = new Map(regions.map((region) => [region.id, region]));
  const tasksByRegion = new Map<string, Set<string>>();
  const regionTasks = (regionId: string): Set<string> => {
    const cached = tasksByRegion.get(regionId);
    if (cached) return cached;
    const tasks = new Set<string>();
    tasksByRegion.set(regionId, tasks);
    const region = regionById.get(regionId);
    for (const member of region?.directMembers ?? []) {
      if (member.kind === 'task') tasks.add(member.id);
      else regionTasks(member.id).forEach((taskId) => tasks.add(taskId));
    }
    return tasks;
  };
  const geometriesByHyperEdge = new Map<string, RouteGeometry[]>();
  for (const geometry of routes.values()) {
    const geometries = geometriesByHyperEdge.get(geometry.hyperEdgeId) ?? [];
    geometries.push(geometry);
    geometriesByHyperEdge.set(geometry.hyperEdgeId, geometries);
  }
  geometriesByHyperEdge.forEach((geometries) =>
    geometries.sort((left, right) => left.id.localeCompare(right.id)));

  const boundaryRoutes: LoopBoundaryRouteLayout[] = [];
  const diagnostics: GraphLayoutDiagnostic[] = [];
  const laneMemberPort = (
    taskId: string,
    side: 'north' | 'south',
    fallback: PerimeterPort,
  ): PerimeterPort => {
    const owner = regions.find((candidate) =>
      candidate.memberPositions.has(`task:${taskId}`));
    const center = owner?.memberPositions.get(`task:${taskId}`);
    if (!center) return fallback;
    return {
      ...fallback,
      x: center.x,
      y: center.y + (side === 'north' ? -TASK_H / 2 : TASK_H / 2),
      side,
    };
  };
  const semanticBoundaryPoints = (
    from: PerimeterPort,
    to: PerimeterPort,
    owner: LoopRegionLayout,
  ): Point[] => {
    const minY = Math.min(from.y, to.y);
    const maxY = Math.max(from.y, to.y);
    const blockers = regions.filter((candidate) => {
      if (candidate.id === owner.id || candidate.parentId !== null) return false;
      const top = candidate.bounds.y - candidate.bounds.height / 2;
      const bottom = candidate.bounds.y + candidate.bounds.height / 2;
      return top < maxY && bottom > minY;
    });
    if (blockers.length > 0) {
      const gutter = Math.min(
        ...regions
          .filter((candidate) => candidate.parentId === null)
          .map((candidate) => candidate.bounds.x - candidate.bounds.width / 2),
      ) - ROUTE_CLEARANCE * 2;
      return compactPoints([
        from,
        { x: gutter, y: from.y },
        { x: gutter, y: to.y },
        to,
      ]);
    }
    if (Math.abs(from.x - to.x) < 0.01) return [from, to];
    const middleY = (from.y + to.y) / 2;
    return compactPoints([
      from,
      { x: from.x, y: middleY },
      { x: to.x, y: middleY },
      to,
    ]);
  };
  const addBoundary = (
    region: LoopRegionLayout,
    kind: LoopBoundaryRouteKind,
    id: string,
    fromTasks: ReadonlySet<string>,
    targetMember: LoopRegionMember,
    labelText: string,
    entryOrdinal?: number,
  ) => {
    const toTasks =
      targetMember.kind === 'task'
        ? new Set([targetMember.id])
        : regionTasks(targetMember.id);
    const edge = topology.flow.hyperEdges.find(
      (candidate) =>
        candidate.sources.some((source) => fromTasks.has(source)) &&
        candidate.targets.some((target) => toTasks.has(target)),
    );
    const candidates = edge ? geometriesByHyperEdge.get(edge.id) ?? [] : [];
    let matchedRoute: RouteGeometry | undefined;
    let visiblePoints: Point[] | undefined;
    let port: PerimeterPort | undefined;
    let fromMemberId: string | undefined;

    if (kind === 'entry') {
      matchedRoute = candidates.find(
        (route) => fromTasks.has(route.from) && toTasks.has(route.to),
      );
      if (matchedRoute) {
        port = laneMemberPort(matchedRoute.to, 'north', matchedRoute.targetPort);
        visiblePoints = semanticBoundaryPoints(
          matchedRoute.sourcePort,
          port,
          region,
        );
        fromMemberId = matchedRoute.from;
      }
    } else {
      const preferredSource = [...fromTasks].at(-1);
      const direct = candidates.find(
        (route) =>
          route.from === preferredSource &&
          toTasks.has(route.to),
      ) ?? candidates.find(
        (route) => fromTasks.has(route.from) && toTasks.has(route.to),
      );
      if (direct) {
        matchedRoute = direct;
        port = laneMemberPort(direct.from, 'south', direct.sourcePort);
        visiblePoints = semanticBoundaryPoints(port, direct.targetPort, region);
        fromMemberId = direct.from;
      } else {
        const sourceLeg = candidates.find(
          (route) => route.from === preferredSource && !toTasks.has(route.to),
        ) ?? candidates.find(
          (route) => fromTasks.has(route.from) && !toTasks.has(route.to),
        );
        const targetLeg = sourceLeg
          ? candidates.find(
              (route) => route.from === sourceLeg.to && toTasks.has(route.to),
            )
          : undefined;
        if (sourceLeg && targetLeg) {
          matchedRoute = targetLeg;
          port = laneMemberPort(sourceLeg.from, 'south', sourceLeg.sourcePort);
          visiblePoints = semanticBoundaryPoints(
            port,
            targetLeg.targetPort,
            region,
          );
          fromMemberId = sourceLeg.from;
        }
      }
    }

    if (!edge || !matchedRoute || !visiblePoints || !port || !fromMemberId) {
      diagnostics.push({
        code: 'unroutable-edge',
        message: `No real ${kind} boundary route exists for Loop ${region.name}`,
        subjectId: id,
      });
      return;
    }

    const label = boundaryLabel(id, labelText, visiblePoints, port, kind === 'entry');
    boundaryRoutes.push({
      id,
      regionId: region.id,
      regionName: region.name,
      kind,
      entryOrdinal,
      fromMemberId,
      toMemberId: targetMember.id,
      routeId: matchedRoute.id,
      hyperEdgeId: edge.id,
      endpointIds: [...new Set([...edge.sources, ...edge.targets])],
      port: {
        id: `${id}:port`,
        x: port.x,
        y: port.y,
        side: port.side,
      },
      crossingSide: port.side,
      label: label.label,
      path: polylinePath(visiblePoints),
      hitPath: polylinePath(visiblePoints),
      hitWidth: matchedRoute.hitWidth,
      labelStraight: label.straight,
    });
  };

  for (const region of regions) {
    for (const entry of region.entries) {
      addBoundary(
        region,
        'entry',
        `loop-boundary:${region.id}:entry:${entry.ordinal}`,
        new Set([entry.fromTaskId]),
        entry.to,
        `Entry ${entry.ordinal + 1}`,
        entry.ordinal,
      );
    }
    if (region.exitTo) {
      addBoundary(
        region,
        'succeeded',
        `loop-boundary:${region.id}:succeeded`,
        regionTasks(region.id),
        region.exitTo,
        'Succeeded',
      );
    }
    if (region.exhaustedTo) {
      addBoundary(
        region,
        'exhausted',
        `loop-boundary:${region.id}:exhausted`,
        regionTasks(region.id),
        region.exhaustedTo,
        'Exhausted',
      );
    }
  }
  return { routes: boundaryRoutes, diagnostics };
}

function placePredicateDecisions(
  topology: FlowTopology,
  pos: Record<string, Box>,
): { layouts: PredicateDecisionLayout[]; routes: FlowRoute[] } {
  const layouts: PredicateDecisionLayout[] = [];
  const routes: FlowRoute[] = [];
  const routeById = new Map(topology.routes.map((route) => [route.id, route]));

  for (const decision of topology.decisions) {
    const source = pos[decision.source];
    const markerBox = pos[decision.id];
    const targets = decision.arms.map((arm) => pos[arm.target]);
    if (!source || !markerBox || targets.some((target) => target == null)) continue;
    const marker = { x: markerBox.x, y: markerBox.y };

    const sourceRouteId = `${decision.id}:source`;
    routes.push({
      id: sourceRouteId,
      hyperEdgeId: decision.id,
      from: decision.source,
      to: decision.id,
      gates: [],
      isLoop: false,
      loopArc: false,
    });

    for (const arm of decision.arms) {
      const original = routeById.get(arm.edgeId);
      if (!original) continue;
      routes.push({
        ...original,
        from: decision.id,
        gates: original.gates.map((gate, index) => (
          index === 0 ? { ...gate, label: arm.label } : gate
        )),
      });
    }

    layouts.push({
      id: decision.id,
      source: decision.source,
      routingVar: decision.routingVar,
      alias: decision.alias,
      marker,
      sourceRouteId,
      arms: decision.arms,
    });
  }

  return { layouts, routes };
}

function fitBounds(
  pos: Record<string, Box>,
  routes: ReadonlyMap<string, RouteGeometry>,
  labels: ReadonlyMap<string, LabelCell>,
  rings: RingLayout[],
  regions: readonly LoopRegionLayout[],
): FitBounds {
  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  const includeBox = (box: Box) => {
    minX = Math.min(minX, box.x - box.width / 2);
    minY = Math.min(minY, box.y - box.height / 2);
    maxX = Math.max(maxX, box.x + box.width / 2);
    maxY = Math.max(maxY, box.y + box.height / 2);
  };
  Object.values(pos).forEach(includeBox);
  labels.forEach(includeBox);
  routes.forEach((route) => {
    route.points.forEach((point) => {
      minX = Math.min(minX, point.x - route.hitWidth / 2);
      minY = Math.min(minY, point.y - route.hitWidth / 2 - BRIDGE_RADIUS);
      maxX = Math.max(maxX, point.x + route.hitWidth / 2);
      maxY = Math.max(maxY, point.y + route.hitWidth / 2);
    });
  });
  rings.forEach((ring) => includeBox(ring.bounds));
  regions.forEach((region) => includeBox(region.hull));
  if (!Number.isFinite(minX)) return { minX: 0, minY: 0, maxX: 0, maxY: 0, width: 0, height: 0 };
  return { minX, minY, maxX, maxY, width: maxX - minX, height: maxY - minY };
}

export function computeGraphLayout(input: GraphLayoutInput): GraphLayout {
  const measuredWidth = Math.max(MIN_CARD_W + MARGIN * 2, Math.floor(input.measuredWidth || 900));
  const placed = placeTasks(input.topology, measuredWidth, input.cardFootprints);
  const pos = placed.pos;
  const explicitRegions = layoutExplicitLoopRegions({
    definitions: input.loopRegions,
    taskBoxes: pos,
    measuredWidth,
    activeMemberByLoop: input.activeMemberByLoop,
    taskOrder: placed.order,
  });
  explicitRegions.taskPositions.forEach((position, taskId) => {
    pos[taskId] = { ...pos[taskId], ...position };
  });
  const rings = explicitRegions.hasExplicitMetadata ? [] : placeRings(input.topology, pos);
  for (const ring of rings) {
    const doneEdge = input.topology.flow.hyperEdges.find((edge) => edge.id === ring.doneEdgeId);
    const target = doneEdge?.targets[0];
    if (!target || pos[target]) continue;
    pos[target] = {
      x: ring.bounds.x
        + ring.bounds.width / 2
        + GAP_X * 2
        + PREDICATE_DECISION_SIZE
        + ROUTE_CLEARANCE,
      y: ring.center.y,
      width: 1,
      height: 1,
    };
  }
  placeJunctions(input.topology, pos, input.junctionFootprints);
  for (const ring of rings) {
    const doneJunction = pos[`junction:${ring.doneEdgeId}`];
    if (!doneJunction) continue;
    pos[`junction:${ring.doneEdgeId}`] = {
      x: ring.bounds.x + ring.bounds.width / 2 + GAP_X + PREDICATE_DECISION_SIZE / 2,
      y: ring.center.y,
      width: PREDICATE_DECISION_SIZE,
      height: PREDICATE_DECISION_SIZE,
    };
  }

  const predicate = placePredicateDecisions(input.topology, pos);
  const predicateArmIds = new Set(
    predicate.layouts.flatMap((decision) => decision.arms.map((arm) => arm.edgeId)),
  );
  const ringStepIds = new Set(rings.flatMap((ring) => ring.edgeIds));
  const routable = input.topology.routes.filter(
    (route) => !ringStepIds.has(route.id) && !predicateArmIds.has(route.id),
  );
  const routed = computeEdgeRoutes(
    [...routable, ...predicate.routes],
    pos,
    explicitRegions.regions.map((region) => region.hull),
  );
  const boundary = buildLoopBoundaryRoutes(
    input.topology,
    explicitRegions.regions,
    routed.routes,
  );
  for (const route of boundary.routes) routed.labels.set(route.id, route.label);

  const internalSeg = new Map<string, Seg>();
  for (const chain of input.topology.chains) {
    const straightWidth = chain.members.reduce(
      (sum, id) => sum + (pos[id]?.width ?? TASK_W),
      0,
    ) + Math.max(0, chain.members.length - 1) * GAP_X + MARGIN * 2;
    if (straightWidth <= measuredWidth) continue;
    for (let index = 0; index < chain.members.length - 1; index += 1) {
      const route = input.topology.routes.find(
        (candidate) =>
          candidate.from === chain.members[index] &&
          candidate.to === chain.members[index + 1],
      );
      const geometry = route ? routed.routes.get(route.id) : undefined;
      if (!route || !geometry) continue;
      const a = pos[chain.members[index]];
      const b = pos[chain.members[index + 1]];
      const kind: SerpKind = a.y === b.y
        ? b.x >= a.x ? 'h-lr' : 'h-rl'
        : b.x >= a.x ? 'turn-r' : 'turn-l';
      geometry.serpKind = kind;
      internalSeg.set(route.id, geometry);
    }
  }
  rings.forEach((ring) =>
    ring.edgeIds.forEach((id) => internalSeg.set(id, { path: '', mid: ring.center })),
  );

  const bounds = fitBounds(pos, routed.routes, routed.labels, rings, explicitRegions.regions);
  const width = Math.max(MIN_CARD_W + MARGIN * 2, measuredWidth, Math.ceil(bounds.maxX + MARGIN));
  const height = Math.max(120, Math.ceil(bounds.maxY + MARGIN));
  const cards = new Map(
    input.topology.flow.hyperNodes
      .map((node) => [node.id, pos[node.id]] as const)
      .filter((entry): entry is readonly [string, Box] => entry[1] != null),
  );
  const junctions: JunctionGeometry[] = input.topology.junctions
    .map((junction) => {
      const box = pos[junction.id];
      if (!box) return null;
      return {
        ...box,
        id: junction.id,
        hyperEdgeId: junction.hyperEdgeId,
        ports: routed.ports.filter((port) => port.nodeId === junction.id),
      };
    })
    .filter((junction): junction is JunctionGeometry => junction != null);
  const edgeRoutes = new Map<string, Seg>();
  routed.routes.forEach((route, id) => edgeRoutes.set(id, route));

  return {
    pos,
    cards,
    ports: routed.ports,
    junctions,
    routes: routed.routes,
    labels: routed.labels,
    fitBounds: bounds,
    diagnostics: [
      ...input.topology.flow.diagnostics,
      ...input.topology.projectionDiagnostics,
      ...placed.diagnostics,
      ...routed.diagnostics,
      ...explicitRegions.diagnostics,
      ...boundary.diagnostics,
    ],
    width,
    height,
    rings,
    regions: explicitRegions.regions,
    boundaryRoutes: boundary.routes,
    predicateDecisions: predicate.layouts,
    internalSeg,
    ringStepIds,
    edgeRoutes,
    arcLanes: new Map(),
  };
}
