import { describe, expect, it } from 'vitest';
import {
  computeEdgeRoutes,
  computeGraphLayout,
  type Box,
  type GraphLayout,
  type Point,
} from './graphLayout';
import type { FlowRoute } from './flowModel';
import { buildHyperGraphModel } from './hyperGraph';

const taskMember = (id: string) => ({ member: { TaskId: id } });

const tasks = ['entry-a', 'entry-b', 'loop-a', 'loop-b', 'success', 'exhausted'];
const regions = [
  {
    loop_id: 'review-loop',
    name: 'review-loop',
    parent_loop_id: null,
    members: [taskMember('loop-a'), taskMember('loop-b')],
    entries: [
      { ordinal: 0, from_task_id: 'entry-a', to: taskMember('loop-a') },
      { ordinal: 1, from_task_id: 'entry-b', to: taskMember('loop-b') },
    ],
    exit_to: taskMember('success'),
    exhausted_to: taskMember('exhausted'),
  },
];
const edges = [
  { id: 'entry-a-route', sources: ['entry-a'], targets: ['loop-a'] },
  { id: 'entry-b-route', sources: ['entry-b'], targets: ['loop-b'] },
  { id: 'success-route', sources: ['loop-a'], targets: ['success'] },
  { id: 'exhausted-route', sources: ['loop-b'], targets: ['exhausted'] },
];

function definition(taskIds = tasks, graphEdges = edges) {
  return {
    tasks: taskIds.map((id) => ({
      id,
      name: id,
      nix_expression_path: `fixture#${id}`,
    })),
    loop_regions: regions,
    task_graph: {
      edges: Object.fromEntries(
        graphEdges.map((edge) => [edge.id, { ...edge, gates: [] }]),
      ),
    },
  };
}

function layout(activeMember?: string): GraphLayout {
  const workflow = definition();
  const topology = buildHyperGraphModel(workflow).topology;
  return computeGraphLayout({
    topology,
    measuredWidth: 960,
    loopRegions: workflow.loop_regions,
    activeMemberByLoop: activeMember
      ? new Map([['review-loop', activeMember]])
      : undefined,
  });
}

function intersectsInterior(from: Point, to: Point, box: Box): boolean {
  const left = box.x - box.width / 2;
  const right = box.x + box.width / 2;
  const top = box.y - box.height / 2;
  const bottom = box.y + box.height / 2;
  if (from.y === to.y) {
    return (
      from.y > top &&
      from.y < bottom &&
      Math.max(from.x, to.x) > left &&
      Math.min(from.x, to.x) < right
    );
  }
  return (
    from.x > left &&
    from.x < right &&
    Math.max(from.y, to.y) > top &&
    Math.min(from.y, to.y) < bottom
  );
}

function stableBoundaryGeometry(result: GraphLayout) {
  return result.boundaryRoutes.map((boundary) => ({
    id: boundary.id,
    routeId: boundary.routeId,
    port: boundary.port,
    label: boundary.label,
    labelStraight: boundary.labelStraight,
  }));
}

describe('loop-boundary-routes', () => {
  it('keeps every declaration on one stable, labelled, obstacle-safe cardinal route', () => {
    const first = layout('loop-a');
    const alternate = layout('loop-b');
    const repeated = layout('loop-a');

    expect(first.diagnostics).toEqual([]);
    expect(first.boundaryRoutes.map((boundary) => boundary.id)).toEqual([
      'loop-boundary:review-loop:entry:0',
      'loop-boundary:review-loop:entry:1',
      'loop-boundary:review-loop:succeeded',
      'loop-boundary:review-loop:exhausted',
    ]);
    expect(stableBoundaryGeometry(alternate)).toEqual(stableBoundaryGeometry(first));
    expect(stableBoundaryGeometry(repeated)).toEqual(stableBoundaryGeometry(first));

    const hull = first.regions[0].hull;
    const left = hull.x - hull.width / 2;
    const right = hull.x + hull.width / 2;
    const top = hull.y - hull.height / 2;
    const bottom = hull.y + hull.height / 2;
    const entryTouchdowns = new Set<string>();

    for (const boundary of first.boundaryRoutes) {
      const route = first.routes.get(boundary.routeId);
      expect(route).toBeDefined();
      expect(first.labels.get(boundary.id)).toEqual(boundary.label);
      expect(boundary.label.text).toBe(
        boundary.kind === 'entry'
          ? `Entry ${(boundary.entryOrdinal ?? 0) + 1}`
          : boundary.kind === 'succeeded'
            ? 'Succeeded'
            : 'Exhausted',
      );
      expect(
        boundary.port.x === left ||
          boundary.port.x === right ||
          boundary.port.y === top ||
          boundary.port.y === bottom,
      ).toBe(true);

      const [straightFrom, straightTo] = boundary.labelStraight;
      expect(
        straightFrom.x === straightTo.x || straightFrom.y === straightTo.y,
      ).toBe(true);
      expect(
        Math.abs(straightFrom.x - straightTo.x) +
          Math.abs(straightFrom.y - straightTo.y),
      ).toBeGreaterThan(0);

      for (let index = 0; index < route!.points.length - 1; index += 1) {
        const from = route!.points[index];
        const to = route!.points[index + 1];
        expect(from.x === to.x || from.y === to.y).toBe(true);
        for (const card of first.cards.values()) {
          expect(intersectsInterior(from, to, card)).toBe(false);
        }
      }

      if (boundary.kind === 'entry') {
        entryTouchdowns.add(`${boundary.port.x}:${boundary.port.y}`);
      }
    }

    expect(new Set(first.boundaryRoutes.map((boundary) => boundary.routeId)).size).toBe(4);
    expect(entryTouchdowns.size).toBe(2);
  });

  it('keeps unrelated routes outside inflated Loop region obstacles', () => {
    const route: FlowRoute = {
      id: 'outside-route',
      hyperEdgeId: 'outside-route',
      from: 'left',
      to: 'right',
      gates: [],
      isLoop: false,
      loopArc: false,
    };
    const obstacle = { x: 300, y: 100, width: 180, height: 120 };
    const routed = computeEdgeRoutes(
      [route],
      {
        left: { x: 80, y: 100, width: 160, height: 54 },
        right: { x: 520, y: 100, width: 160, height: 54 },
      },
      [obstacle],
    ).routes.get(route.id)!;

    expect(routed.points.some((point) => point.y !== 100)).toBe(true);
    for (let index = 0; index < routed.points.length - 1; index += 1) {
      expect(
        intersectsInterior(routed.points[index], routed.points[index + 1], obstacle),
      ).toBe(false);
    }
  });

  it('renders deterministic bridges on horizontal tracks while the crossing track stays gapped below', () => {
    const bridgeTasks = ['A', 'B', 'C', 'D', 'E', 'F'];
    const bridgeEdges = [
      { id: 'e0', sources: ['A'], targets: ['B'] },
      { id: 'e1', sources: ['A'], targets: ['C'] },
      { id: 'e2', sources: ['A'], targets: ['D'] },
      { id: 'e3', sources: ['A'], targets: ['E'] },
    ];
    const workflow = definition(bridgeTasks, bridgeEdges);
    const result = computeGraphLayout({
      topology: buildHyperGraphModel({ ...workflow, loop_regions: [] }).topology,
      measuredWidth: 700,
    });
    const bridged = [...result.routes.values()].find((route) => route.bridges.length > 0);

    expect(bridged).toBeDefined();
    expect(bridged!.path).toContain(' Q ');
    expect(bridged!.hitPath).not.toContain(' Q ');
    for (const bridge of bridged!.bridges) {
      expect(
        [...result.routes.values()].some(
          (route) =>
            route.id !== bridged!.id &&
            route.points.some((from, index) => {
              const to = route.points[index + 1];
              return (
                to != null &&
                from.x === to.x &&
                from.x === bridge.x &&
                bridge.y > Math.min(from.y, to.y) &&
                bridge.y < Math.max(from.y, to.y)
              );
            }),
        ),
      ).toBe(true);
    }
  });
});
