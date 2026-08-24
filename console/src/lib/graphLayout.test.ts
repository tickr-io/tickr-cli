import { describe, expect, it } from 'vitest';
import { buildHyperGraphModel } from './hyperGraph';
import { buildInstanceGraphModel } from './instanceGraph';
import type { InstanceSnapshot } from '@/api/client';
import {
  computeGraphLayout,
  type Box,
  type CardFootprint,
  type GraphLayout,
  type Point,
} from './graphLayout';

type EdgeFixture = {
  id: string;
  sources: string[];
  targets: string[];
  gates?: unknown[];
  kind?: string;
};

function definition(taskIds: string[], edges: EdgeFixture[]) {
  return {
    tasks: taskIds.map((id) => ({ id, name: id, nix_expression_path: `fixture#${id}` })),
    task_graph: {
      edges: Object.fromEntries(edges.map((edge) => [edge.id, { gates: [], ...edge }])),
    },
  };
}

function layout(
  taskIds: string[],
  edges: EdgeFixture[],
  measuredWidth = 900,
  cardFootprints?: ReadonlyMap<string, CardFootprint>,
): GraphLayout {
  const model = buildHyperGraphModel(definition(taskIds, edges));
  return computeGraphLayout({ topology: model.topology, measuredWidth, cardFootprints });
}

function intersectsInterior(a: Point, b: Point, box: Box): boolean {
  const left = box.x - box.width / 2;
  const right = box.x + box.width / 2;
  const top = box.y - box.height / 2;
  const bottom = box.y + box.height / 2;
  if (a.y === b.y) {
    return a.y > top && a.y < bottom && Math.max(a.x, b.x) > left && Math.min(a.x, b.x) < right;
  }
  return a.x > left && a.x < right && Math.max(a.y, b.y) > top && Math.min(a.y, b.y) < bottom;
}

function stableGeometry(result: GraphLayout) {
  return {
    pos: result.pos,
    routes: [...result.routes].map(([id, route]) => ({
      id,
      points: route.points,
      bridges: route.bridges,
      label: route.label,
    })),
    ports: result.ports,
    fitBounds: result.fitBounds,
  };
}

describe('computeGraphLayout ordinary topology', () => {
  const cases: Array<{
    name: string;
    tasks: string[];
    edges: EdgeFixture[];
    expectedRouteCount: number;
    expectedJunctionCount: number;
  }> = [
    {
      name: 'sequence',
      tasks: ['A', 'B', 'C', 'D'],
      edges: [
        { id: 'ab', sources: ['A'], targets: ['B'] },
        { id: 'bc', sources: ['B'], targets: ['C'] },
        { id: 'cd', sources: ['C'], targets: ['D'] },
      ],
      expectedRouteCount: 3,
      expectedJunctionCount: 0,
    },
    {
      name: 'fan-out',
      tasks: ['A', 'B', 'C'],
      edges: [
        { id: 'ab', sources: ['A'], targets: ['B'] },
        { id: 'ac', sources: ['A'], targets: ['C'] },
      ],
      expectedRouteCount: 2,
      expectedJunctionCount: 0,
    },
    {
      name: 'fan-in',
      tasks: ['A', 'B', 'C'],
      edges: [
        { id: 'ac', sources: ['A'], targets: ['C'] },
        { id: 'bc', sources: ['B'], targets: ['C'] },
      ],
      expectedRouteCount: 2,
      expectedJunctionCount: 0,
    },
    {
      name: 'many-to-many HyperEdge',
      tasks: ['A', 'B', 'C', 'D'],
      edges: [{ id: 'many', sources: ['A', 'B'], targets: ['C', 'D'] }],
      expectedRouteCount: 4,
      expectedJunctionCount: 1,
    },
    {
      name: 'disconnected components',
      tasks: ['A', 'B', 'C', 'D'],
      edges: [
        { id: 'ab', sources: ['A'], targets: ['B'] },
        { id: 'cd', sources: ['C'], targets: ['D'] },
      ],
      expectedRouteCount: 2,
      expectedJunctionCount: 0,
    },
  ];

  for (const fixture of cases) {
    it(`lays out ${fixture.name} deterministically with explicit geometry`, () => {
      const first = layout(fixture.tasks, fixture.edges);
      const second = layout(fixture.tasks, fixture.edges);
      expect(first.cards.size).toBe(fixture.tasks.length);
      expect(first.routes.size).toBe(fixture.expectedRouteCount);
      expect(first.junctions).toHaveLength(fixture.expectedJunctionCount);
      expect(first.ports).toHaveLength(fixture.expectedRouteCount * 2);
      expect(stableGeometry(first)).toEqual(stableGeometry(second));
      expect(first.diagnostics).toEqual([]);
    });
  }

  it('assigns ordinary fan-out and fan-in distinct Task ports without junctions', () => {
    const fanOut = layout(
      ['A', 'B', 'C'],
      [
        { id: 'ab', sources: ['A'], targets: ['B'] },
        { id: 'ac', sources: ['A'], targets: ['C'] },
      ],
    );
    const sourcePorts = fanOut.ports.filter((port) => port.nodeId === 'A');
    expect(sourcePorts).toHaveLength(2);
    expect(new Set(sourcePorts.map((port) => `${port.x}:${port.y}`)).size).toBe(2);
    expect(fanOut.junctions).toHaveLength(0);

    const fanIn = layout(
      ['A', 'B', 'C'],
      [
        { id: 'ac', sources: ['A'], targets: ['C'] },
        { id: 'bc', sources: ['B'], targets: ['C'] },
      ],
    );
    const targetPorts = fanIn.ports.filter((port) => port.nodeId === 'C');
    expect(targetPorts).toHaveLength(2);
    expect(new Set(targetPorts.map((port) => `${port.x}:${port.y}`)).size).toBe(2);
    expect(fanIn.junctions).toHaveLength(0);
  });

  it('folds a sequence only when its readable straight footprint exceeds measured width', () => {
    const tasks = ['A', 'B', 'C', 'D', 'E', 'F'];
    const edges = tasks.slice(0, -1).map((source, index) => ({
      id: `e${index}`,
      sources: [source],
      targets: [tasks[index + 1]],
    }));
    const wide = layout(tasks, edges, 1_440);
    const narrow = layout(tasks, edges, 620);
    expect(wide.internalSeg.size).toBe(0);
    expect(new Set(Object.values(wide.pos).map((box) => box.y)).size).toBe(1);
    expect(narrow.internalSeg.size).toBe(5);
    expect(new Set(Object.values(narrow.pos).map((box) => box.y)).size).toBeGreaterThan(1);
    expect(narrow.width).toBe(620);
  });

  it('honours mixed measured card footprints and readable floors', () => {
    const footprints = new Map<string, CardFootprint>([
      ['A', { width: 240, height: 90 }],
      ['B', { width: 120, height: 32 }],
      ['C', { width: 190, height: 72 }],
    ]);
    const result = layout(
      ['A', 'B', 'C'],
      [
        { id: 'ab', sources: ['A'], targets: ['B'] },
        { id: 'bc', sources: ['B'], targets: ['C'] },
      ],
      760,
      footprints,
    );
    expect(result.cards.get('A')).toEqual(expect.objectContaining({ width: 240, height: 90 }));
    expect(result.cards.get('B')).toEqual(expect.objectContaining({ width: 160, height: 54 }));
    expect(result.cards.get('C')).toEqual(expect.objectContaining({ width: 190, height: 72 }));
  });

  it('keeps visible and transparent routes out of unrelated card interiors', () => {
    const result = layout(
      ['A', 'B', 'C', 'D', 'E'],
      [
        { id: 'ae', sources: ['A'], targets: ['E'] },
        { id: 'bd', sources: ['B'], targets: ['D'] },
        { id: 'ac', sources: ['A'], targets: ['C'] },
      ],
      700,
    );
    for (const route of result.routes.values()) {
      expect(route.hitWidth).toBeGreaterThan(1.5);
      for (let index = 0; index < route.points.length - 1; index += 1) {
        for (const card of result.cards.values()) {
          expect(intersectsInterior(route.points[index], route.points[index + 1], card)).toBe(false);
        }
      }
    }
  });

  it('assigns bridges to horizontal segments while vertical segments stay straight', () => {
    const result = layout(
      ['A', 'B', 'C', 'D', 'E', 'F'],
      [
        { id: 'e0', sources: ['A'], targets: ['B'] },
        { id: 'e1', sources: ['A'], targets: ['C'] },
        { id: 'e2', sources: ['A'], targets: ['D'] },
        { id: 'e3', sources: ['A'], targets: ['E'] },
      ],
      700,
    );
    const bridged = [...result.routes.values()].find((route) => route.bridges.length > 0);
    expect(bridged).toBeDefined();
    expect(bridged!.path).toContain(' Q ');
    for (const bridge of bridged!.bridges) {
      expect(bridged!.points.some((point, index) => {
        const next = bridged!.points[index + 1];
        return next != null && point.y === next.y && bridge.y === point.y;
      })).toBe(true);
    }
  });

  it('reserves gate labels and includes every visible and selectable fact in fit bounds', () => {
    const result = layout(
      ['A', 'B'],
      [{
        id: 'gated',
        sources: ['A'],
        targets: ['B'],
        gates: [{ SignalReceived: { signal_name: 'orders-ready' } }],
      }],
      540,
    );
    const route = result.routes.get('gated')!;
    const label = result.labels.get('gated')!;
    expect(route.label).toEqual(label);
    expect(route.hitPath).toMatch(/^M /);
    expect(result.fitBounds.minX).toBeLessThanOrEqual(label.x - label.width / 2);
    expect(result.fitBounds.maxX).toBeGreaterThanOrEqual(label.x + label.width / 2);
    expect(result.fitBounds.minY).toBeLessThanOrEqual(label.y - label.height / 2);
    expect(result.fitBounds.maxY).toBeGreaterThanOrEqual(label.y + label.height / 2);
  });

  it('returns typed diagnostics for malformed references without guessed geometry', () => {
    const model = buildHyperGraphModel(definition(
      ['known'],
      [{ id: 'broken', sources: ['known'], targets: ['missing'] }],
    ));
    const result = computeGraphLayout({ topology: model.topology, measuredWidth: 480 });
    expect(result.diagnostics).toContainEqual(expect.objectContaining({
      code: 'missing-reference',
      subjectId: 'broken',
    }));
    expect(result.cards.has('missing')).toBe(false);
    expect(result.routes.has('broken')).toBe(false);
  });
  it('produces identical static and live structural geometry at equal inputs', () => {
    const workflow = definition(
      ['A', 'B', 'C'],
      [{
        id: 'shared-edge',
        sources: ['A'],
        targets: ['B', 'C'],
        gates: [{ SignalReceived: { signal_name: 'ready' } }],
      }],
    );
    const snapshot = {
      id: 'instance',
      name: 'instance',
      state: 'InProgress',
      storage: 'live',
      completed_tasks: 1,
      total_tasks: 3,
      tags: {},
      routing_variables: {},
      transitions: [],
      task_instances: [
        {
          id: 'run-a',
          task_id: 'A',
          state: 'Completed',
          attempt: 1,
          transitions: [],
        },
      ],
      tasks: workflow.tasks.map((task) => ({
        ...task,
        inputs: [],
        emits: [],
        routing_vars: [],
      })),
      graph: {
        start: 'start',
        end: 'end',
        nodes: workflow.tasks.map((task) => ({
          id: task.id,
          code: task.id,
          kind: 'task',
          ground: 'pending',
          grounded_at: null,
        })),
        edges: [{
          id: 'shared-edge',
          code: 'EDGE',
          kind: 'ordinary',
          sources: ['A'],
          targets: ['B', 'C'],
          gates: [{
            kind: 'signal',
            state: 'Satisfied',
            signal_name: 'ready',
            captures: [],
            transitions: [],
          }],
        }],
      },
      trigger_provenance: {},
    } as unknown as InstanceSnapshot;
    const staticModel = buildHyperGraphModel(workflow);
    const liveModel = buildInstanceGraphModel(snapshot);
    const staticLayout = computeGraphLayout({ topology: staticModel.topology, measuredWidth: 720 });
    const liveLayout = computeGraphLayout({ topology: liveModel.topology, measuredWidth: 720 });
    expect(stableGeometry(liveLayout)).toEqual(stableGeometry(staticLayout));

    snapshot.task_instances[0].state = 'Failed';
    const changedStateLayout = computeGraphLayout({
      topology: buildInstanceGraphModel(snapshot).topology,
      measuredWidth: 720,
    });
    expect(stableGeometry(changedStateLayout)).toEqual(stableGeometry(staticLayout));
  });


  it('routes qualifying predicate decisions through one rhombus with real arm identities', () => {
    const workflow = definition(
      ['route', 'west', 'east'],
      [
        {
          id: 'to-west',
          sources: ['route'],
          targets: ['west'],
          gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'west' } } }],
        },
        {
          id: 'to-east',
          sources: ['route'],
          targets: ['east'],
          gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'east' } } }],
        },
      ],
    );
    Object.assign(workflow.tasks[0], { routing_vars: ['region'] });
    const model = buildHyperGraphModel(workflow);
    const result = computeGraphLayout({ topology: model.topology, measuredWidth: 720 });
    const [decision] = result.predicateDecisions;

    expect(decision).toEqual(expect.objectContaining({
      id: 'decision:route:region',
      alias: 'R1',
      sourceRouteId: 'decision:route:region:source',
    }));
    expect(decision.arms.map((arm) => arm.edgeId)).toEqual(['to-west', 'to-east']);
    expect(result.pos[decision.id]).toEqual(expect.objectContaining({
      x: decision.marker.x,
      y: decision.marker.y,
    }));

    const sourceRoute = result.routes.get(decision.sourceRouteId)!;
    expect(sourceRoute.from).toBe('route');
    expect(sourceRoute.to).toBe(decision.id);
    for (const arm of decision.arms) {
      const route = result.routes.get(arm.edgeId)!;
      expect(route.hyperEdgeId).toBe(arm.edgeId);
      expect(route.from).toBe(decision.id);
      expect(route.to).toBe(arm.target);
      expect(route.label).toEqual(expect.objectContaining({ text: arm.label }));
      expect(route.hitPath).toMatch(/^M /);
      for (let index = 0; index < route.points.length - 1; index += 1) {
        const from = route.points[index];
        const to = route.points[index + 1];
        expect(from.x === to.x || from.y === to.y).toBe(true);
      }
    }
  });
});

describe('computeGraphLayout legacy Loop lanes', () => {
  const loopGate = (value: 'continue' | 'done') => ({
    PredicateHolds: {
      routing_var: 'loop_control',
      op: 'Eq',
      value: { String: value },
      state: 'Idle',
      transitions: [],
    },
  });

  function legacyLoopDefinition(participantCount: number) {
    const members = Array.from({ length: participantCount }, (_, index) => `task-${index}`);
    const edges = Object.fromEntries([
      ...(participantCount > 1
        ? [['entry', { id: 'entry', sources: ['start-node'], targets: [members[0]], gates: [] }]]
        : []),
      ...members.map((member, index) => [
        `continue-${index}`,
        {
          id: `continue-${index}`,
          sources: [member],
          targets: [members[(index + 1) % members.length]],
          gates: [loopGate('continue')],
          kind: 'Loop',
        },
      ]),
      [
        'done',
        {
          id: 'done',
          sources: members,
          targets: ['end-node'],
          gates: [loopGate('done')],
          kind: 'Data',
        },
      ],
    ]);
    return {
      members,
      definition: {
        tasks: members.map((id, index) => ({
          id,
          name: id,
          nix_expression_path: `fixture#${id}`,
          routing_vars: index === 0 ? ['loop_control'] : [],
        })),
        task_graph: { start: 'start-node', end: 'end-node', edges },
      },
    };
  }

  const cases = [
    [1, 'self-loop'],
    [2, 'italic-ellipse'],
    [3, 'triangle'],
    [4, 'circle'],
    [5, 'horizontal-ellipse'],
    [8, 'horizontal-ellipse'],
    [9, 'serpentine'],
    [17, 'serpentine'],
  ] as const;

  it.each(cases)(
    'keeps the %i-participant %s silhouette stable at wide and narrow widths',
    (participantCount, silhouette) => {
      const fixture = legacyLoopDefinition(participantCount);
      const footprints = new Map(fixture.members.map((member, index) => [
        member,
        {
          width: index % 2 === 0 ? 178 : 232,
          height: index % 3 === 0 ? 54 : 70,
        },
      ]));
      const model = buildHyperGraphModel(fixture.definition);
      const narrow = computeGraphLayout({
        topology: model.topology,
        measuredWidth: 390,
        cardFootprints: footprints,
      });
      const wide = computeGraphLayout({
        topology: model.topology,
        measuredWidth: 1440,
        cardFootprints: footprints,
      });
      const narrowRing = narrow.rings[0];
      const wideRing = wide.rings[0];
      const relativePositions = (result: GraphLayout) => {
        const ring = result.rings[0];
        return ring.members.map((member) => ({
          x: result.pos[member].x - ring.center.x,
          y: result.pos[member].y - ring.center.y,
        }));
      };

      expect(narrowRing.silhouette).toBe(silhouette);
      expect(wideRing.silhouette).toBe(silhouette);
      expect(narrowRing.members).toEqual(fixture.members);
      relativePositions(narrow).forEach((point, index) => {
        expect(point.x).toBeCloseTo(relativePositions(wide)[index].x, 8);
        expect(point.y).toBeCloseTo(relativePositions(wide)[index].y, 8);
      });
      expect(narrowRing.segments.map((segment) => segment.edgeId))
        .toEqual(wideRing.segments.map((segment) => segment.edgeId));
    },
  );

  it('interrupts mixed-footprint lane and hit geometry at participant ports', () => {
    const fixture = legacyLoopDefinition(8);
    const footprints = new Map(fixture.members.map((member, index) => [
      member,
      { width: 168 + index * 13, height: 54 + index % 3 * 11 },
    ]));
    const model = buildHyperGraphModel(fixture.definition);
    const result = computeGraphLayout({
      topology: model.topology,
      measuredWidth: 768,
      cardFootprints: footprints,
    });
    const ring = result.rings[0];
    const pointAt = (path: string, fromStart: boolean): Point => {
      const values = [...path.matchAll(/-?\d+(?:\.\d+)?/g)].map((match) => Number(match[0]));
      const index = fromStart ? 0 : values.length - 2;
      return { x: values[index], y: values[index + 1] };
    };
    const onPerimeter = (point: Point, box: Box): boolean => {
      const dx = Math.abs(point.x - box.x);
      const dy = Math.abs(point.y - box.y);
      return (
        Math.abs(dx - box.width / 2) < 0.001 && dy <= box.height / 2 + 0.001
      ) || (
        Math.abs(dy - box.height / 2) < 0.001 && dx <= box.width / 2 + 0.001
      );
    };

    ring.segments.forEach((segment, index) => {
      const source = result.pos[ring.members[index]];
      const target = result.pos[ring.members[(index + 1) % ring.members.length]];
      expect(onPerimeter(pointAt(segment.path, true), source)).toBe(true);
      expect(onPerimeter(pointAt(segment.path, false), target)).toBe(true);
    });
    expect(ring.hitPath).toBe(ring.path);
    for (const member of ring.members) {
      const box = result.pos[member];
      expect(
        Math.abs(ring.controlPoint.x - box.x) < box.width / 2
        && Math.abs(ring.controlPoint.y - box.y) < box.height / 2,
      ).toBe(false);
    }
  });

  it('reserves the real done predicate to the right and invents no fail route', () => {
    const fixture = legacyLoopDefinition(4);
    const model = buildHyperGraphModel(fixture.definition);
    const result = computeGraphLayout({ topology: model.topology, measuredWidth: 900 });
    const ring = result.rings[0];
    const done = result.pos['junction:done'];

    expect(done.x - done.width / 2).toBeGreaterThan(ring.bounds.x + ring.bounds.width / 2);
    expect(result.routes.has('done:j->end-node')).toBe(true);
    expect([...result.routes.keys()].some((id) => id.toLowerCase().includes('fail'))).toBe(false);
    expect(result.fitBounds.maxX).toBeGreaterThan(done.x);
  });
});
