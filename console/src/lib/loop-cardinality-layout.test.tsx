import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { TaskGraphTab } from '@/components/TaskGraphTab';
import { InstanceGraphTab } from '@/components/InstanceGraphTab';
import type { InstanceSnapshot, LoopHistory } from '@/api/client';
import type { LoopActivationSelection } from './loopActivation';
import { MemoryRouter } from 'react-router-dom';
import { computeGraphLayout, type Box, type GraphLayout, type Point } from './graphLayout';
import { buildHyperGraphModel } from './hyperGraph';

interface RegionFixture {
  loop_id: string;
  name: string;
  parent_loop_id?: string | null;
  members: Array<{ member: { TaskId: string } | { ChildLoopId: string } }>;
}

interface EdgeFixture {
  id: string;
  sources: string[];
  targets: string[];
  kind?: string;
}

const taskMember = (id: string) => ({ member: { TaskId: id } });
const childMember = (id: string) => ({ member: { ChildLoopId: id } });

function workflowDefinition(taskIds: string[], regions: RegionFixture[], edges: EdgeFixture[] = []) {
  return {
    tasks: taskIds.map((id) => ({ id, name: id, nix_expression_path: `fixture#${id}` })),
    loop_regions: regions,
    task_graph: {
      edges: Object.fromEntries(
        edges.map((edge) => [edge.id, { ...edge, gates: [] }]),
      ),
    },
  };
}

function layoutDefinition(
  taskIds: string[],
  regions: RegionFixture[],
  options: {
    edges?: EdgeFixture[];
    activeMemberByLoop?: ReadonlyMap<string, string>;
    measuredWidth?: number;
  } = {},
): GraphLayout {
  const definition = workflowDefinition(taskIds, regions, options.edges);
  const model = buildHyperGraphModel(definition);
  return computeGraphLayout({
    topology: model.topology,
    measuredWidth: options.measuredWidth ?? 960,
    loopRegions: definition.loop_regions,
    activeMemberByLoop: options.activeMemberByLoop,
  });
}

function contains(outer: Box, inner: Box): boolean {
  return (
    inner.x - inner.width / 2 >= outer.x - outer.width / 2 &&
    inner.x + inner.width / 2 <= outer.x + outer.width / 2 &&
    inner.y - inner.height / 2 >= outer.y - outer.height / 2 &&
    inner.y + inner.height / 2 <= outer.y + outer.height / 2
  );
}

function overlaps(left: Box, right: Box): boolean {
  return (
    Math.abs(left.x - right.x) < (left.width + right.width) / 2 &&
    Math.abs(left.y - right.y) < (left.height + right.height) / 2
  );
}

function segmentIntersectsInterior(a: Point, b: Point, box: Box): boolean {
  const left = box.x - box.width / 2;
  const right = box.x + box.width / 2;
  const top = box.y - box.height / 2;
  const bottom = box.y + box.height / 2;
  if (a.y === b.y) {
    return a.y > top && a.y < bottom && Math.max(a.x, b.x) > left && Math.min(a.x, b.x) < right;
  }
  if (a.x !== b.x) return true;
  return a.x > left && a.x < right && Math.max(a.y, b.y) > top && Math.min(a.y, b.y) < bottom;
}

function comparableGeometry(layout: GraphLayout) {
  return layout.regions.map((region) => ({
    id: region.id,
    silhouette: region.silhouette,
    hull: region.hull,
    bounds: region.bounds,
    memberPositions: [...region.memberPositions],
    segments: region.segments,
  }));
}

describe('loop-cardinality-layout', () => {
  it.each([
    [1, 'self-loop'],
    [2, 'italic-ellipse'],
    [3, 'triangle'],
    [4, 'circle'],
    [5, 'horizontal-ellipse'],
    [8, 'horizontal-ellipse'],
    [9, 'serpentine'],
    [12, 'serpentine'],
  ] as const)(
    'selects authoritative authored and closed geometry for %i direct members',
    (count, silhouette) => {
      const tasks = Array.from({ length: count }, (_, index) => `task-${index}`);
      const regions: RegionFixture[] = [
        {
          loop_id: 'region',
          name: 'region',
          members: tasks.map(taskMember),
        },
      ];
      const staticLayout = layoutDefinition(tasks, regions);
      const currentMember = tasks[Math.min(2, tasks.length - 1)];
      const liveLayout = layoutDefinition(tasks, regions, {
        activeMemberByLoop: new Map([['region', currentMember]]),
      });
      const region = liveLayout.regions[0];

      expect(region.silhouette).toBe(silhouette);
      expect(region.directMembers.map((member) => member.id)).toEqual(tasks);
      expect(region.segments).toHaveLength(count);
      expect(region.segmentMembers.at(-1)).toMatchObject({
        fromMemberId: tasks.at(-1),
        toMemberId: tasks[0],
      });
      const activeIndex = tasks.indexOf(currentMember);
      const precedingIndex = (activeIndex - 1 + count) % count;
      expect(region.highlightedSegmentId).toBe(
        `loop-region:region:segment:${precedingIndex}`,
      );
      expect(comparableGeometry(liveLayout)).toEqual(comparableGeometry(staticLayout));
      expect(region.hull.x - region.hull.width / 2).toBeGreaterThanOrEqual(0);
      expect(region.hull.x + region.hull.width / 2).toBeLessThanOrEqual(liveLayout.width);
      expect(region.hull.y + region.hull.height / 2).toBeLessThanOrEqual(liveLayout.height);

      if (count === 3) {
        const first = region.memberPositions.get('task:task-0')!;
        const otherY = tasks.slice(1).map((task) => region.memberPositions.get(`task:${task}`)!.y);
        expect(first.y).toBeLessThan(Math.min(...otherY));
      }
      if (count >= 9) {
        const first = region.memberPositions.get('task:task-0')!;
        const topRow = tasks
          .map((task) => region.memberPositions.get(`task:${task}`)!)
          .filter((position) => position.y === first.y);
        expect(first.x).toBe(Math.min(...topRow.map((position) => position.x)));
      }
    },
  );

  it('recurses child-first through depth four using only direct Tasks and child envelopes', () => {
    const tasks = ['outer-task', 'level-2-task', 'level-3-task', 'inner-a', 'inner-b'];
    const regions: RegionFixture[] = [
      {
        loop_id: 'outer',
        name: 'outer',
        members: [taskMember('outer-task'), childMember('level-2')],
      },
      {
        loop_id: 'level-2',
        name: 'level-2',
        parent_loop_id: 'outer',
        members: [taskMember('level-2-task'), childMember('level-3')],
      },
      {
        loop_id: 'level-3',
        name: 'level-3',
        parent_loop_id: 'level-2',
        members: [taskMember('level-3-task'), childMember('inner')],
      },
      {
        loop_id: 'inner',
        name: 'inner',
        parent_loop_id: 'level-3',
        members: [taskMember('inner-a'), taskMember('inner-b')],
      },
    ];
    const first = layoutDefinition(tasks, regions);
    const second = layoutDefinition(tasks, regions);

    expect(first.regions.map((region) => [region.id, region.depth, region.directMembers.length])).toEqual([
      ['outer', 1, 2],
      ['level-2', 2, 2],
      ['level-3', 3, 2],
      ['inner', 4, 2],
    ]);
    expect(first.regions.every((region) => region.silhouette === 'italic-ellipse')).toBe(true);
    for (const region of first.regions.slice(0, -1)) {
      const child = first.regions.find((candidate) => candidate.parentId === region.id)!;
      expect(contains(region.hull, child.hull)).toBe(true);
      expect(region.hull.width).toBeGreaterThan(child.hull.width);
    }

    const cards = tasks.map((task) => first.pos[task]);
    for (let left = 0; left < cards.length; left += 1) {
      for (let right = left + 1; right < cards.length; right += 1) {
        expect(overlaps(cards[left], cards[right])).toBe(false);
      }
    }
    expect(first.regions.map((region) => region.hull)).toEqual(
      second.regions.map((region) => region.hull),
    );
  });

  it('keeps disjoint closures isolated and ordinary routes clear of non-incident cards', () => {
    const tasks = ['before', 'a', 'b', 'c', 'd', 'after'];
    const regions: RegionFixture[] = [
      { loop_id: 'left', name: 'left', members: [taskMember('a'), taskMember('b')] },
      { loop_id: 'right', name: 'right', members: [taskMember('c'), taskMember('d')] },
    ];
    const layout = layoutDefinition(tasks, regions, {
      edges: [
        { id: 'ingress', sources: ['before'], targets: ['a'] },
        { id: 'bridge', sources: ['b'], targets: ['c'] },
        { id: 'exit', sources: ['d'], targets: ['after'] },
      ],
    });

    expect(overlaps(layout.regions[0].hull, layout.regions[1].hull)).toBe(false);
    expect(new Set(layout.regions.flatMap((region) => region.segments.map((segment) => segment.edgeId))).size)
      .toBe(4);
    for (const route of layout.routes.values()) {
      const obstacles = Object.entries(layout.pos).filter(
        ([id]) => id !== route.from && id !== route.to,
      );
      for (let index = 0; index < route.points.length - 1; index += 1) {
        for (const [, box] of obstacles) {
          expect(segmentIntersectsInterior(route.points[index], route.points[index + 1], box)).toBe(false);
        }
      }
    }
  });

  it('packs root Loop regions in Workflow order and hides their substrate junctions', () => {
    const tasks = ['A', 'l1-a', 'l1-b', 'B', 'l2-a', 'l2-b', 'C'];
    const regions: RegionFixture[] = [
      { loop_id: 'loop-1', name: 'loop-1', members: [taskMember('l1-a'), taskMember('l1-b')] },
      { loop_id: 'loop-2', name: 'loop-2', members: [taskMember('l2-a'), taskMember('l2-b')] },
    ];
    const edges: EdgeFixture[] = [
      { id: 'entry-1', sources: ['A'], targets: ['l1-a'], kind: 'loop-boundary' },
      { id: 'inside-1', sources: ['l1-a'], targets: ['l1-b'] },
      {
        id: 'success-1',
        sources: ['l1-a', 'l1-b'],
        targets: ['B'],
        kind: 'loop-boundary',
      },
      { id: 'entry-2', sources: ['B'], targets: ['l2-a'], kind: 'loop-boundary' },
      { id: 'inside-2', sources: ['l2-a'], targets: ['l2-b'] },
      {
        id: 'success-2',
        sources: ['l2-a', 'l2-b'],
        targets: ['C'],
        kind: 'loop-boundary',
      },
    ];
    const layout = layoutDefinition(tasks, regions, { edges, measuredWidth: 1440 });
    const [loop1, loop2] = layout.regions;
    const units = [
      { id: 'A', x: layout.pos.A.x, y: layout.pos.A.y },
      { id: 'loop-1', x: loop1.hull.x, y: loop1.hull.y },
      { id: 'B', x: layout.pos.B.x, y: layout.pos.B.y },
      { id: 'loop-2', x: loop2.hull.x, y: loop2.hull.y },
      { id: 'C', x: layout.pos.C.x, y: layout.pos.C.y },
    ];
    const rows: typeof units[] = [];
    for (const unit of [...units].sort((left, right) => left.y - right.y)) {
      const row = rows.find((candidate) => Math.abs(candidate[0].y - unit.y) < 1);
      if (row) row.push(unit);
      else rows.push([unit]);
    }
    const readingOrder = rows.flatMap((row, index) =>
      [...row]
        .sort((left, right) => index % 2 === 0 ? left.x - right.x : right.x - left.x)
        .map((unit) => unit.id),
    );
    expect(readingOrder).toEqual(['A', 'loop-1', 'B', 'loop-2', 'C']);
    expect(layout.pos.A.y).toBeLessThan(loop1.hull.y);
    expect(loop1.hull.y).toBeLessThan(layout.pos.B.y);
    expect(layout.pos.B.y).toBeLessThan(loop2.hull.y);
    expect(loop2.hull.y).toBeLessThan(layout.pos.C.y);
    expect(loop1.hull.x).toBeCloseTo(720);
    expect(loop2.hull.x).toBeCloseTo(720);
    expect(
      ['A', 'B', 'C'].some(
        (taskId) =>
          Math.abs(layout.pos[taskId].y - loop1.hull.y) < 1 ||
          Math.abs(layout.pos[taskId].y - loop2.hull.y) < 1,
      ),
    ).toBe(false);

    const surface = render(
      <TaskGraphTab definition={workflowDefinition(tasks, regions, edges)} />,
    );
    expect(surface.container.querySelector('[data-junction="success-1"]')).toBeNull();
    expect(surface.container.querySelector('[data-junction="success-2"]')).toBeNull();
  });

  it('stacks parallel root Loops as separate full-width bands', () => {
    const tasks = ['fork', 'l1-a', 'l1-b', 'l2-a', 'l2-b', 'join'];
    const regions: RegionFixture[] = [
      { loop_id: 'loop-1', name: 'loop-1', members: [taskMember('l1-a'), taskMember('l1-b')] },
      { loop_id: 'loop-2', name: 'loop-2', members: [taskMember('l2-a'), taskMember('l2-b')] },
    ];
    const layout = layoutDefinition(tasks, regions, {
      measuredWidth: 1440,
      edges: [
        { id: 'entry-1', sources: ['fork'], targets: ['l1-a'], kind: 'loop-boundary' },
        { id: 'inside-1', sources: ['l1-a'], targets: ['l1-b'] },
        {
          id: 'success-1',
          sources: ['l1-a', 'l1-b'],
          targets: ['join'],
          kind: 'loop-boundary',
        },
        { id: 'entry-2', sources: ['fork'], targets: ['l2-a'], kind: 'loop-boundary' },
        { id: 'inside-2', sources: ['l2-a'], targets: ['l2-b'] },
        {
          id: 'success-2',
          sources: ['l2-a', 'l2-b'],
          targets: ['join'],
          kind: 'loop-boundary',
        },
      ],
    });
    const [loop1, loop2] = layout.regions;
    expect(layout.pos.fork.y).toBeLessThan(loop1.hull.y);
    expect(loop1.hull.y).toBeLessThan(loop2.hull.y);
    expect(loop2.hull.y).toBeLessThan(layout.pos.join.y);
    expect(loop1.hull.x).toBeCloseTo(720);
    expect(loop2.hull.x).toBeCloseTo(720);
  });

  it('fails closed without provisional hulls for inconsistent metadata and excessive depth', () => {
    const duplicateOwner = layoutDefinition(
      ['task'],
      [
        { loop_id: 'one', name: 'one', members: [taskMember('task')] },
        { loop_id: 'two', name: 'two', members: [taskMember('task')] },
      ],
    );
    expect(duplicateOwner.regions).toHaveLength(0);
    expect(duplicateOwner.diagnostics).toEqual(
      expect.arrayContaining([expect.objectContaining({ code: 'invalid-loop-region' })]),
    );

    const tasks = ['one', 'two', 'three', 'four', 'five'];
    const excessiveDepth: RegionFixture[] = tasks.map((task, index) => ({
      loop_id: `level-${index + 1}`,
      name: `level-${index + 1}`,
      parent_loop_id: index === 0 ? null : `level-${index}`,
      members:
        index === tasks.length - 1
          ? [taskMember(task)]
          : [taskMember(task), childMember(`level-${index + 2}`)],
    }));
    const invalidDepth = layoutDefinition(tasks, excessiveDepth);
    expect(invalidDepth.regions).toHaveLength(0);
    expect(invalidDepth.diagnostics.some((item) => item.message.includes('depth four'))).toBe(true);
  });

  it('paints one closed lane boundary per valid region on the single shared canvas', () => {
    const definition = workflowDefinition(
      ['outer-task', 'inner-a', 'inner-b'],
      [
        {
          loop_id: 'outer',
          name: 'outer',
          members: [taskMember('outer-task'), childMember('inner')],
        },
        {
          loop_id: 'inner',
          name: 'inner',
          parent_loop_id: 'outer',
          members: [taskMember('inner-a'), taskMember('inner-b')],
        },
      ],
    );
    const { container } = render(<TaskGraphTab definition={definition} />);

    expect(container.querySelectorAll('[data-loop-region-hull]')).toHaveLength(0);
    expect(container.querySelectorAll('[data-loop-region-lane]')).toHaveLength(2);
    expect(container.querySelectorAll('[data-loop-region-hit]')).toHaveLength(2);
    expect(container.querySelectorAll('.hg-viewport')).toHaveLength(1);
    expect(container.querySelector('.hg-viewport .hg-viewport')).toBeNull();
  });

  it('keeps static and live geometry identical while live paint follows selected activation', () => {
    const tasks = ['task-0', 'task-1', 'task-2'];
    const regions: RegionFixture[] = [
      {
        loop_id: 'region',
        name: 'region',
        members: tasks.map(taskMember),
      },
    ];
    const definition = workflowDefinition(tasks, regions);
    const staticSurface = render(<TaskGraphTab definition={definition} />);
    const staticPaths = [...staticSurface.container.querySelectorAll('[data-loop-region-segment]')]
      .map((element) => element.getAttribute('d'));

    const history = {
      definitions: regions,
      activations: [],
      turns: [],
      ignored_events: [],
      command_outcomes: [],
      activations_truncated: false,
      records_truncated: false,
    } as unknown as LoopHistory;
    const activation = {
      loop_id: 'region',
      activation_id: 'activation',
      current_member_id: 'task-1',
    };
    const selection = {
      mode: 'pinned',
      selected: activation,
      lineage: [activation],
      invalidRequested: false,
      needsMoreHistory: false,
    } as unknown as LoopActivationSelection;
    const snapshot = {
      id: 'instance',
      workflow_id: 'workflow',
      name: 'workflow',
      state: 'Running',
      version: 0,
      graph: {
        start: 'start',
        end: 'end',
        nodes: tasks.map((id) => ({ id, kind: 'task', ground: 'pending', grounded_at: null })),
        edges: [],
      },
      tasks: tasks.map((id) => ({
        id,
        name: id,
        task_type: 'RegularTask',
        max_attempts: 1,
        timeout_secs: null,
        nix_expression_path: `fixture#${id}`,
        inputs: [],
        outputs: [],
        secrets: [],
        routing_vars: [],
        emits: [],
      })),
      task_instances: tasks.map((taskId, index) => ({
        id: `instance-${index}`,
        task_instance_code: `TI-${index}`,
        task_id: taskId,
        name: taskId,
        task_type: 'RegularTask',
        state: taskId === 'task-1' ? 'Running' : 'Parked',
        cancel_reason: null,
        executor_id: null,
        attempt: 0,
        started_at: null,
        completed_at: null,
        transitions: [],
      })),
      routing_variables: {},
      loop_history: history,
    } as unknown as InstanceSnapshot;
    const liveSurface = render(
      <InstanceGraphTab snapshot={snapshot} loopHistory={history} loopSelection={selection} />,
      { wrapper: MemoryRouter },
    );
    const livePaths = [...liveSurface.container.querySelectorAll('[data-loop-region-segment]')]
      .map((element) => element.getAttribute('d'));

    expect(livePaths).toEqual(staticPaths);
    expect(liveSurface.container.querySelector('[data-loop-region-hull]')).toBeNull();
    expect(liveSurface.container.querySelector('[data-current-segment="true"]')).toHaveAttribute(
      'data-loop-region-to',
      'task-1',
    );
  });
});
