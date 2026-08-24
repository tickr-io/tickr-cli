import { describe, expect, it } from 'vitest';
import {
  buildLoopLaneGeometry,
  detectLegacyLoopLanes,
  formatLoopControlFact,
  loopSilhouette,
  sequenceLoopEdges,
  type LegacyLoopEdge,
  type LegacyLoopExit,
  type LoopTaskFact,
} from './loopLane';

const predicate = (value: 'continue' | 'done') => ({
  routingVariable: 'loop_control',
  op: 'Eq',
  value,
  expression: `loop_control == ${JSON.stringify(value)}`,
});
interface CleanLoopFixture {
  members: string[];
  loopEdges: LegacyLoopEdge[];
  otherEdges: LegacyLoopExit[];
  tasks: LoopTaskFact[];
  taskOrder: string[];
  aliases: Map<string, string>;
}


function cleanLoop(participantCount: number): CleanLoopFixture {
  const members = Array.from({ length: participantCount }, (_, index) => `task-${index}`);
  const loopEdges: LegacyLoopEdge[] = members.map((member, index) => ({
    id: `continue-${index}`,
    from: member,
    to: members[(index + 1) % members.length],
    predicate: predicate('continue'),
  }));
  const otherEdges: LegacyLoopExit[] = [
    ...(participantCount > 1
      ? [{ id: 'entry', sources: ['start'], targets: [members[0]] }]
      : []),
    {
      id: 'done',
      sources: members,
      targets: ['end'],
      predicate: predicate('done'),
    },
  ];
  const tasks: LoopTaskFact[] = members.map((id, index) => ({
    id,
    routingVariables: index === 0 ? ['loop_control'] : [],
  }));
  return {
    members,
    loopEdges,
    otherEdges,
    tasks,
    taskOrder: members,
    aliases: new Map([['loop_control', 'R1']]),
  };
}

describe('legacy Loop fail-closed projection', () => {
  it.each([1, 2, 3, 4, 5, 8, 9, 13])(
    'proves the clean %i-participant compiled shape in authored order',
    (participantCount) => {
      const input = cleanLoop(participantCount);
      const projection = detectLegacyLoopLanes(input);

      expect(projection.diagnostics).toEqual([]);
      expect(projection.lanes).toHaveLength(1);
      expect(projection.lanes[0]).toMatchObject({
        id: `continue-${participantCount - 1}`,
        members: input.members,
        edgeIds: input.loopEdges.map((edge) => edge.id),
        producerId: 'task-0',
        routingVariable: 'loop_control',
        alias: 'R1',
        doneEdgeId: 'done',
      });
    },
  );

  it('is independent of loop-edge collection order', () => {
    const input = cleanLoop(4);
    const expected = detectLegacyLoopLanes(input).lanes;
    expect(detectLegacyLoopLanes({
      ...input,
      loopEdges: [...input.loopEdges].reverse(),
    }).lanes).toEqual(expected);
  });

  it.each([
    {
      name: 'unproved gates',
      mutate: (input: CleanLoopFixture) => {
        input.loopEdges[0] = { ...input.loopEdges[0], predicate: undefined };
      },
    },
    {
      name: 'partial or branchy overlap',
      mutate: (input: CleanLoopFixture) => {
        input.loopEdges.push({
          id: 'branch',
          from: input.members[0],
          to: input.members[2],
          predicate: predicate('continue'),
        });
      },
    },
    {
      name: 'several exits',
      mutate: (input: CleanLoopFixture) => {
        input.otherEdges.push({ ...input.otherEdges.at(-1)!, id: 'done-again' });
      },
    },
    {
      name: 'inconsistent producer',
      mutate: (input: CleanLoopFixture) => {
        input.tasks[1] = { ...input.tasks[1], routingVariables: ['loop_control'] };
      },
    },
    {
      name: 'malformed authored order',
      mutate: (input: CleanLoopFixture) => {
        input.taskOrder = [input.members[0], input.members[2], input.members[1]];
      },
    },
    {
      name: 'ambiguous ingress',
      mutate: (input: CleanLoopFixture) => {
        input.otherEdges.unshift({
          id: 'second-entry',
          sources: ['other-start'],
          targets: [input.members[1]],
        });
      },
    },
  ])('rejects $name with an external diagnostic', ({ mutate }) => {
    const input = cleanLoop(3);
    mutate(input);
    const projection = detectLegacyLoopLanes(input);

    expect(projection.lanes).toEqual([]);
    expect(projection.diagnostics).toEqual([
      expect.objectContaining({
        edgeIds: expect.arrayContaining(input.loopEdges.map((edge) => edge.id)),
        message: expect.stringContaining('rendering ordinary topology'),
      }),
    ]);
  });
});

describe('deterministic cardinality geometry', () => {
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

  it.each(cases)('%i participants use %s', (participantCount, expected) => {
    const projection = detectLegacyLoopLanes(cleanLoop(participantCount));
    const lane = projection.lanes[0];
    const boxes = new Map(lane.members.map((member, index) => [
      member,
      {
        x: 0,
        y: 0,
        width: index % 2 === 0 ? 178 : 236,
        height: index % 3 === 0 ? 54 : 72,
      },
    ]));
    const geometry = buildLoopLaneGeometry(lane, boxes, { x: 500, y: 400 });

    expect(loopSilhouette(participantCount)).toBe(expected);
    expect(geometry.silhouette).toBe(expected);
    expect([...geometry.memberPositions.keys()]).toEqual(lane.members);
    expect(geometry.segments.map((segment) => segment.edgeId)).toEqual(lane.edgeIds);
    expect(geometry.segments.every((segment) => segment.path.length > 0)).toBe(true);
    expect(geometry.hitPath).toBe(geometry.path);
    expect(geometry.bounds.width).toBeGreaterThan(0);
    expect(geometry.bounds.height).toBeGreaterThan(0);
  });

  it('does not accept viewport or live-state inputs that could reshape a lane', () => {
    const lane = detectLegacyLoopLanes(cleanLoop(6)).lanes[0];
    const boxes = new Map(lane.members.map((member) => [
      member,
      { x: 0, y: 0, width: 178, height: 54 },
    ]));

    const first = buildLoopLaneGeometry(lane, boxes, { x: 500, y: 400 });
    const second = buildLoopLaneGeometry(lane, boxes, { x: 500, y: 400 });
    expect(second).toEqual(first);
  });
});

describe('Loop control facts', () => {
  it('formats static, active capped, uncapped, and terminal facts without a route claim', () => {
    expect(formatLoopControlFact('R1')).toBe('↻ R1');
    expect(formatLoopControlFact('R1', { turn: 4 })).toBe('↻ R1 · turn 4');
    expect(formatLoopControlFact('R1', { turn: 4, cap: 10 }))
      .toBe('↻ R1 · turn 4 / 10');
    expect(formatLoopControlFact('R1', { turn: 4, cap: 10, terminalCause: 'timed out' }))
      .toBe('R1 · timed out · turn 4 / 10');
  });
});

describe('malformed Loop fallback sequencing', () => {
  it('keeps the ordinary layout acyclic without manufacturing a lane', () => {
    const layoutEdges: Array<{ from: string; to: string }> = [];
    expect(sequenceLoopEdges(layoutEdges, [
      { from: 'a', to: 'b' },
      { from: 'b', to: 'a' },
    ])).toEqual([false, true]);
    expect(layoutEdges).toEqual([{ from: 'a', to: 'b' }]);
  });
});
