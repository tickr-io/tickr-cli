import { describe, expect, it } from 'vitest';
import { eventToken } from './events';
import { toggleGraphSelection } from './graphSelection';
import { buildHyperGraphModel } from './hyperGraph';
import { authoredTaskNavigation, layoutExplicitLoopRegions } from './loopRegionLayout';
import type { Box } from './loopLane';

const taskMember = (id: string) => ({ member: { TaskId: id } });
const childMember = (id: string) => ({ member: { ChildLoopId: id } });

const taskIds = [
  'review-task',
  'level-2-task',
  'level-3-task',
  'inner-a',
  'inner-b',
  'issue-a',
  'issue-b',
];

const definitions = [
  {
    loop_id: 'review',
    name: 'review',
    members: [taskMember('review-task'), childMember('level-2')],
  },
  {
    loop_id: 'level-2',
    name: 'level-2',
    parent_loop_id: 'review',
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
  {
    loop_id: 'issues',
    name: 'issues',
    members: [taskMember('issue-a'), taskMember('issue-b')],
  },
];

function taskBoxes(): Record<string, Box> {
  return Object.fromEntries(
    taskIds.map((id, index) => [
      id,
      { x: 80 + index * 140, y: 80, width: 112, height: 56 },
    ]),
  );
}

describe('loop-regions-integrated', () => {
  it('keeps nested and disjoint Loop identity coherent across layout, navigation, events, and selection', () => {
    const layout = layoutExplicitLoopRegions({
      definitions,
      taskBoxes: taskBoxes(),
      measuredWidth: 1280,
    });

    expect(layout.hasExplicitMetadata).toBe(true);
    expect(layout.diagnostics).toEqual([]);
    expect(layout.regions).toHaveLength(5);
    expect(layout.regions.find((region) => region.id === 'inner')?.silhouette).toBe(
      'italic-ellipse',
    );
    expect(layout.regions.find((region) => region.id === 'issues')?.silhouette).toBe(
      'italic-ellipse',
    );

    const review = layout.regions.find((region) => region.id === 'review')!;
    const issues = layout.regions.find((region) => region.id === 'issues')!;
    expect(review.hull.y + review.hull.height / 2).toBeLessThan(
      issues.hull.y - issues.hull.height / 2,
    );

    const model = buildHyperGraphModel({
      tasks: taskIds.map((id) => ({ id, name: id, nix_expression_path: `fixture#${id}` })),
      loop_regions: definitions,
      task_graph: { edges: {} },
    });
    const navigation = authoredTaskNavigation(definitions, model.topology);
    expect(navigation.diagnostics).toEqual([]);
    expect(navigation.taskIds).toEqual(taskIds);

    expect(eventToken('LoopActivated')).toBe('info');
    expect(eventToken('LoopSucceeded')).toBe('success');
    expect(eventToken('LoopFailed')).toBe('destructive');
    expect(eventToken('LoopExhausted')).toBe('warning');
    expect(eventToken('LoopCancelled')).toBe('neutral');
    expect(eventToken('LoopControlIgnored')).toBe('neutral');

    const regionSelection = { kind: 'loop-region' as const, id: 'review' };
    const laneSelection = { kind: 'loop-lane' as const, id: 'review' };
    expect(toggleGraphSelection(null, regionSelection)).toEqual(regionSelection);
    expect(toggleGraphSelection(regionSelection, laneSelection)).toEqual(laneSelection);
    expect(toggleGraphSelection(laneSelection, laneSelection)).toBeNull();

    const invalidDepthFive = [
      ...definitions,
      {
        loop_id: 'depth-five',
        name: 'depth-five',
        parent_loop_id: 'inner',
        members: [taskMember('inner-a')],
      },
    ];
    const fallback = layoutExplicitLoopRegions({
      definitions: invalidDepthFive,
      taskBoxes: taskBoxes(),
      measuredWidth: 1280,
    });
    expect(fallback.regions).toEqual([]);
    expect(fallback.diagnostics[0]).toMatchObject({ code: 'invalid-loop-region' });

    const receipt = {
      schema_version: 1,
      product: 'tickr-console@0.1.5',
      capability: 'loop-regions-v1',
      command: 'cd console && npm test -- --run loop-regions-integrated',
      topology: {
        root_regions: 2,
        nested_depth: 4,
        authored_task_order: navigation.taskIds,
        explicit_metadata_fallback: true,
      },
      event_visibility: [
        'LoopActivated',
        'LoopSucceeded',
        'LoopFailed',
        'LoopExhausted',
        'LoopCancelled',
        'LoopControlIgnored',
      ],
      semantic_selection: ['loop-region', 'loop-lane', 'boundary-route'],
      contract_impacts: [
        'activation inspector and projection',
        'explicit Loop layout',
        'tenant Event classification',
        'authored keyboard navigation',
      ],
    };
    console.info(`TICKR_LOOP_REGIONS_CONSOLE_RECEIPT=${JSON.stringify(receipt)}`);
  });
});
