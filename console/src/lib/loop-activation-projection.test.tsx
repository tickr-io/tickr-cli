import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import type {
  InstanceSnapshot,
  LoopActivationSummary,
  LoopHistory,
  LoopTurnRecord,
} from '@/api/client';
import { InstanceGraphTab } from '@/components/InstanceGraphTab';
import type { LoopActivationSelection } from './loopActivation';
import { buildLoopActivationProjection } from './loopActivationProjection';
import { layoutExplicitLoopRegions } from './loopRegionLayout';

const taskMember = (id: string) => ({ member: { TaskId: id } });
const childMember = (id: string) => ({ member: { ChildLoopId: id } });

const definitions = [
  {
    loop_id: 'outer',
    name: 'outer',
    parent_loop_id: null,
    members: [
      taskMember('outer-task'),
      childMember('inner'),
      childMember('unvisited'),
    ],
  },
  {
    loop_id: 'inner',
    name: 'inner',
    parent_loop_id: 'outer',
    members: [taskMember('inner-a'), taskMember('inner-b'), taskMember('inner-never')],
  },
  {
    loop_id: 'unvisited',
    name: 'unvisited',
    parent_loop_id: 'outer',
    members: [taskMember('unvisited-task')],
  },
];

const taskIds = [
  'outer-task',
  'inner-a',
  'inner-b',
  'inner-never',
  'unvisited-task',
];

function activation(
  loopId: string,
  activationId: string,
  parentActivationId: string | null,
  entryMemberId: string,
  currentMemberId: string,
  state = 'Running',
): LoopActivationSummary {
  return {
    loop_id: loopId,
    name: loopId,
    activation_id: activationId,
    parent_activation_id: parentActivationId,
    current_child_activation_id: null,
    replaces_activation_id: null,
    replaced_by_activation_id: null,
    entry_member_id: entryMemberId,
    current_member_id: currentMemberId,
    iteration: 2,
    max_iterations: 10,
    state,
    started_at: '2026-08-26T10:00:00Z',
    ended_at: state === 'Running' ? null : '2026-08-26T10:10:00Z',
    failure_reason: null,
    terminal_provenance: null,
  };
}

function turn(
  turnId: string,
  activationId: string,
  loopId: string,
  memberId: string,
  endedAt: string,
): LoopTurnRecord {
  return {
    turn_id: turnId,
    activation_id: activationId,
    parent_activation_id: loopId === 'inner' ? 'outer-activation' : null,
    loop_id: loopId,
    iteration: 2,
    member_id: memberId,
    member_kind: 'task',
    task_instance_id: `${memberId}-instance`,
    attempt: 0,
    completion_id: `${turnId}-completion`,
    started_at: '2026-08-26T10:00:00Z',
    ended_at: endedAt,
    outcome: 'Completed',
    emitted_control: 'Continue',
  };
}

function history(
  activations: LoopActivationSummary[],
  turns: LoopTurnRecord[],
  regionDefinitions: LoopHistory['definitions'] = definitions as LoopHistory['definitions'],
): LoopHistory {
  return {
    definitions: regionDefinitions,
    activations,
    turns,
    ignored_events: [],
    command_outcomes: [],
    activations_truncated: false,
    records_truncated: false,
  };
}

function regions() {
  const taskBoxes = Object.fromEntries(
    taskIds.map((id, index) => [
      id,
      { x: index * 200 + 100, y: 100, width: 178, height: 54 },
    ]),
  );
  return layoutExplicitLoopRegions({
    definitions,
    taskBoxes,
    measuredWidth: 1200,
  }).regions;
}

describe('loop-activation-projection', () => {
  it('projects one coherent activation per region and explicit absence facts', () => {
    const outer = activation(
      'outer',
      'outer-activation',
      null,
      'outer-task',
      'inner',
    );
    const inner = activation(
      'inner',
      'inner-activation',
      outer.activation_id,
      'inner-a',
      'inner-b',
    );
    const loopHistory = history(
      [outer, inner],
      [
        turn('outer-old', outer.activation_id, 'outer', 'outer-task', '2026-08-26T10:01:00Z'),
        turn('outer-new', outer.activation_id, 'outer', 'outer-task', '2026-08-26T10:02:00Z'),
        turn('inner-a', inner.activation_id, 'inner', 'inner-a', '2026-08-26T10:03:00Z'),
      ],
    );
    const selection: LoopActivationSelection = {
      mode: 'follow-current',
      selected: inner,
      lineage: [outer, inner],
      invalidRequested: false,
      needsMoreHistory: false,
    };

    const projection = buildLoopActivationProjection({
      regions: regions(),
      taskIds,
      history: loopHistory,
      selection,
    });

    expect(projection.coherent).toBe(true);
    expect(projection.regions.get('outer')).toMatchObject({
      mode: 'current',
      activation: { activation_id: outer.activation_id },
    });
    expect(projection.regions.get('inner')).toMatchObject({
      mode: 'current',
      activation: { activation_id: inner.activation_id },
    });
    expect(projection.regions.get('unvisited')).toMatchObject({
      mode: 'not-activated',
      label: 'Not activated',
    });
    expect(projection.tasks.get('outer-task')).toMatchObject({
      mode: 'turn',
      turn: { turn_id: 'outer-new' },
    });
    expect(projection.tasks.get('inner-b')).toMatchObject({ mode: 'active' });
    expect(projection.tasks.get('inner-never')).toMatchObject({ mode: 'not-run' });
    expect(projection.tasks.get('unvisited-task')).toMatchObject({
      mode: 'not-activated',
    });
  });

  it('bounds historical paint to the selected region subtree', () => {
    const outer = activation(
      'outer',
      'outer-activation',
      null,
      'outer-task',
      'inner',
    );
    const inner = activation(
      'inner',
      'inner-activation',
      outer.activation_id,
      'inner-a',
      'inner-b',
      'Succeeded',
    );
    const loopHistory = history(
      [outer, inner],
      [turn('inner-a', inner.activation_id, 'inner', 'inner-a', '2026-08-26T10:03:00Z')],
    );
    const selection: LoopActivationSelection = {
      mode: 'pinned',
      selected: inner,
      lineage: [outer, inner],
      invalidRequested: false,
      needsMoreHistory: false,
    };

    const projection = buildLoopActivationProjection({
      regions: regions(),
      taskIds,
      history: loopHistory,
      selection,
    });

    expect(projection.regions.get('outer')).toMatchObject({ mode: 'neutral' });
    expect(projection.regions.get('inner')).toMatchObject({
      mode: 'historical',
      label: 'Historical · Succeeded · iteration 2',
    });
    expect(projection.regions.get('unvisited')).toMatchObject({ mode: 'neutral' });
    expect(projection.tasks.get('outer-task')).toMatchObject({ mode: 'neutral' });
    expect(projection.tasks.get('inner-a')).toMatchObject({ mode: 'turn' });
    expect(projection.tasks.get('inner-never')).toMatchObject({ mode: 'not-run' });
  });


  it('chooses the newest child activation belonging to the selected parent', () => {
    const regionDefinitions = [
      {
        loop_id: 'root',
        name: 'root',
        parent_loop_id: null,
        members: [childMember('child')],
      },
      {
        loop_id: 'child',
        name: 'child',
        parent_loop_id: 'root',
        members: [taskMember('child-task')],
      },
    ] as LoopHistory['definitions'];
    const root = activation('root', 'root-activation', null, 'child', 'child');
    const oldChild = {
      ...activation(
        'child',
        'child-old',
        root.activation_id,
        'child-task',
        'child-task',
        'Succeeded',
      ),
      ended_at: '2026-08-26T10:05:00Z',
    };
    const newestChild = {
      ...activation(
        'child',
        'child-new',
        root.activation_id,
        'child-task',
        'child-task',
        'Succeeded',
      ),
      ended_at: '2026-08-26T10:06:00Z',
    };
    const loopHistory = history(
      [root, oldChild, newestChild],
      [
        turn(
          'child-new-turn',
          newestChild.activation_id,
          'child',
          'child-task',
          '2026-08-26T10:05:30Z',
        ),
      ],
      regionDefinitions,
    );
    const selection: LoopActivationSelection = {
      mode: 'pinned',
      selected: root,
      lineage: [root],
      invalidRequested: false,
      needsMoreHistory: false,
    };
    const laidOutRegions = layoutExplicitLoopRegions({
      definitions: regionDefinitions,
      taskBoxes: {
        'child-task': { x: 100, y: 100, width: 178, height: 54 },
      },
      measuredWidth: 800,
    }).regions;

    const projection = buildLoopActivationProjection({
      regions: laidOutRegions,
      taskIds: ['child-task'],
      history: loopHistory,
      selection,
    });

    expect(projection.regions.get('child')).toMatchObject({
      mode: 'historical',
      activation: { activation_id: newestChild.activation_id },
    });
    expect(projection.tasks.get('child-task')).toMatchObject({
      mode: 'turn',
      activation: { activation_id: newestChild.activation_id },
      turn: { turn_id: 'child-new-turn' },
    });
  });
  it('changes only highlighted lane segment for a non-default runtime entry', () => {
    const regionDefinitions = [
      {
        loop_id: 'region',
        name: 'region',
        parent_loop_id: null,
        members: [taskMember('task-0'), taskMember('task-1'), taskMember('task-2')],
      },
    ] as LoopHistory['definitions'];
    const makeActivation = (entryMemberId: string) =>
      activation(
        'region',
        `activation-${entryMemberId}`,
        null,
        entryMemberId,
        'task-2',
        'Succeeded',
      );
    const snapshot = {
      id: 'instance',
      workflow_id: 'workflow',
      name: 'workflow',
      state: 'Completed',
      version: 0,
      graph: {
        start: 'start',
        end: 'end',
        nodes: ['task-0', 'task-1', 'task-2'].map((id) => ({
          id,
          kind: 'task',
          ground: 'success',
          grounded_at: null,
        })),
        edges: [],
      },
      tasks: ['task-0', 'task-1', 'task-2'].map((id) => ({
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
      task_instances: [],
      routing_variables: {},
    } as unknown as InstanceSnapshot;

    const renderEntry = (entryMemberId: string) => {
      const selected = makeActivation(entryMemberId);
      const loopHistory = history([selected], [], regionDefinitions);
      const selection: LoopActivationSelection = {
        mode: 'pinned',
        selected,
        lineage: [selected],
        invalidRequested: false,
        needsMoreHistory: false,
      };
      return render(
        <InstanceGraphTab
          snapshot={{ ...snapshot, loop_history: loopHistory }}
          loopHistory={loopHistory}
          loopSelection={selection}
        />,
        { wrapper: MemoryRouter },
      );
    };

    const defaultEntry = renderEntry('task-0');
    const defaultPaths = [
      ...defaultEntry.container.querySelectorAll('[data-loop-region-segment]'),
    ].map((element) => element.getAttribute('d'));
    expect(defaultEntry.container.querySelector('[data-current-segment="true"]')).toHaveAttribute(
      'data-loop-region-to',
      'task-0',
    );
    defaultEntry.unmount();

    const alternateEntry = renderEntry('task-1');
    const alternatePaths = [
      ...alternateEntry.container.querySelectorAll('[data-loop-region-segment]'),
    ].map((element) => element.getAttribute('d'));

    expect(alternatePaths).toEqual(defaultPaths);
    expect(alternateEntry.container.querySelector('[data-current-segment="true"]')).toHaveAttribute(
      'data-loop-region-to',
      'task-1',
    );
    expect(alternateEntry.getByText('Historical · Succeeded · iteration 2')).toBeInTheDocument();
    expect(alternateEntry.getAllByText('Not run in activation')).toHaveLength(3);
  });
});
