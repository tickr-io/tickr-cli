import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import type {
  InstanceSnapshot,
  LoopHistory,
  SnapshotTaskDef,
  WorkflowDetail,
} from '@/api/client';
import { DefinitionTab } from '@/components/DefinitionTab';
import { InstanceTaskCards } from '@/components/InstanceTaskCards';
import { buildGraphInteractionModel } from './graphSelection';
import { computeGraphLayout } from './graphLayout';
import { buildHyperGraphModel } from './hyperGraph';
import { authoredTaskNavigation } from './loopRegionLayout';

const taskMember = (id: string) => ({ member: { TaskId: id } });
const childMember = (id: string) => ({ member: { ChildLoopId: id } });

const authoredTasks = [
  'outside-first',
  'inner-b',
  'outer-last',
  'outside-late',
  'inner-a',
  'outer-first',
];

const loopRegions = [
  {
    loop_id: 'outer',
    name: 'outer',
    parent_loop_id: null,
    members: [taskMember('outer-first'), childMember('inner'), taskMember('outer-last')],
  },
  {
    loop_id: 'inner',
    name: 'inner',
    parent_loop_id: 'outer',
    members: [taskMember('inner-a'), taskMember('inner-b')],
  },
];

function workflowDefinition(regions: unknown = loopRegions) {
  return {
    name: 'authored-navigation',
    tasks: authoredTasks.map((id) => ({
      id,
      name: id,
      task_type: 'RegularTask',
      nix_expression_path: `fixture#${id}`,
      max_attempts: 3,
      inputs: [],
      outputs: [],
      secrets: [],
      emits: [],
      routing_vars: [],
    })),
    loop_regions: regions,
    task_graph: {
      edges: {
        enter: {
          id: 'enter',
          sources: ['outside-first'],
          targets: ['outer-first'],
          gates: [],
        },
        leave: {
          id: 'leave',
          sources: ['outer-last'],
          targets: ['outside-late'],
          gates: [],
        },
      },
    },
  };
}

function workflowDetail(): WorkflowDetail {
  return {
    workflow_id: 'workflow',
    namespace: 'default',
    slug: 'authored-navigation',
    version: 1,
    nickel_source: 'mkWorkflow {}',
    workflow_definition: workflowDefinition(),
    available_versions: [
      { version: 1, status: 'Ready', inserted_at: '2026-08-26T00:00:00Z' },
    ],
    latest_run_state: null,
    completed_runs: 0,
  };
}

function snapshotTask(id: string): SnapshotTaskDef {
  return {
    id,
    name: id,
    task_type: 'RegularTask',
    max_attempts: 3,
    timeout_secs: null,
    nix_expression_path: `fixture#${id}`,
    inputs: [],
    outputs: [],
    secrets: [],
    routing_vars: [],
    emits: [],
  };
}

function instanceSnapshot(regions: unknown = loopRegions): InstanceSnapshot {
  return {
    id: 'instance',
    workflow_instance_code: 'WI-NAV001',
    workflow_id: 'workflow',
    workflow_name: 'authored-navigation',
    workflow_version: 1,
    name: 'navigation run',
    state: 'InProgress',
    storage: 'live',
    tags: {},
    task_count: authoredTasks.length,
    completed_tasks: 0,
    tasks: authoredTasks.map(snapshotTask),
    task_instances: [],
    graph: { start: 'start', end: 'end', nodes: [], edges: [] },
    routing_variables: {},
    transitions: [],
    loop_history: {
      definitions: regions as LoopHistory['definitions'],
      activations: [],
      turns: [],
      ignored_events: [],
      command_outcomes: [],
      activations_truncated: false,
      records_truncated: false,
    },
  };
}

const expectedTaskOrder = [
  'outside-first',
  'outer-first',
  'inner-a',
  'inner-b',
  'outer-last',
  'outside-late',
];

function renderedTaskNames(container: HTMLElement): string[] {
  return [...container.querySelectorAll('.taskdef-name')].map((node) => node.textContent ?? '');
}

describe('authored-loop-navigation', () => {
  it('shares recursive depth-first authored order across graph focus and both Tasks lists', () => {
    const definition = workflowDefinition();
    const graph = buildHyperGraphModel(definition);
    const navigation = authoredTaskNavigation(loopRegions, graph.topology);
    const layout = computeGraphLayout({
      topology: graph.topology,
      measuredWidth: 960,
      loopRegions,
    });
    const interaction = buildGraphInteractionModel(graph.topology, {
      mode: 'static',
      taskOrder: navigation.taskIds,
      loopRegions: layout.regions,
      boundaryRoutes: layout.boundaryRoutes,
    });

    expect(navigation.diagnostics).toEqual([]);
    expect(navigation.taskIds).toEqual(expectedTaskOrder);
    expect(
      interaction.subjects
        .filter((subject) => subject.selection.kind === 'task')
        .map((subject) => subject.selection.id),
    ).toEqual(expectedTaskOrder);
    expect(
      interaction.subjects
        .filter((subject) =>
          ['task', 'loop-region', 'loop-lane'].includes(subject.selection.kind),
        )
        .map((subject) => subject.key),
    ).toEqual([
      'task:outside-first',
      'loop-region:outer',
      'loop-lane:outer',
      'task:outer-first',
      'loop-region:inner',
      'loop-lane:inner',
      'task:inner-a',
      'task:inner-b',
      'task:outer-last',
      'task:outside-late',
    ]);

    const workflow = render(<DefinitionTab detail={workflowDetail()} />);
    expect(renderedTaskNames(workflow.container)).toEqual(expectedTaskOrder);
    workflow.unmount();

    const instance = render(
      <MemoryRouter>
        <InstanceTaskCards
          snapshot={instanceSnapshot()}
          workflowId="workflow"
          instanceId="instance"
          onLogs={vi.fn()}
        />
      </MemoryRouter>,
    );
    expect(renderedTaskNames(instance.container)).toEqual(expectedTaskOrder);
  });

  it('falls back to authored identity order with a focusable diagnostic for cyclic containment', () => {
    const cyclicRegions = [
      {
        loop_id: 'left',
        name: 'left',
        parent_loop_id: 'right',
        members: [taskMember('inner-a'), childMember('right')],
      },
      {
        loop_id: 'right',
        name: 'right',
        parent_loop_id: 'left',
        members: [taskMember('inner-b'), childMember('left')],
      },
    ];
    const definition = workflowDefinition(cyclicRegions);
    const graph = buildHyperGraphModel(definition);
    const navigation = authoredTaskNavigation(cyclicRegions, graph.topology);

    expect(navigation.taskIds).toEqual(authoredTasks);
    expect(navigation.diagnostics.some((item) => item.message.includes('cycle'))).toBe(true);

    const narrow = buildGraphInteractionModel(graph.topology, {
      mode: 'static',
      taskOrder: navigation.taskIds,
    });
    computeGraphLayout({ topology: graph.topology, measuredWidth: 390, loopRegions: cyclicRegions });
    computeGraphLayout({
      topology: graph.topology,
      measuredWidth: 1_440,
      loopRegions: cyclicRegions,
    });
    const wide = buildGraphInteractionModel(graph.topology, {
      mode: 'static',
      taskOrder: navigation.taskIds,
    });
    expect(wide.subjects.map((subject) => subject.key)).toEqual(
      narrow.subjects.map((subject) => subject.key),
    );

    const workflow = render(
      <DefinitionTab
        detail={{
          ...workflowDetail(),
          workflow_definition: definition,
        }}
      />,
    );
    const workflowDiagnostic = workflow.container.querySelector<HTMLElement>(
      '[data-authored-navigation-diagnostic]',
    );
    expect(workflowDiagnostic).toHaveAttribute('role', 'status');
    expect(workflowDiagnostic).toHaveAttribute('tabindex', '0');
    expect(renderedTaskNames(workflow.container)).toEqual(authoredTasks);
    workflow.unmount();

    const instance = render(
      <MemoryRouter>
        <InstanceTaskCards
          snapshot={instanceSnapshot(cyclicRegions)}
          workflowId="workflow"
          instanceId="instance"
          onLogs={vi.fn()}
        />
      </MemoryRouter>,
    );
    expect(instance.container.querySelector('[data-authored-navigation-diagnostic]')).toHaveAttribute(
      'role',
      'status',
    );
    expect(renderedTaskNames(instance.container)).toEqual(authoredTasks);
  });
});
