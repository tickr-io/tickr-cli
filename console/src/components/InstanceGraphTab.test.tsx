import { describe, it, expect, vi } from 'vitest';
import { act, render, fireEvent, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { InstanceGraphTab } from './InstanceGraphTab';
import type { InstanceSnapshot, LoopActivationSummary } from '@/api/client';

// The tab navigates on node activation, so every render needs a router context.
const renderTab = (snapshot: InstanceSnapshot) =>
  render(<InstanceGraphTab snapshot={snapshot} />, { wrapper: MemoryRouter });

// Surfaces the live router path so navigation is observable.
function LocationProbe() {
  return <div data-testid="loc">{useLocation().pathname}</div>;
}

function mkDef(id: string, name: string, taskType = 'RegularTask') {
  return {
    id,
    name,
    task_type: taskType,
    max_attempts: 1,
    timeout_secs: null,
    nix_expression_path: `/nix#${name}`,
    inputs: [],
    outputs: [],
    secrets: [],
    routing_vars: [],
    emits: [],
  };
}

function mkTi(id: string, taskId: string, state: string, cancelReason?: string) {
  return {
    id,
    task_instance_code: `TI-${id}`,
    task_id: taskId,
    name: taskId,
    task_type: 'RegularTask',
    state,
    cancel_reason: cancelReason,
    executor_id: null,
    attempt: 0,
    started_at: '2026-06-12T10:00:00Z',
    completed_at: null,
    transitions: [],
  };
}

function mkPredicateGate(routingVar: string, value: unknown = 1, state = 'Idle') {
  return {
    kind: 'predicate',
    state,
    signal_id: null,
    signal_name: null,
    predicate: `${routingVar} == ${JSON.stringify(value)}`,
    captures: [],
    routing_var: routingVar,
    op: '==',
    value: { kind: typeof value, value },
    timeout_secs: null,
    duration_secs: null,
    transitions: [],
  };
}

function mkSignalGate(state: string) {
  return {
    kind: 'signal',
    state,
    signal_id: 'sig',
    signal_name: 'approval',
    predicate: null,
    captures: [],
    routing_var: null,
    op: null,
    value: null,
    timeout_secs: null,
    duration_secs: null,
    transitions: [],
  };
}

/**
 * A snapshot spanning the live affordances under test: tasks in distinct states
 * (completed / running / failed / scheduled / never-minted), a Dispatched gate,
 * and a frontier edge (completed → never-minted).
 */
function fixture(): InstanceSnapshot {
  const ids = ['A', 'B', 'C', 'D', 'E'];
  return {
    id: 'wi',
    workflow_id: 'wf',
    name: 'live',
    graph: {
      start: 'n-start',
      end: 'n-end',
      nodes: ids.map((id) => ({
        id,
        kind: 'task',
        ground: 'pending',
        grounded_at: null,
      })),
      edges: [
        { id: 'ae', sources: ['A'], targets: ['E'], kind: 'data', gates: [] },
        { id: 'ab', sources: ['A'], targets: ['B'], kind: 'data', gates: [] },
        {
          id: 'bc',
          sources: ['B'],
          targets: ['C'],
          kind: 'data',
          gates: [mkSignalGate('Dispatched')],
        },
        { id: 'cd', sources: ['C'], targets: ['D'], kind: 'data', gates: [] },
      ],
    },
    tasks: ids.map((id) => mkDef(id, id)),
    task_instances: [
      mkTi('ti-a', 'A', 'Completed'),
      mkTi('ti-b', 'B', 'Running'),
      mkTi('ti-c', 'C', 'Failed'),
      mkTi('ti-d', 'D', 'Scheduled'),
      // E never minted — no instance.
    ],
    routing_variables: {},
  } as unknown as InstanceSnapshot;
}

function versionedFixture(): InstanceSnapshot {
  const snapshot = fixture();
  const taskA = snapshot.task_instances.find((task) => task.id === 'ti-a')!;
  taskA.state = 'Completed';
  taskA.started_at = '2026-08-23T11:00:00Z';
  taskA.completed_at = '2026-08-23T13:00:00Z';
  taskA.transitions = [
    { from: 'Assigned', to: 'Running', at: '2026-08-23T11:00:00Z' },
    { from: 'Running', to: 'Completed', at: '2026-08-23T13:00:00Z' },
  ];
  snapshot.task_instances.push({
    ...mkTi('ti-e', 'E', 'Completed'),
    started_at: '2026-08-23T13:05:00Z',
    completed_at: '2026-08-23T13:10:00Z',
    transitions: [
      { from: 'Assigned', to: 'Running', at: '2026-08-23T13:05:00Z' },
      { from: 'Running', to: 'Completed', at: '2026-08-23T13:10:00Z' },
    ],
  });

  const pristineGraph = {
    start: 'n-start',
    end: 'n-end',
    nodes: [
      { id: 'A', kind: 'task', ground: 'pending', grounded_at: null },
      { id: 'E', kind: 'task', ground: 'pending', grounded_at: null },
    ],
    edges: [{ id: 'ae', sources: ['A'], targets: ['E'], kind: 'data', gates: [] }],
  };
  const patchedGraph = {
    start: 'n-start',
    end: 'n-end',
    nodes: [
      { id: 'A', kind: 'task', ground: 'pending', grounded_at: null },
      { id: 'B', kind: 'task', ground: 'pending', grounded_at: null },
      { id: 'E', kind: 'task', ground: 'pending', grounded_at: null },
    ],
    edges: [
      { id: 'ab', sources: ['A'], targets: ['B'], kind: 'data', gates: [] },
      { id: 'be', sources: ['B'], targets: ['E'], kind: 'data', gates: [] },
    ],
  };
  const v0ClosingGraph = {
    ...pristineGraph,
    edges: [
      {
        ...pristineGraph.edges[0],
        gates: [mkSignalGate('Dispatched')],
      },
    ],
  };

  return {
    ...snapshot,
    version: 1,
    graph: patchedGraph,
    applied_patches: [
      {
        patch_key: 'patch-1',
        prior_version: 0,
        version: 1,
        reason: null,
        provenance: 'external',
        applied_at: '2026-08-23T12:00:00Z',
        ops: [
          { op: 'AddNode', node_id: 'B', sources: [], targets: [] },
          { op: 'RemoveEdge', edge_id: 'ae', sources: [], targets: [] },
          { op: 'AddEdge', sources: ['A'], targets: ['B'] },
          { op: 'AddEdge', sources: ['B'], targets: ['E'] },
        ],
      },
    ],
    version_snapshots: { '0': pristineGraph, '1': patchedGraph },
    lifetime_evidence_availability: 'available',
    version_closures: {
      '0': {
        graph: v0ClosingGraph,
        patch_key: 'patch-1',
        resulting_version: 1,
        applied_at: '2026-08-23T12:00:00Z',
        task_transition_boundaries: { 'ti-a': 1 },
      },
    },
  } as unknown as InstanceSnapshot;
}

const dotBg = (root: HTMLElement, taskId: string) => {
  const task = root.querySelector(`[data-task="${taskId}"]`) as HTMLElement;
  return `hsl(${task.style.getPropertyValue('--tok')})`;
};

describe('InstanceGraphTab', () => {
  it('renders canonical lifecycle paint, persistent Legend, and successful freshness', () => {
    const { container } = renderTab(fixture());
    for (const [taskId, token] of [
      ['A', 'success'],
      ['B', 'info'],
      ['C', 'destructive'],
      ['D', 'warning'],
    ] as const) {
      const task = container.querySelector(`[data-task="${taskId}"]`)!;
      expect(task).toHaveAttribute('data-token', token);
      expect(dotBg(container, taskId)).not.toBe('');
    }
    expect(container.querySelector('.hg-legend')).toHaveTextContent('Legend');
    expect(container.querySelector('.hg-legend')).toHaveTextContent('Ghost');
    expect(container.querySelector('.hg-routing-legend')).toBeNull();
    expect(container.querySelector('[data-freshness="updated"]')).toHaveTextContent('Updated');
  });

  it('ticks elapsed time client-side and settles terminal freshness', () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-06-12T10:00:10Z'));
    const snapshot = fixture();
    const view = render(
      <InstanceGraphTab
        snapshot={snapshot}
        freshness={{ updatedAt: Date.now(), refreshing: false }}
      />,
      { wrapper: MemoryRouter },
    );
    expect(view.container.querySelector('[data-task="B"] [data-elapsed]')).toHaveTextContent(
      'Running · 10s',
    );

    act(() => {
      vi.advanceTimersByTime(1_000);
    });
    expect(view.container.querySelector('[data-task="B"] [data-elapsed]')).toHaveTextContent(
      'Running · 11s',
    );

    view.rerender(
      <InstanceGraphTab
        snapshot={{ ...snapshot, state: 'Completed' }}
        freshness={{ updatedAt: Date.now(), refreshing: false }}
      />,
    );
    expect(view.container.querySelector('[data-freshness="settled"]')).toHaveTextContent(
      'Settled · Completed',
    );
    vi.useRealTimers();
  });

  it('preserves camera and selection through stale recovery, then explains removed identity', async () => {
    const snapshot = fixture();
    const retry = vi.fn();
    const view = render(
      <InstanceGraphTab
        snapshot={snapshot}
        freshness={{ updatedAt: Date.now(), refreshing: false }}
      />,
      { wrapper: MemoryRouter },
    );

    fireEvent.click(view.container.querySelector('[data-task="B"]')!);
    fireEvent.click(screen.getByRole('button', { name: 'Zoom in' }));
    const viewport = view.container.querySelector('.hg-viewport')!;
    const camera = {
      scale: viewport.getAttribute('data-camera-scale'),
      x: viewport.getAttribute('data-camera-x'),
      y: viewport.getAttribute('data-camera-y'),
    };

    view.rerender(
      <InstanceGraphTab
        snapshot={snapshot}
        freshness={{
          updatedAt: Date.now() - 8_000,
          errorLabel: 'Network error',
          refreshing: false,
          onRetry: retry,
        }}
      />,
    );
    expect(view.container.querySelector('[data-freshness="stale"]')).toHaveTextContent(
      'Stale · Network error',
    );
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(retry).toHaveBeenCalledOnce();
    expect(screen.getByRole('complementary')).toHaveTextContent('Task instance ti-b');
    expect(viewport).toHaveAttribute('data-camera-scale', camera.scale);
    expect(viewport).toHaveAttribute('data-camera-x', camera.x);
    expect(viewport).toHaveAttribute('data-camera-y', camera.y);

    const recovered = {
      ...snapshot,
      task_instances: snapshot.task_instances.map((task) =>
        task.task_id === 'B' ? { ...task, state: 'Completed' } : task,
      ),
    } as InstanceSnapshot;
    view.rerender(
      <InstanceGraphTab
        snapshot={recovered}
        freshness={{ updatedAt: Date.now(), refreshing: false }}
      />,
    );
    expect(view.container.querySelector('[data-freshness="updated"]')).toHaveTextContent(
      'Updated',
    );
    expect(screen.getByRole('complementary')).toHaveTextContent('Task instance ti-b');
    expect(viewport).toHaveAttribute('data-camera-scale', camera.scale);

    const removed = {
      ...recovered,
      tasks: recovered.tasks.filter((task) => task.id !== 'B'),
      task_instances: recovered.task_instances.filter((task) => task.task_id !== 'B'),
      graph: {
        ...recovered.graph,
        nodes: recovered.graph.nodes.filter((node) => node.id !== 'B'),
        edges: recovered.graph.edges.filter(
          (edge) => !edge.sources.includes('B') && !edge.targets.includes('B'),
        ),
      },
    } as InstanceSnapshot;
    view.rerender(
      <InstanceGraphTab
        snapshot={removed}
        freshness={{ updatedAt: Date.now(), refreshing: false }}
      />,
    );
    expect(view.container.querySelector('[data-task="B"]')).toBeNull();
    expect(screen.queryByRole('complementary')).toBeNull();
    expect(
      await screen.findByText(
        'Selection cleared because refreshed graph no longer contains semantic identity.',
      ),
    ).toBeVisible();
    expect(screen.queryByRole('complementary')).toBeNull();
  });

  it('uses the canonical Task-kind view without occupying the lifecycle subline', () => {
    const snapshot = fixture();
    snapshot.tasks[0] = mkDef('A', 'A', 'RegularTask');
    snapshot.tasks[1] = mkDef('B', 'B', 'SensorTask');
    snapshot.tasks[2] = mkDef('C', 'C', 'ShadowTask');
    snapshot.tasks[3] = mkDef('D', 'D', 'FutureTask');
    snapshot.tasks[4] = { ...mkDef('E', 'E'), task_type: 'AddTask' };

    const { container } = renderTab(snapshot);
    expect(container.querySelector('[data-task="A"]')).toHaveAttribute(
      'data-task-kind',
      'RegularTask',
    );
    expect(container.querySelector('[data-task="D"]')).toHaveAttribute(
      'data-task-kind',
      'RegularTask',
    );
    expect(container.querySelector('[data-task="E"]')).toHaveAttribute(
      'data-task-kind',
      'invalid',
    );
    expect(container.querySelector('[data-task-kind-marker="SensorTask"]')).toHaveTextContent(
      'Sensor',
    );
    expect(container.querySelector('[data-task-kind-marker="ShadowTask"]')).toHaveTextContent(
      'Shadow',
    );
    expect(container.querySelector('[data-task="B"] [data-lifecycle-subline]')).toHaveTextContent(
      'Running',
    );
    expect(
      container.querySelector('[data-task="B"] [data-lifecycle-subline]'),
    ).not.toHaveTextContent('Sensor');
  });

  it('renders retained v0 and the canonical stitched marker for an applied Patch', () => {
    const snapshot = versionedFixture();
    const pristine = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={snapshot} selectedVersion={0} />
      </MemoryRouter>,
    );
    expect(pristine.container.querySelector('[data-task="A"]')).not.toBeNull();
    expect(pristine.container.querySelector('[data-task="E"]')).not.toBeNull();
    expect(pristine.container.querySelector('[data-task="B"]')).toBeNull();
    expect(pristine.queryByText(/no retained v0 snapshot/i)).toBeNull();
    expect(
      pristine.container.querySelector(
        '[data-patch-marker="1"][data-marker-emphasis="incoming"]',
      ),
    ).toBeNull();
    expect(
      pristine.container.querySelector(
        '[data-patch-marker="1"][data-marker-emphasis="outgoing"]',
      ),
    ).not.toBeNull();
    pristine.unmount();

    const patched = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={snapshot} selectedVersion={1} />
      </MemoryRouter>,
    );
    expect(patched.container.querySelector('[data-task="B"]')).not.toHaveAttribute(
      'data-added',
    );
    expect(patched.container.querySelector('[data-ghost-edge]')).toBeNull();
    const marker = patched.container.querySelector('[data-patch-marker="1"]');
    expect(marker).toHaveTextContent('v1');
    expect(
      marker?.querySelector('.patch-marker-seam .patch-marker-stitch'),
    ).toBeInTheDocument();
    expect(patched.container.querySelector('[data-patch-marker] svg')).toBeNull();
  });

  it('keeps the explicit unavailable state for a legacy history without v0', () => {
    const snapshot = versionedFixture();
    delete snapshot.version_snapshots!['0'];
    const legacy = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={snapshot} selectedVersion={0} />
      </MemoryRouter>,
    );
    expect(legacy.getByText(/no retained v0 snapshot/i)).toBeInTheDocument();
    expect(legacy.container.querySelector('[data-task]')).toBeNull();
  });

  it('freezes historical motion, duration, and gate waiting at the closing Patch', () => {
    const view = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={versionedFixture()} selectedVersion={0} />
      </MemoryRouter>,
    );
    const taskA = view.container.querySelector('[data-task="A"]')!;
    const gate = view.container.querySelector('[data-gate-state="Dispatched"]')!;

    expect(taskA).toHaveAttribute('data-state', 'in_progress');
    expect(taskA).toHaveAttribute('data-motion', 'none');
    expect(taskA).not.toHaveClass('running');
    expect(taskA.querySelector('[data-elapsed]')).toBeNull();
    expect(taskA.querySelector('[data-duration]')).toHaveTextContent('Running · 1h 0m');
    expect(taskA.querySelector('[data-duration]')).toHaveAttribute(
      'title',
      'Elapsed through the closing Patch',
    );
    expect(gate).not.toHaveClass('hg-gate-dispatched');
    expect(view.container.querySelector('[data-historical="true"]')).not.toBeNull();
  });

  it('renders later activity as an accessible neutral echo with its own Legend entry', () => {
    const view = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={versionedFixture()} selectedVersion={0} />
      </MemoryRouter>,
    );
    const taskE = view.container.querySelector('[data-task="E"]')!;
    const after = view.getByLabelText(
      'E: after this Instance version, transitioned to Running at 2026-08-23T13:05:00Z.',
    );

    expect(taskE).toHaveAttribute('data-state', 'never-minted');
    expect(taskE).toHaveAttribute('data-token', 'neutral');
    expect(after).toHaveAttribute('data-after-version', 'Running');
    expect(after).toHaveClass('hg-after-version');
    expect(view.getByText('After this Instance version')).toBeInTheDocument();
    expect(view.container.querySelector('[data-legend-state="after-version"]')).toHaveClass(
      'hg-leg-after',
    );
  });

  it('renders retained legacy topology with an honest unavailable lifecycle', () => {
    const snapshot = versionedFixture();
    snapshot.lifetime_evidence_availability = 'not_retained';
    snapshot.version_closures = {};
    const view = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={snapshot} selectedVersion={0} />
      </MemoryRouter>,
    );

    expect(view.getByText('Lifecycle at this version was not retained')).toBeInTheDocument();
    expect(view.container.querySelectorAll('[data-task]')).toHaveLength(2);
    expect(view.container.querySelector('[data-task="A"]')).toHaveAttribute(
      'data-state',
      'never-minted',
    );
    expect(view.container.querySelector('[data-task="A"]')).toHaveAttribute(
      'data-token',
      'neutral',
    );
    expect(view.container.querySelector('[data-after-version]')).toBeNull();
    expect(view.container.querySelector('[data-gate-state]')).toBeNull();
  });

  it('does not fall back from an unavailable Instance-version selection', () => {
    const view = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={versionedFixture()} selectedVersion={9} />
      </MemoryRouter>,
    );
    expect(view.getByText(/Instance version v9 is not present/i)).toBeInTheDocument();
    expect(view.container.querySelector('[data-task]')).toBeNull();
  });

  it('renders ordinary cancellation neutral and timeout cancellation destructive', () => {
    const ordinary = fixture();
    ordinary.task_instances[3] = mkTi('ti-d', 'D', 'Cancelled', 'User');
    const ordinaryView = renderTab(ordinary);
    const ordinaryNode = ordinaryView.container.querySelector('[data-task="D"]')!;
    expect(ordinaryNode).toHaveAttribute('data-state', 'cancelled');
    expect(ordinaryNode).toHaveAttribute('data-token', 'neutral');
    expect(ordinaryNode).toHaveAttribute('data-cancelled', 'true');
    expect(ordinaryNode).toHaveTextContent('Cancelled');
    ordinaryView.unmount();

    const timeout = fixture();
    timeout.task_instances[3] = mkTi('ti-d', 'D', 'Cancelled', 'Timeout');
    const timeoutView = renderTab(timeout);
    const timeoutNode = timeoutView.container.querySelector('[data-task="D"]')!;
    expect(timeoutNode).toHaveAttribute('data-state', 'timed_out');
    expect(timeoutNode).toHaveAttribute('data-token', 'destructive');
    expect(timeoutNode).toHaveAttribute('data-cancelled', 'true');
    expect(timeoutNode).toHaveTextContent('Timed out');
  });

  it('renders a never-minted task neutral, distinct from any active state', () => {
    const { container } = renderTab(fixture());
    const taskE = container.querySelector('[data-task="E"]')!;
    expect(taskE).toHaveAttribute('data-state', 'never-minted');
    expect(taskE).toHaveAttribute('data-token', 'neutral');
    const neutral = dotBg(container, 'E');
    expect(neutral).not.toBe(dotBg(container, 'A'));
    expect(neutral).not.toBe(dotBg(container, 'B'));
    expect(neutral).not.toBe(dotBg(container, 'C'));
  });

  // A Ghost is grounded without a minted task instance. GroundKind remains
  // exact text while the lifecycle wash stays neutral.
  function ghostFixture(): InstanceSnapshot {
    const ids = ['A', 'G', 'E'];
    return {
      id: 'wi',
      workflow_id: 'wf',
      name: 'ghost',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: [
          {
            id: 'A',
            kind: 'task',
            ground: 'success',
            grounded_at: '2026-06-12T10:00:00Z',
            ghost: false,
          },
          {
            id: 'G',
            kind: 'task',
            ground: 'success',
            grounded_at: '2026-06-12T10:01:00Z',
            ghost: true,
          },
          {
            id: 'E',
            kind: 'task',
            ground: 'pending',
            grounded_at: null,
            ghost: false,
          },
        ],
        edges: [
          { id: 'ag', sources: ['A'], targets: ['G'], kind: 'data', gates: [] },
          { id: 'ge', sources: ['G'], targets: ['E'], kind: 'data', gates: [] },
        ],
      },
      tasks: ids.map((id) => mkDef(id, id)),
      task_instances: [mkTi('ti-a', 'A', 'Completed')],
      routing_variables: {},
    } as unknown as InstanceSnapshot;
  }

  it('renders Ghost with neutral wash, dashed contour, and exact outcome', () => {
    const { container } = renderTab(ghostFixture());
    const ghost = container.querySelector('[data-task="G"]')!;
    expect(ghost).toHaveAttribute('data-ghost', 'true');
    expect(ghost).toHaveAttribute('data-state', 'ghost');
    expect(ghost).toHaveAttribute('data-token', 'neutral');
    expect(ghost).toHaveClass('ghost');
    expect(ghost).toHaveTextContent('Ghost · succeeded');
    expect(dotBg(container, 'G')).toBe(dotBg(container, 'E'));
    expect(container.querySelector('[data-task="A"]')).not.toHaveAttribute('data-ghost');
    expect(container.querySelector('[data-task="E"]')).not.toHaveAttribute('data-ghost');
    expect(container.querySelector('[data-task="E"]')).toHaveAttribute(
      'data-state',
      'never-minted',
    );
  });

  it('gives only running tasks the running motion channel', () => {
    const { container } = renderTab(fixture());
    expect(container.querySelector('[data-task="B"]')).toHaveAttribute(
      'data-motion',
      'running',
    );
    expect(container.querySelector('[data-task="B"]')).toHaveClass('running');
    expect(container.querySelector('[data-task="A"]')).toHaveAttribute(
      'data-motion',
      'none',
    );
    expect(container.querySelector('[data-task="A"]')).not.toHaveClass('running');
  });

  it('marks a dispatched gate with the loud-pulse class', () => {
    const { container } = renderTab(fixture());
    const gate = container.querySelector('[data-gate-state="Dispatched"]')!;
    expect(gate).toHaveClass('hg-gate-dispatched');
  });

  it.each([
    ['signal', 'Dispatched', mkSignalGate('Dispatched')],
    [
      'timer',
      'Satisfied',
      {
        ...mkSignalGate('Satisfied'),
        kind: 'timer',
        signal_id: null,
        signal_name: null,
        duration_secs: 30,
      },
    ],
    ['predicate', 'Rejected', mkPredicateGate('region', 'west', 'Rejected')],
    ['signal', 'Cancelled', mkSignalGate('Cancelled')],
  ])('preserves %s Gate type while layering %s state', (kind, state, gate) => {
    const snapshot = fixture();
    const graph = snapshot.graph as unknown as {
      edges: Array<{ gates: unknown[] }>;
    };
    graph.edges[2].gates = [gate];

    const { container } = renderTab(snapshot);
    const badge = container.querySelector(`[data-gate-kind="${kind}"]`) as HTMLElement;
    expect(badge).toHaveAttribute('data-gate-state', state);
    expect(badge).toHaveClass(`hg-gate-${kind}`);
    expect(badge).toHaveTextContent(state.toLowerCase());
    expect(badge.style.borderColor).toBe('');
    expect(badge.style.color).toBe('');
    expect(badge.style.background).not.toBe('');
  });

  it('statically brightens the frontier edge (completed → not-started)', () => {
    const { container } = renderTab(fixture());
    expect(container.querySelector('[data-edge="ae"]')).toHaveAttribute(
      'data-frontier',
      'true',
    );
    expect(container.querySelector('[data-edge="ab"]')).not.toHaveAttribute(
      'data-frontier',
    );
  });

  // A producer task (A declares routing var `x`) feeding a downstream predicate
  // gate (on edge `cd`) that reads `x` — the shared producer↔gate adjacency the
  // selection preview rides.
  function producerFixture(): InstanceSnapshot {
    const ids = ['A', 'B', 'C', 'D'];
    return {
      id: 'wi',
      workflow_id: 'wf',
      name: 'producer',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: ids.map((id) => ({
          id,
          kind: 'task',
          ground: 'pending',
          grounded_at: null,
        })),
        edges: [
          { id: 'ab', sources: ['A'], targets: ['B'], kind: 'data', gates: [] },
          { id: 'bc', sources: ['B'], targets: ['C'], kind: 'data', gates: [] },
          {
            id: 'cd',
            sources: ['C'],
            targets: ['D'],
            kind: 'data',
            gates: [mkPredicateGate('x')],
          },
        ],
      },
      tasks: ids.map((id) =>
        id === 'A'
          ? {
              ...mkDef('A', 'A'),
              routing_vars: [{ name: 'x', var_type: 'int' }],
            }
          : mkDef(id, id),
      ),
      task_instances: [],
      routing_variables: {},
    } as unknown as InstanceSnapshot;
  }

  it('previews the reading gate on hover of its producer task, and clears on mouse-leave', () => {
    const { container } = renderTab(producerFixture());
    const gateWrap = () => container.querySelector('[data-gate-edge="cd"]')!;
    const nodeA = container.querySelector('[data-task="A"]') as HTMLButtonElement;

    expect(gateWrap()).not.toHaveAttribute('data-active');

    fireEvent.mouseEnter(nodeA);
    expect(nodeA).toHaveAttribute('data-hovered', 'true');
    expect(gateWrap()).toHaveAttribute('data-active', 'true');
    expect(gateWrap()).toHaveClass('preview');
    expect(container.querySelector('[data-edge="bc"]')).not.toHaveAttribute(
      'data-active',
    );

    fireEvent.mouseLeave(nodeA);
    expect(nodeA).not.toHaveAttribute('data-hovered');
    expect(gateWrap()).not.toHaveAttribute('data-active');
  });

  it('operates a live predicate decision and arm without replacing traversal paint', () => {
    const targets = ['west', 'east', 'central'];
    const snapshot = {
      id: 'wi',
      workflow_id: 'wf',
      name: 'regional deploy',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: ['route', ...targets].map((id) => ({
          id,
          kind: 'task',
          ground: 'pending',
          grounded_at: null,
        })),
        edges: targets.map((target) => ({
          id: `to-${target}`,
          sources: ['route'],
          targets: [target],
          kind: 'data',
          gates: [
            mkPredicateGate(
              'region',
              target,
              target === 'east' ? 'Dispatched' : 'Idle',
            ),
          ],
        })),
      },
      tasks: [
        {
          ...mkDef('route', 'route'),
          routing_vars: [{ name: 'region', var_type: 'string' }],
        },
        ...targets.map((target) => mkDef(target, target)),
      ],
      task_instances: [],
      routing_variables: { region: { kind: 'string', value: 'east' } },
    } as unknown as InstanceSnapshot;

    const { container } = renderTab(snapshot);
    expect(
      container.querySelectorAll('[data-predicate-decision-routes="region"]'),
    ).toHaveLength(1);
    expect(container.querySelectorAll('path[data-decision-arm]')).toHaveLength(3);
    expect(container.querySelectorAll('[data-gate-edge]')).toHaveLength(0);
    expect(container.querySelector('[data-routing-alias="R1"]')).toHaveTextContent('R1');
    expect(container.querySelector('[data-gate-state="dispatched"]')).toHaveClass(
      'hg-gate-dispatched',
    );

    const arms = [...container.querySelectorAll('path[data-decision-arm]')];
    const geometry = arms.map((path) => path.getAttribute('d'));
    const paint = arms.map((path) => path.getAttribute('stroke'));

    fireEvent.click(container.querySelector('[data-decision="region"]')!);
    expect(arms.map((path) => path.getAttribute('stroke'))).toEqual(paint);
    expect(arms.every((path) => path.getAttribute('stroke-width') === '2.5')).toBe(
      true,
    );
    expect(arms.map((path) => path.getAttribute('d'))).toEqual(geometry);

    const decisionInspector = screen.getByRole('complementary', {
      name: /Selected Predicate decision R1/,
    });
    expect(decisionInspector).toHaveTextContent('Routing variableregion');
    expect(decisionInspector).toHaveTextContent('region == "east"');

    fireEvent.keyDown(
      container.querySelector(
        '[data-graph-focus-order][data-graph-subject="predicate-arm:to-east"]',
      )!,
      { key: ' ' },
    );
    expect(container.querySelector('path[data-decision-arm="east"]')).toHaveAttribute(
      'stroke-width',
      '2.5',
    );
    expect(container.querySelector('path[data-decision-arm="west"]')).toHaveAttribute(
      'stroke-width',
      '1.5',
    );
    expect(container.querySelector('[data-decision-arm-label="east"]')).toHaveAttribute(
      'data-gate-state',
      'dispatched',
    );
  });

  it('selects a minted Task without navigation and activates its existing destination explicitly', () => {
    const { container, getByTestId, getByRole } = render(
      <MemoryRouter initialEntries={['/start']}>
        <InstanceGraphTab snapshot={fixture()} />
        <LocationProbe />
      </MemoryRouter>,
    );
    const nodeA = container.querySelector('[data-task="A"]') as HTMLButtonElement;
    const geometry = nodeA.getAttribute('style');
    expect(nodeA).toHaveClass('hg-navigable');

    fireEvent.click(nodeA);
    expect(getByTestId('loc')).toHaveTextContent('/start');
    expect(nodeA).toHaveClass('sel', 'touched');
    expect(nodeA).toHaveAttribute('data-state', 'completed');
    expect(nodeA.getAttribute('style')).toBe(geometry);
    expect(
      getByRole('complementary', { name: /Selected A, Regular Task/ }),
    ).toHaveTextContent('StateCompletedExecutionTask instance ti-a');

    fireEvent.click(getByRole('button', { name: 'Open Task instance' }));
    expect(getByTestId('loc')).toHaveTextContent(
      '/workflows/wf/instances/wi/tasks/ti-a',
    );
  });

  it('selects a never-minted Task without exposing or following a destination', () => {
    const { container, getByTestId } = render(
      <MemoryRouter initialEntries={['/start']}>
        <InstanceGraphTab snapshot={fixture()} />
        <LocationProbe />
      </MemoryRouter>,
    );
    const nodeE = container.querySelector('[data-task="E"]') as HTMLButtonElement;
    expect(nodeE).not.toHaveClass('hg-navigable');

    fireEvent.click(nodeE);
    fireEvent.doubleClick(nodeE);

    expect(getByTestId('loc')).toHaveTextContent('/start');
    expect(
      screen.getByRole('complementary', { name: /Selected E, Regular Task/ }),
    ).toHaveTextContent('ExecutionNever minted');
    expect(screen.queryByRole('button', { name: 'Open Task instance' })).toBeNull();
  });

  it('shows a settled time-to-complete on a finished node, and no nix path anywhere', () => {
    const snapshot = fixture();
    (snapshot.task_instances as unknown as Record<string, unknown>[]).find(
      (task) => task.id === 'ti-a',
    )!.completed_at = '2026-06-12T10:01:04Z';
    const { container } = renderTab(snapshot);

    const duration = container.querySelector('[data-task="A"] [data-duration]');
    expect(duration).toHaveTextContent('Completed · 1m 4s');
    expect(container.querySelector('[data-task="A"] [data-elapsed]')).toBeNull();
    expect(container.querySelector('[data-task="B"] [data-elapsed]')).not.toBeNull();
    expect(container.querySelector('[data-task="B"] [data-duration]')).toBeNull();
    expect(container.querySelector('.hg-nix')).toBeNull();
  });

  // A 2-task loop lane whose members have each parked twice. A turn parks and
  // re-queues the same instance, so transitions into Parked record turns.
  function loopFixture(
    firstState = 'Running',
    firstCancelReason?: string,
    gateState = 'Dispatched',
  ): InstanceSnapshot {
    const parkTwice = [
      { from: 'Running', to: 'Parked', at: '2026-07-06T10:00:00Z' },
      { from: 'Parked', to: 'Queued', at: '2026-07-06T10:00:30Z' },
      { from: 'Running', to: 'Parked', at: '2026-07-06T10:01:00Z' },
      { from: 'Parked', to: 'Queued', at: '2026-07-06T10:01:30Z' },
    ];
    return {
      id: 'wi',
      workflow_id: 'wf',
      name: 'loop',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: [
          {
            id: 'L1',
            kind: 'task',
            ground: 'pending',
            grounded_at: null,
          },
          {
            id: 'L2',
            kind: 'task',
            ground: 'pending',
            grounded_at: null,
          },
        ],
        edges: [
          {
            id: 'entry',
            sources: ['n-start'],
            targets: ['L1'],
            kind: 'data',
            gates: [],
          },
          {
            id: 'fwd',
            sources: ['L1'],
            targets: ['L2'],
            kind: 'loop',
            gates: [mkPredicateGate('loop_control', 'continue', gateState)],
          },
          {
            id: 'back',
            sources: ['L2'],
            targets: ['L1'],
            kind: 'loop',
            gates: [mkPredicateGate('loop_control', 'continue')],
          },
          {
            id: 'done',
            sources: ['L1', 'L2'],
            targets: ['n-end'],
            kind: 'data',
            gates: [mkPredicateGate('loop_control', 'done')],
          },
        ],
      },
      tasks: [
        { ...mkDef('L1', 'L1'), routing_vars: ['loop_control'] },
        mkDef('L2', 'L2'),
      ],
      task_instances: [
        {
          ...mkTi('ti-l1', 'L1', firstState, firstCancelReason),
          transitions: parkTwice,
        },
        {
          ...mkTi(
            'ti-l2',
            'L2',
            firstState === 'Completed' ? 'Completed' : 'Queued',
          ),
          transitions: parkTwice,
        },
      ],
      routing_variables: {},
    } as unknown as InstanceSnapshot;
  }

  it('keeps live scalar Task state authoritative over a completed prior turn', () => {
    const snapshot = loopFixture('Parked');
    const active: LoopActivationSummary = {
      loop_id: 'R1',
      name: 'R1',
      activation_id: 'activation-current',
      parent_activation_id: null,
      replaces_activation_id: null,
      replaced_by_activation_id: null,
      entry_member_id: 'L1',
      current_member_id: 'L1',
      iteration: 2,
      max_iterations: 5,
      state: 'Running',
      failure_reason: null,
      terminal_provenance: null,
      current_child_activation_id: null,
      started_at: '2026-07-06T10:00:00Z',
      ended_at: null,
    };
    const loopHistory = {
      definitions: [
        {
          loop_id: 'R1',
          name: 'R1',
          parent_loop_id: null,
          entries: [],
          legacy_control_task_id: '',
          max_iterations: 5,
          members: [{ member: { TaskId: 'L1' } }, { member: { TaskId: 'L2' } }],
        },
      ],
      activations: [active],
      turns: [
        {
          turn_id: 'turn-1',
          completion_id: 'completion-1',
          loop_id: 'R1',
          activation_id: active.activation_id,
          parent_activation_id: null,
          iteration: 1,
          member_id: 'L1',
          member_kind: 'task',
          task_instance_id: 'ti-l1',
          attempt: 0,
          started_at: '2026-07-06T10:00:00Z',
          ended_at: '2026-07-06T10:00:30Z',
          outcome: 'Completed',
          emitted_control: 'Continue',
        },
      ],
      ignored_events: [],
      command_outcomes: [],
      activations_truncated: false,
      records_truncated: false,
    } as NonNullable<InstanceSnapshot['loop_history']>;
    snapshot.loop_history = loopHistory;

    const { container } = render(
      <InstanceGraphTab
        snapshot={snapshot}
        loopHistory={loopHistory}
        loopSelection={{
          mode: 'follow-current',
          selected: active,
          lineage: [active],
          invalidRequested: false,
          needsMoreHistory: false,
        }}
      />,
      { wrapper: MemoryRouter },
    );

    expect(container.querySelector('[data-task="L1"]')).toHaveAttribute(
      'data-state',
      'parked',
    );
  });

  it('paints one current segment and operates the complete live Loop lane', () => {
    const { container } = renderTab(loopFixture());

    const lane = container.querySelector('[data-loop-lane="back"]')!;
    expect(lane).toHaveAttribute('data-loop-silhouette', 'italic-ellipse');
    expect(lane.querySelectorAll('[data-loop-segment]')).toHaveLength(2);
    expect(lane.querySelector('[data-loop-segment="fwd"]')).toHaveAttribute(
      'data-current-segment',
      'true',
    );
    expect(lane.querySelector('[data-loop-segment="fwd"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--info))',
    );
    expect(lane.querySelector('[data-loop-segment="back"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--warning) / .7)',
    );
    expect(
      container.querySelectorAll('[data-gate-edge="fwd"], [data-gate-edge="back"]'),
    ).toHaveLength(0);
    expect(container.querySelector('[data-loop-control-fact="back"]')).toHaveTextContent(
      '↻ R1 · turn 2',
    );
    expect(container.querySelector('[data-loop-done="back"]')).toHaveTextContent(
      'R1done',
    );

    fireEvent.click(container.querySelector('[data-loop-hit="back"]')!);
    expect(lane.querySelector('[data-loop-segment="fwd"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--info))',
    );
    expect(lane.querySelector('[data-loop-segment="back"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--warning) / .7)',
    );
    expect(lane.querySelector('[data-loop-segment="back"]')).toHaveAttribute(
      'stroke-width',
      '2',
    );
    expect(container.querySelector('[data-task="L1"]')).toHaveAttribute(
      'data-state',
      'in_progress',
    );

    const loopInspector = screen.getByRole('complementary', {
      name: /Selected Loop lane R1/,
    });
    expect(loopInspector).toHaveTextContent('Ordered participantsL1, L2');
    expect(loopInspector).toHaveTextContent('Turn2');
  });

  it.each([
    ['Completed', undefined, 'done'],
    ['Failed', undefined, 'failed'],
    ['Cancelled', undefined, 'cancelled'],
    ['Cancelled', 'Timeout', 'timed out'],
  ])('settles %s / %s as %s without a terminal route', (state, reason, expected) => {
    const { container } = renderTab(loopFixture(state, reason, 'Idle'));
    const fact = container.querySelector('[data-loop-control-fact="back"]')!;

    expect(fact).toHaveAttribute('data-loop-terminal', expected);
    expect(fact).toHaveTextContent(`R1 · ${expected} · turn 2`);
    expect(container.querySelector('[data-loop-fail]')).toBeNull();
    expect(container.querySelector('[data-current-segment]')).toBeNull();
  });

  it('renders the canonical Patch marker with complete non-colour detail and keyboard activation', async () => {
    const user = userEvent.setup();
    let activatedVersion: number | undefined;
    const { container } = render(
      <MemoryRouter>
        <InstanceGraphTab
          snapshot={versionedFixture()}
          onActivatePatch={(version) => {
            activatedVersion = version;
          }}
        />
      </MemoryRouter>,
    );
    const marker = container.querySelector(
      '[data-patch-marker="1"]',
    ) as HTMLButtonElement;

    expect(marker).toHaveAttribute('data-patch-key', 'patch-1');
    expect(marker).toHaveAttribute('data-marker-emphasis', 'incoming');
    expect(marker).toHaveAttribute('data-marker-anchor', 'edge');
    expect(marker).toHaveAccessibleName(
      /resulting Instance version v1.*Provenance: external.*Applied: 2026-08-23T12:00:00Z.*Reason not provided.*Affected regions: 1/i,
    );

    marker.focus();
    await user.keyboard('{Enter}');
    expect(activatedVersion).toBe(1);
  });

  it('uses a baseline for v0 and a faint dashed outgoing Patch marker at its boundary', () => {
    const { container } = render(
      <MemoryRouter>
        <InstanceGraphTab snapshot={versionedFixture()} selectedVersion={0} />
      </MemoryRouter>,
    );
    const baseline = container.querySelector(
      '[data-tl-version="0"] .instance-version-baseline',
    );
    const outgoing = container.querySelector(
      '[data-patch-marker="1"][data-marker-emphasis="outgoing"]',
    );

    expect(baseline).toBeInTheDocument();
    expect(
      container.querySelector('[data-tl-version="1"] .patch-marker-glyph'),
    ).toBeInTheDocument();
    expect(outgoing).toHaveAttribute('data-patch-key', 'patch-1');
    expect(outgoing).toHaveClass('is-outgoing');
    expect(outgoing?.querySelector('.patch-marker-glyph')).toHaveClass('is-outgoing');
    expect(outgoing?.querySelector('svg')).toBeNull();
  });
});
