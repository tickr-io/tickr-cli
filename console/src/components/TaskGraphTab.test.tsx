import { describe, it, expect } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';
import { TaskGraphTab } from './TaskGraphTab';

// Plain 1→1, a multi-source hyperedge, a signal-gated edge, and a predicate
// gate reading routing var `rvar` produced by task A. Guards the renderer +
// dagre integration; per-case correctness lives in the model tests. Gate
// payloads use the REAL wire variants (SignalReceived / PredicateHolds).
const definition = {
  tasks: [
    {
      id: 'A',
      name: 'a',
      task_type: 'RegularTask',
      nix_expression_path: 'p#a',
      routing_vars: ['rvar'],
    },
    { id: 'B', name: 'b', task_type: 'SensorTask', nix_expression_path: 'p#b' },
    { id: 'C', name: 'c', task_type: 'ShadowTask', nix_expression_path: 'p#c' },
    { id: 'D', name: 'd', nix_expression_path: 'p#d' },
  ],
  task_graph: {
    edges: {
      e1: { id: 'e1', sources: ['A'], targets: ['B'], gates: [] },
      e2: { id: 'e2', sources: ['B', 'C'], targets: ['D'], gates: [] },
      e3: {
        id: 'e3',
        sources: ['A'],
        targets: ['C'],
        gates: [{ SignalReceived: { signal_name: 's', state: 'Idle', transitions: [] } }],
      },
      e4: {
        id: 'e4',
        sources: ['C'],
        targets: ['D'],
        gates: [
          {
            PredicateHolds: {
              routing_var: 'rvar',
              op: 'Eq',
              value: { String: 'go' },
              state: 'Idle',
              transitions: [],
            },
          },
        ],
      },
    },
  },
};

describe('TaskGraphTab', () => {
  it('renders static identity, canonical kind markers, and no runtime paint', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    expect(container.querySelectorAll('[data-task]')).toHaveLength(4);
    expect(container.querySelector('[data-junction="e2"]')).toBeTruthy();
    expect(container.querySelector('[data-gate-kind="signal"]')).toBeTruthy();
    expect(container.querySelector('[data-gate-kind="predicate"]')).toBeTruthy();
    expect(container.querySelector('[data-routing-alias="R1"]')).toHaveAttribute(
      'title',
      'routing variable R1 — rvar',
    );
    expect(container.querySelector('.hg-nix')).toBeNull();
    expect(container.querySelector('.hg-subline')).toBeNull();
    expect(container.querySelector('[data-state]')).toBeNull();
    expect(container.querySelector('[data-motion]')).toBeNull();
    expect(container.querySelector('.hg-fill')).toBeNull();
    expect(container.querySelector('[data-task="A"]')).toHaveAttribute(
      'data-task-kind',
      'RegularTask',
    );
    expect(container.querySelector('[data-task="D"]')).toHaveAttribute(
      'data-task-kind',
      'RegularTask',
    );
    expect(container.querySelector('[data-task-kind-marker="SensorTask"]')).toHaveTextContent(
      'Sensor',
    );
    expect(container.querySelector('[data-task-kind-marker="ShadowTask"]')).toHaveTextContent(
      'Shadow',
    );
    expect(container.querySelectorAll('[data-task-kind-marker="RegularTask"]')).toHaveLength(0);
    const legend = container.querySelector('.hg-legend');
    expect(legend).toHaveTextContent('Legend');
    expect(legend).toHaveTextContent('R1');
    expect(legend).toHaveTextContent('rvar');
    expect(container.querySelector('[data-freshness]')).toBeNull();
    expect(screen.queryByText(/bipartite/i)).toBeNull();
    expect(screen.queryByRole('switch')).toBeNull();
    for (const route of container.querySelectorAll('[data-route-style="solid"]')) {
      expect(route).not.toHaveAttribute('stroke-dasharray');
      expect(route).toHaveAttribute('marker-end');
    }
    for (const chevron of container.querySelectorAll('marker path')) {
      expect(chevron).toHaveAttribute('fill', 'none');
    }
  });

  it('keeps camera transforms explicit and leaves semantic geometry unchanged', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    const viewport = container.querySelector('.hg-viewport') as HTMLElement;
    const tasks = [...container.querySelectorAll('[data-task]')].map((task) => ({
      id: task.getAttribute('data-task'),
      left: (task as HTMLElement).style.left,
      top: (task as HTMLElement).style.top,
    }));

    expect(viewport).toHaveAttribute('data-camera-scale', '1');
    fireEvent.click(container.querySelector('[data-task="A"]')!);
    expect(viewport).toHaveAttribute('data-camera-scale', '1');

    const fitSelection = screen.getByRole('button', { name: 'Fit selection' });
    expect(fitSelection).toBeEnabled();
    fireEvent.click(screen.getByRole('button', { name: 'Zoom in' }));
    expect(Number(viewport.getAttribute('data-camera-scale'))).toBeGreaterThan(1);
    fireEvent.click(screen.getByRole('button', { name: /Fit \/ Reset/ }));
    expect(viewport).toHaveAttribute('data-camera-scale', '1');
    fireEvent.click(fitSelection);

    expect([...container.querySelectorAll('[data-task]')].map((task) => ({
      id: task.getAttribute('data-task'),
      left: (task as HTMLElement).style.left,
      top: (task as HTMLElement).style.top,
    }))).toEqual(tasks);
  });

  it('does not coerce corrupt AddTask wire kind to Regular', () => {
    const corrupt = {
      tasks: [
        { id: 'A', name: 'bad kind', task_type: 'AddTask', nix_expression_path: 'p#a' },
      ],
      task_graph: { edges: {} },
    };
    const { container } = render(<TaskGraphTab definition={corrupt} />);
    expect(container.querySelector('[data-task="A"]')).toHaveAttribute(
      'data-task-kind',
      'invalid',
    );
    expect(container.querySelector('[data-task="A"] [data-task-kind-marker]')).toBeNull();
    expect(screen.getByRole('status')).toHaveTextContent('corrupt legacy Task kind AddTask');
  });

  it('highlights the predicate gate reading a routing var when its producer is selected', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    fireEvent.click(container.querySelector('[data-task="A"]')!);
    // e4's predicate reads A's routing var → its edge stays lit; an unrelated
    // hyperedge segment (e2, not touching A) dims.
    const e4 = container.querySelector('[data-edge="e4"]')!;
    const e2seg = container.querySelector('[data-edge="e2:j->D"]')!;
    expect(e4.getAttribute('stroke-opacity')).toBe('1');
    expect(e2seg.getAttribute('stroke-opacity')).toBe('0.3');
  });

  it('operates an ordinary route through its enlarged shared hit path', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    const route = container.querySelector('[data-edge="e1"]')!;
    const geometry = route.getAttribute('d');
    fireEvent.click(container.querySelector('[data-hit-path="e1"]')!);
    expect(route).toHaveAttribute('stroke', 'hsl(var(--primary))');
    expect(route).toHaveAttribute('d', geometry);
    expect(screen.getByRole('complementary', { name: /Selected Ordinary route e1/ }))
      .toHaveTextContent('Route e1');

    const focusProxy = container.querySelector(
      '[data-graph-focus-order][data-graph-subject="route:e1"]',
    )!;
    fireEvent.keyDown(focusProxy, { key: 'Enter' });
    expect(route).toHaveAttribute('stroke', 'hsl(var(--muted-foreground) / .45)');
    expect(route).toHaveAttribute('d', geometry);
    expect(screen.queryByRole('complementary')).toBeNull();
  });

  it('shares one authored semantic focus order, inspector, replacement, and dismissal contract', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    const focusSubjects = [...container.querySelectorAll<HTMLElement>('[data-graph-focus-order]')];
    expect(focusSubjects.length).toBeGreaterThan(4);
    expect(focusSubjects.map((subject) => Number(subject.dataset.graphFocusOrder)))
      .toEqual(focusSubjects.map((_, index) => index + 1));
    expect(focusSubjects[0]).toHaveAttribute('aria-label', 'a, Regular Task');

    const gateFocus = container.querySelector<HTMLElement>(
      '[data-graph-focus-order][data-graph-subject="gate:e3:gate:0"]',
    )!;
    fireEvent.focus(gateFocus);
    expect(container.querySelector('[data-graph-subject="gate:e3:gate:0"].hg-gate-target'))
      .toHaveClass('kbd');
    fireEvent.keyDown(gateFocus, { key: ' ' });
    expect(screen.getByRole('complementary', { name: /signal Gate/ }))
      .toHaveTextContent('SourceaTargetc');

    fireEvent.click(container.querySelector('[data-task="B"]')!);
    expect(screen.getAllByRole('complementary')).toHaveLength(1);
    expect(screen.getByRole('complementary')).toHaveTextContent('TaskbIdentityB');
    expect(screen.queryByRole('button', { name: 'Open Task instance' })).toBeNull();

    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByRole('complementary')).toBeNull();
    fireEvent.click(container.querySelector('[data-task="A"]')!);
    fireEvent.pointerDown(document.body);
    expect(screen.queryByRole('complementary')).toBeNull();
  });

  it('replaces a gated HyperEdge junction dot with every authored Gate badge', () => {
    const gated = {
      tasks: ['A', 'B', 'C'].map((id) => ({ id, name: id, nix_expression_path: `p#${id}` })),
      task_graph: {
        edges: {
          many: {
            id: 'many',
            sources: ['A'],
            targets: ['B', 'C'],
            gates: [
              { SignalReceived: { signal_name: 'ready' } },
              { TimerElapsed: { duration_secs: 30 } },
              { PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'west' } } },
            ],
          },
        },
      },
    };
    const { container } = render(<TaskGraphTab definition={gated} />);
    const junction = container.querySelector('[data-junction="many"]')!;
    expect(junction.querySelector('.hg-jdot')).toBeNull();
    expect(junction.querySelectorAll('[data-gate-kind]')).toHaveLength(3);
    expect(junction.querySelector('[data-gate-kind="signal"]')).toBeTruthy();
    expect(junction.querySelector('[data-gate-kind="timer"]')).toBeTruthy();
    expect(junction.querySelector('[data-gate-kind="predicate"]')).toBeTruthy();
    fireEvent.click(junction);
    expect(screen.getByRole('complementary', { name: /Selected HyperEdge many/ }))
      .toHaveTextContent('SourceATargetB, C');
    fireEvent.click(
      junction.querySelector('[data-graph-subject="gate:many:gate:1"]')!,
    );
    expect(screen.getAllByRole('complementary')).toHaveLength(1);
    expect(screen.getByRole('complementary', { name: /timer Gate/ }))
      .toHaveTextContent('Gate30s');
  });

  it('shows an empty state when there are no tasks', () => {
    render(<TaskGraphTab definition={{ tasks: [], task_graph: { edges: {} } }} />);
    expect(screen.getByText('No task graph to display.')).toBeInTheDocument();
  });

  // The fold paths were previously never executed under any test — a broken
  // fold was indistinguishable from a working one (the ring-fold audit's core
  // finding). These two tests render each fold and assert its output reaches
  // the DOM.

  it('folds a ≥5 serial spine into a serpentine whose connector paths reach the DOM', () => {
    const ids = ['T1', 'T2', 'T3', 'T4', 'T5', 'T6'];
    const chain = {
      tasks: ids.map((id) => ({ id, name: id, nix_expression_path: `p#${id}` })),
      task_graph: {
        edges: Object.fromEntries(
          ids.slice(0, -1).map((id, i) => [
            `e${i}`,
            { id: `e${i}`, sources: [id], targets: [ids[i + 1]], gates: [] },
          ]),
        ),
      },
    };
    const { container } = render(<TaskGraphTab definition={chain} />);
    const serp = [...container.querySelectorAll('path[data-serp-kind]')];
    expect(serp).toHaveLength(5); // every intra-chain connector drawn by the fold
    const kinds = serp.map((p) => p.getAttribute('data-serp-kind'));
    expect(kinds).toContain('turn-r'); // the spine actually wrapped
    expect(kinds).toContain('h-rl'); // and drew a right-to-left row
  });

  it('renders and operates a clean three-participant Loop as one triangular lane', () => {
    const loopGate = (value: 'continue' | 'done') => ({
      PredicateHolds: {
        routing_var: 'loop_control',
        op: 'Eq',
        value: { String: value },
        state: 'Idle',
        transitions: [],
      },
    });
    const loopDef = {
      tasks: [
        {
          id: 'judge',
          name: 'judge',
          nix_expression_path: 'p#judge',
          routing_vars: ['loop_control'],
        },
        { id: 'grilly', name: 'grilly', nix_expression_path: 'p#grilly' },
        { id: 'griller', name: 'griller', nix_expression_path: 'p#griller' },
      ],
      task_graph: {
        start: 'start-node',
        end: 'end-node',
        edges: {
          entry: { id: 'entry', sources: ['start-node'], targets: ['judge'], gates: [] },
          l0: {
            id: 'l0',
            sources: ['judge'],
            targets: ['grilly'],
            gates: [loopGate('continue')],
            kind: 'Loop',
          },
          l1: {
            id: 'l1',
            sources: ['grilly'],
            targets: ['griller'],
            gates: [loopGate('continue')],
            kind: 'Loop',
          },
          l2: {
            id: 'l2',
            sources: ['griller'],
            targets: ['judge'],
            gates: [loopGate('continue')],
            kind: 'Loop',
          },
          done: {
            id: 'done',
            sources: ['judge', 'grilly', 'griller'],
            targets: ['end-node'],
            gates: [loopGate('done')],
            kind: 'Data',
          },
        },
      },
    };
    const { container } = render(<TaskGraphTab definition={loopDef} />);

    const lane = container.querySelector('[data-loop-lane="l2"]')!;
    expect(lane.getAttribute('data-loop-silhouette')).toBe('triangle');
    expect(lane.querySelectorAll('[data-loop-segment]')).toHaveLength(3);
    expect(container.querySelectorAll('[data-gate-edge^="l"]')).toHaveLength(0);
    expect(container.querySelector('[data-loop-control-fact="l2"]')).toHaveTextContent('↻ R1');
    expect(container.querySelector('[data-loop-done="l2"]')).toHaveTextContent('R1done');
    expect(container.querySelector('[data-task="judge"] [class~="hg-var"]')).toBeNull();

    fireEvent.keyDown(
      container.querySelector('[data-graph-focus-order][data-graph-subject="loop-lane:l2"]')!,
      { key: 'Enter' },
    );
    for (const segment of lane.querySelectorAll('[data-loop-segment]')) {
      expect(segment.getAttribute('stroke')).toBe('hsl(var(--warning) / .7)');
      expect(segment.getAttribute('stroke-width')).toBe('2');
    }
    const loopInspector = screen.getByRole('complementary', { name: /Selected Loop lane R1/ });
    expect(loopInspector).toHaveTextContent('Ordered participants');
    expect(loopInspector).toHaveTextContent('judge, grilly, griller');
    expect(container.querySelector('[data-loop-control-fact="l2"]')?.closest('button'))
      .toBeNull();
  });

  it('fails closed to ordinary gated topology with an external diagnostic', () => {
    const malformed = {
      tasks: [
        {
          id: 'A',
          name: 'A',
          nix_expression_path: 'p#A',
          routing_vars: ['loop_control'],
        },
        { id: 'B', name: 'B', nix_expression_path: 'p#B' },
      ],
      task_graph: {
        edges: {
          ab: { id: 'ab', sources: ['A'], targets: ['B'], gates: [], kind: 'Loop' },
          ba: { id: 'ba', sources: ['B'], targets: ['A'], gates: [], kind: 'Loop' },
        },
      },
    };
    const { container } = render(<TaskGraphTab definition={malformed} />);

    expect(container.querySelector('[data-loop-lane]')).toBeNull();
    expect(container.querySelector('[data-route-style="legacy-loop"]')).toBeNull();
    expect(screen.getByText(/Legacy Loop projection rejected/)).toBeInTheDocument();
  });

  it('renders and operates an exclusive predicate fork as one real routed decision', () => {
    const branch = {
      tasks: [
        { id: 'route', name: 'route', nix_expression_path: 'p#route', routing_vars: ['region'] },
        { id: 'west', name: 'deploy west', nix_expression_path: 'p#west' },
        { id: 'east', name: 'deploy east', nix_expression_path: 'p#east' },
        { id: 'central', name: 'deploy central', nix_expression_path: 'p#central' },
      ],
      task_graph: {
        edges: Object.fromEntries(
          ['west', 'east', 'central'].map((value) => [
            `to-${value}`,
            {
              id: `to-${value}`,
              sources: ['route'],
              targets: [value],
              gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: value } } }],
            },
          ]),
        ),
      },
    };

    const { container } = render(<TaskGraphTab definition={branch} />);
    expect(container.querySelectorAll('[data-predicate-decision-routes="region"]')).toHaveLength(1);
    expect(container.querySelectorAll('path[data-decision-arm]')).toHaveLength(3);
    expect(container.querySelectorAll('[data-decision-arm-label]')).toHaveLength(3);
    expect(container.querySelectorAll('[data-gate-kind="predicate"]')).toHaveLength(0);
    expect(container.querySelector('[data-routing-alias="R1"]')).toHaveTextContent('R1');
    expect(container.querySelector('[title="region == \\"west\\""]')).toBeTruthy();
    expect(screen.queryByLabelText('Routing variable aliases')).toBeNull();

    fireEvent.click(container.querySelector('[data-decision="region"]')!);
    expect(
      [...container.querySelectorAll('path[data-decision-arm]')]
        .every((path) => path.getAttribute('stroke') === 'hsl(var(--primary))'),
    ).toBe(true);

    fireEvent.click(container.querySelector('[data-decision-arm-label="west"]')!);
    expect(container.querySelector('path[data-decision-arm="west"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--primary))',
    );
    expect(container.querySelector('path[data-decision-arm="east"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--muted-foreground) / .55)',
    );

    fireEvent.keyDown(
      container.querySelector(
        '[data-graph-focus-order][data-graph-subject="predicate-arm:to-east"]',
      )!,
      { key: 'Enter' },
    );
    expect(container.querySelector('path[data-decision-arm="east"]')).toHaveAttribute(
      'stroke',
      'hsl(var(--primary))',
    );
  });

  it('composes a decision rail with independently folded long branch arms', () => {
    const armIds = (prefix: string) =>
      Array.from({ length: 5 }, (_, index) => `${prefix}${index + 1}`);
    const a = armIds('a');
    const b = armIds('b');
    const tasks = ['route', ...a, ...b, 'join'];
    const linearEdges = (ids: string[]) =>
      ids.slice(0, -1).map((id, index) => [
        `${id}-${ids[index + 1]}`,
        { id: `${id}-${ids[index + 1]}`, sources: [id], targets: [ids[index + 1]], gates: [] },
      ]);
    const branched = {
      tasks: tasks.map((id) => ({
        id,
        name: id,
        nix_expression_path: `p#${id}`,
        ...(id === 'route' ? { routing_vars: ['region'] } : {}),
      })),
      task_graph: {
        edges: Object.fromEntries([
          [
            'route-a',
            {
              id: 'route-a',
              sources: ['route'],
              targets: ['a1'],
              gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'a' } } }],
            },
          ],
          [
            'route-b',
            {
              id: 'route-b',
              sources: ['route'],
              targets: ['b1'],
              gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'b' } } }],
            },
          ],
          ...linearEdges(a),
          ...linearEdges(b),
          ['a-join', { id: 'a-join', sources: ['a5'], targets: ['join'], gates: [] }],
          ['b-join', { id: 'b-join', sources: ['b5'], targets: ['join'], gates: [] }],
        ]),
      },
    };

    const { container } = render(<TaskGraphTab definition={branched} />);
    expect(container.querySelectorAll('[data-predicate-decision-routes="region"]')).toHaveLength(1);
    expect(container.querySelectorAll('path[data-serp-kind]')).toHaveLength(8);
    expect(container.querySelector('[data-task="route"]')).toBeTruthy();
    expect(container.querySelector('[data-task="join"]')).toBeTruthy();
  });
});
