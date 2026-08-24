import { describe, it, expect } from 'vitest';
import { buildInstanceGraphModel } from './instanceGraph';
import type { InstanceSnapshot } from '@/api/client';

function mkDef(
  id: string,
  name: string,
  routingVars: Array<{ name: string; var_type: string }> = [],
) {
  return {
    id,
    name,
    task_type: 'regular',
    max_attempts: 1,
    timeout_secs: null,
    nix_expression_path: `/nix#${name}`,
    inputs: [],
    outputs: [],
    secrets: [],
    routing_vars: routingVars,
    emits: [],
  };
}

function mkTi(id: string, taskId: string, state: string) {
  return {
    id,
    task_instance_code: `TI-${id}`,
    task_id: taskId,
    name: taskId,
    task_type: 'regular',
    state,
    executor_id: null,
    attempt: 0,
    started_at: null,
    completed_at: null,
    transitions: [],
  };
}

function mkEdge(id: string, from: string, to: string, kind: string) {
  return { id, sources: [from], targets: [to], kind, gates: [] };
}
function mkLoopGate(value: 'continue' | 'done') {
  return {
    kind: 'predicate',
    state: 'Idle',
    signal_id: null,
    signal_name: null,
    predicate: `loop_control == ${JSON.stringify(value)}`,
    captures: [],
    routing_var: 'loop_control',
    op: '==',
    value: { kind: 'string', value },
    timeout_secs: null,
    duration_secs: null,
    transitions: [],
  };
}


/** A complete compiled 3-task legacy Loop, with caller-ordered ring edges. */
function ring(edgeOrder: Array<{ id: string; from: string; to: string }>): InstanceSnapshot {
  const ids = ['A', 'B', 'C'];
  return {
    id: 'wi',
    workflow_id: 'wf',
    name: 'ring',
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
        mkEdge('entry', 'n-start', 'A', 'data'),
        ...edgeOrder.map((edge) => ({
          ...mkEdge(edge.id, edge.from, edge.to, 'loop'),
          gates: [mkLoopGate('continue')],
        })),
        {
          id: 'done',
          sources: ids,
          targets: ['n-end'],
          kind: 'data',
          gates: [mkLoopGate('done')],
        },
      ],
    },
    tasks: ids.map((id, index) =>
      mkDef(
        id,
        id,
        index === 0 ? [{ name: 'loop_control', var_type: 'string' }] : [],
      )
    ),
    task_instances: [],
    routing_variables: {},
  } as unknown as InstanceSnapshot;
}

describe('buildInstanceGraphModel — single-ring loop layout', () => {
  const closed = [
    { id: 'ab', from: 'A', to: 'B' },
    { id: 'bc', from: 'B', to: 'C' },
    { id: 'ca', from: 'C', to: 'A' },
  ];

  it('yields THE SAME arced back-edge and N−1 forward steps regardless of edge order', () => {
    for (const order of [closed, [...closed].reverse(), [closed[2], closed[0], closed[1]]]) {
      const model = buildInstanceGraphModel(ring(order));
      const loops = model.edges.filter((e) => e.isLoop);
      const arcs = loops.filter((e) => e.loopArc);
      const forward = loops.filter((e) => !e.loopArc);
      // Authored order and the real ingress fix A as the top-apex entry.
      expect(arcs.map((arc) => arc.id)).toEqual(['ca']);
      expect(forward).toHaveLength(2);
      expect(model.ringLanes).toEqual([
        expect.objectContaining({
          id: 'ca',
          members: ['A', 'B', 'C'],
          edgeIds: ['ab', 'bc', 'ca'],
          backEdgeId: 'ca',
          producerId: 'A',
          doneEdgeId: 'done',
        }),
      ]);
      // the forward steps are fed into the layout; the arc is kept out of it.
      expect(model.layout.edges.filter((le) => arcs.some((a) => a.from === le.from && a.to === le.to))).toHaveLength(0);
    }
  });
});

describe('buildInstanceGraphModel — authored task order', () => {
  it('uses the snapshot list for normalization even when graph and runtime orders differ', () => {
    const snap = ring([]);
    snap.tasks = [mkDef('C', 'zeta'), mkDef('A', 'alpha'), mkDef('B', 'middle')];
    snap.graph.nodes = [
      { id: 'B', code: 'B', kind: 'task', ground: 'pending', grounded_at: null },
      { id: 'C', code: 'C', kind: 'task', ground: 'pending', grounded_at: null },
      { id: 'A', code: 'A', kind: 'task', ground: 'pending', grounded_at: null },
    ];
    snap.task_instances = [
      mkTi('runtime-a', 'A', 'Completed'),
      mkTi('runtime-c', 'C', 'Completed'),
      mkTi('runtime-b', 'B', 'Completed'),
    ];

    const model = buildInstanceGraphModel(snap);
    expect(model.tasks.map((task) => task.id)).toEqual(['C', 'A', 'B']);
    expect(model.layout.nodes).toEqual(['C', 'A', 'B']);
  });

  it('diagnoses a graph Task absent from authored order without minting it', () => {
    const snap = ring([]);
    snap.graph.nodes.push({
      id: 'missing',
      code: 'MISS',
      kind: 'task',
      ground: 'pending',
      grounded_at: null,
    });
    const model = buildInstanceGraphModel(snap);
    expect(model.diagnostics).toContainEqual(expect.objectContaining({
      code: 'missing-reference',
      subject: 'hypernode',
      subjectId: 'missing',
    }));
    expect(model.tasks.some((task) => task.id === 'missing')).toBe(false);
  });
});

describe('buildInstanceGraphModel — frontier edges', () => {
  it('marks a grounded-success source → not-started target as frontier', () => {
    const snap = {
      id: 'wi',
      workflow_id: 'wf',
      name: 'frontier',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: [
          { id: 'A', kind: 'task', ground: 'success', grounded_at: null },
          { id: 'B', kind: 'task', ground: 'pending', grounded_at: null },
          { id: 'C', kind: 'task', ground: 'pending', grounded_at: null },
        ],
        edges: [mkEdge('ab', 'A', 'B', 'data'), mkEdge('bc', 'B', 'C', 'data')],
      },
      tasks: [mkDef('A', 'A'), mkDef('B', 'B'), mkDef('C', 'C')],
      // A completed; B & C never minted.
      task_instances: [mkTi('ti-a', 'A', 'Completed')],
      routing_variables: {},
    } as unknown as InstanceSnapshot;

    const model = buildInstanceGraphModel(snap);
    const ab = model.edges.find((e) => e.id === 'ab')!;
    const bc = model.edges.find((e) => e.id === 'bc')!;
    expect(ab.frontier).toBe(true); // completed → never-minted
    expect(bc.frontier).toBeUndefined(); // source never started
  });
});

describe('buildInstanceGraphModel — fork arms + barrier join', () => {
  // A fork after anchor A into two arms (F1, F2) rejoining at B renders as an
  // ungated fan-out (A→F1, A→F2 plain edges) plus a barrier-join HyperEdge
  // ({F1,F2}→B) — a multi-source edge the builder renders as a fan-in junction,
  // which is how the join reads legibly on the page.
  it('renders parallel arms and the barrier join as a fan-in junction', () => {
    const snap = {
      id: 'wi',
      workflow_id: 'wf',
      name: 'fork',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: ['A', 'F1', 'F2', 'B'].map((id) => ({
          id,
          kind: 'task',
          ground: 'pending',
          grounded_at: null,
        })),
        edges: [
          mkEdge('a-f1', 'A', 'F1', 'control'),
          mkEdge('a-f2', 'A', 'F2', 'control'),
          // The barrier: both arm tails feed B in one HyperEdge.
          { id: 'join', sources: ['F1', 'F2'], targets: ['B'], kind: 'control', gates: [] },
        ],
      },
      tasks: ['A', 'F1', 'F2', 'B'].map((id) => mkDef(id, id)),
      task_instances: [],
      routing_variables: {},
    } as unknown as InstanceSnapshot;

    const model = buildInstanceGraphModel(snap);

    // The fan-out arms are plain 1→1 edges from the anchor.
    expect(model.edges.some((e) => e.from === 'A' && e.to === 'F1')).toBe(true);
    expect(model.edges.some((e) => e.from === 'A' && e.to === 'F2')).toBe(true);

    // The barrier join renders as a junction fed by BOTH arm tails, converging
    // to the single successor B.
    const junction = model.junctions.find((j) => j.edgeId === 'join');
    expect(junction).toBeDefined();
    const jid = junction!.id;
    expect(model.edges.some((e) => e.from === 'F1' && e.to === jid)).toBe(true);
    expect(model.edges.some((e) => e.from === 'F2' && e.to === jid)).toBe(true);
    expect(model.edges.some((e) => e.from === jid && e.to === 'B')).toBe(true);
  });
});

describe('buildInstanceGraphModel — branch gated arms + selection join', () => {
  // A branch after anchor A into two GATED arms (F1, F2) rejoining at B renders
  // differently from a fork: the fan-out feeders are gated `Data` edges (each
  // carrying a gate badge), and the join is TWO SEPARATE 1→1 edges (F1→B, F2→B)
  // — the selection join — NOT a single fan-in barrier junction. Whichever arm's
  // gate fires grounds B, so each tail feeds B independently.
  function signalGate(name: string) {
    return { kind: 'signal', state: 'Idle', signal_name: name, transitions: [] };
  }
  it('renders gated arm feeders and the selection join as separate 1→1 edges', () => {
    const snap = {
      id: 'wi',
      workflow_id: 'wf',
      name: 'branch',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: ['A', 'F1', 'F2', 'B'].map((id) => ({
          id,
          kind: 'task',
          ground: 'pending',
          grounded_at: null,
        })),
        edges: [
          // Gated fan-out: each arm feeder is a Data edge with a selecting gate.
          { id: 'a-f1', sources: ['A'], targets: ['F1'], kind: 'data', gates: [signalGate('go_1')] },
          { id: 'a-f2', sources: ['A'], targets: ['F2'], kind: 'data', gates: [signalGate('go_2')] },
          // The selection join: two SEPARATE 1→1 edges into B, not one barrier.
          mkEdge('f1-b', 'F1', 'B', 'control'),
          mkEdge('f2-b', 'F2', 'B', 'control'),
        ],
      },
      tasks: ['A', 'F1', 'F2', 'B'].map((id) => mkDef(id, id)),
      task_instances: [],
      routing_variables: {},
    } as unknown as InstanceSnapshot;

    const model = buildInstanceGraphModel(snap);

    // Each arm feeder renders from the anchor and carries its selecting gate.
    const f1 = model.edges.find((e) => e.from === 'A' && e.to === 'F1')!;
    const f2 = model.edges.find((e) => e.from === 'A' && e.to === 'F2')!;
    expect(f1.gates.map((g) => g.kind)).toEqual(['signal']);
    expect(f2.gates.map((g) => g.kind)).toEqual(['signal']);

    // The selection join is two separate 1→1 edges into B — NOT a fan-in
    // junction (that is fork's barrier shape).
    expect(model.edges.some((e) => e.from === 'F1' && e.to === 'B')).toBe(true);
    expect(model.edges.some((e) => e.from === 'F2' && e.to === 'B')).toBe(true);
    expect(model.junctions.some((j) => j.edgeId === 'f1-b' || j.edgeId === 'f2-b')).toBe(false);
  });
});

describe('buildInstanceGraphModel — producer↔gate selection projection', () => {
  function mkPredicateEdge(id: string, from: string, to: string, reads: string) {
    return {
      id,
      sources: [from],
      targets: [to],
      kind: 'data',
      gates: [{ kind: 'predicate', state: 'Idle', routing_var: reads, transitions: [] }],
    };
  }
  // A declares routing var `x`; the C→D edge's predicate gate reads it.
  function snap(taskInstances: ReturnType<typeof mkTi>[]): InstanceSnapshot {
    const ids = ['A', 'B', 'C', 'D'];
    return {
      id: 'wi',
      workflow_id: 'wf',
      name: 'producer',
      graph: {
        start: 'n-start',
        end: 'n-end',
        nodes: ids.map((id) => ({ id, kind: 'task', ground: 'pending', grounded_at: null })),
        edges: [
          mkEdge('ab', 'A', 'B', 'data'),
          mkEdge('bc', 'B', 'C', 'data'),
          mkPredicateEdge('cd', 'C', 'D', 'x'),
        ],
      },
      tasks: ids.map((id) =>
        id === 'A'
          ? { ...mkDef('A', 'A'), routing_vars: [{ name: 'x', var_type: 'int' }] }
          : mkDef(id, id),
      ),
      task_instances: taskInstances,
      routing_variables: {},
    } as unknown as InstanceSnapshot;
  }

  it('links the producing task to the predicate gate edge that reads its routing var', () => {
    const model = buildInstanceGraphModel(snap([]));
    expect(model.selection.taskToGates['A']).toEqual(['cd']);
    expect(model.selection.gateToTask['cd']).toBe('A');
  });

  it('is liveness-invariant — the same adjacency regardless of task-instance state', () => {
    const dormant = buildInstanceGraphModel(snap([])).selection;
    const live = buildInstanceGraphModel(
      snap([mkTi('ti-a', 'A', 'Completed'), mkTi('ti-c', 'C', 'Running')]),
    ).selection;
    expect(live).toEqual(dormant);
  });
});

describe('buildInstanceGraphModel — loop turn counter', () => {
  // A loop turn parks and re-queues the SAME instance, so turns are counted
  // from the transitions into Parked on the latest attempt — never from
  // `attempt` (which only increments on retry).
  function ringWithHistory(parkCounts: Record<string, number>): InstanceSnapshot {
    const base = ring([
      { id: 'ab', from: 'A', to: 'B' },
      { id: 'bc', from: 'B', to: 'C' },
      { id: 'ca', from: 'C', to: 'A' },
    ]) as unknown as { task_instances: unknown[] };
    base.task_instances = Object.entries(parkCounts).map(([taskId, parks]) => ({
      ...mkTi(`ti-${taskId}`, taskId, 'Running'),
      transitions: Array.from({ length: parks }, (_, i) => [
        { from: 'Running', to: 'Parked', at: `2026-07-06T10:0${i}:00Z` },
        { from: 'Parked', to: 'Queued', at: `2026-07-06T10:0${i}:30Z` },
      ]).flat(),
    }));
    return base as unknown as InstanceSnapshot;
  }

  it('carries the max Parked-count of the arc endpoints as turns, on the arc only', () => {
    const model = buildInstanceGraphModel(ringWithHistory({ A: 3, B: 3, C: 2 }));
    const arc = model.edges.find((e) => e.loopArc)!;
    // The arc is C→A (edge `ca`): endpoints have parked 2 and 3 times.
    expect(arc.turns).toBe(3);
    for (const e of model.edges.filter((x) => x.isLoop && !x.loopArc)) {
      expect(e.turns).toBeUndefined();
    }
  });

  it('omits turns before the first turn completes', () => {
    const model = buildInstanceGraphModel(ringWithHistory({ A: 0, B: 0, C: 0 }));
    const arc = model.edges.find((e) => e.loopArc)!;
    expect(arc.turns).toBeUndefined();
  });
});

function versionLifetimeFixture(): InstanceSnapshot {
  const taskIds = ['A', 'B', 'C', 'D', 'E', 'F'];
  const edge = (gateState: string) => ({
    id: 'ab',
    code: 'AB',
    sources: ['A'],
    targets: ['B'],
    kind: 'data',
    gates: [
      {
        kind: 'signal',
        state: gateState,
        signal_name: 'approval',
        captures: [],
        transitions: [],
      },
    ],
  });
  const graph = (ids: string[], gateState: string, groundA: string) => ({
    start: 'start',
    end: 'end',
    nodes: ids.map((id) => ({
      id,
      code: id,
      kind: 'task',
      ground: id === 'A' ? groundA : 'pending',
      grounded_at: id === 'A' && groundA === 'success' ? '2026-08-23T10:20:00Z' : null,
    })),
    edges: [edge(gateState)],
  });
  const task = (
    id: string,
    state: string,
    transitions: { from: string; to: string; at: string }[],
  ) => ({
    ...mkTi(`ti-${id.toLowerCase()}`, id, state),
    started_at:
      transitions.find((transition) => transition.to === 'Running')?.at ?? null,
    completed_at:
      transitions.find((transition) =>
        ['Completed', 'Failed', 'Cancelled'].includes(transition.to),
      )?.at ?? null,
    transitions,
  });

  const v0 = graph(['A', 'B', 'C', 'D'], 'Idle', 'pending');
  const v1 = graph(['A', 'B', 'C', 'D', 'E'], 'Idle', 'pending');
  const current = graph(taskIds, 'Satisfied', 'success');
  const v0Closing = graph(['A', 'B', 'C', 'D'], 'Dispatched', 'pending');
  const v1Closing = graph(['A', 'B', 'C', 'D', 'E'], 'Satisfied', 'success');

  return {
    id: 'wi-history',
    workflow_id: 'wf',
    name: 'history',
    version: 2,
    graph: current,
    version_snapshots: { '0': v0, '1': v1, '2': current },
    version_closures: {
      '0': {
        graph: v0Closing,
        patch_key: 'patch-1',
        resulting_version: 1,
        applied_at: '2026-08-23T10:20:00Z',
        task_transition_boundaries: {
          'ti-a': 2,
          'ti-c': 2,
          'ti-d': 1,
        },
      },
      '1': {
        graph: v1Closing,
        patch_key: 'patch-2',
        resulting_version: 2,
        applied_at: '2026-08-23T10:30:00Z',
        task_transition_boundaries: {
          'ti-a': 3,
          'ti-b': 2,
          'ti-c': 2,
          'ti-d': 2,
        },
      },
    },
    lifetime_evidence_availability: 'available',
    applied_patches: [
      {
        patch_key: 'patch-1',
        prior_version: 0,
        version: 1,
        applied_at: '2026-08-23T10:20:00Z',
        provenance: 'external',
        reason: null,
      ops: [{ op: 'AddNode', node_id: 'E', sources: [], targets: [] }],
      },
      {
        patch_key: 'patch-2',
        prior_version: 1,
        version: 2,
        applied_at: '2026-08-23T10:30:00Z',
        provenance: 'external',
        reason: null,
      ops: [{ op: 'AddNode', node_id: 'F', sources: [], targets: [] }],
      },
    ],
    tasks: taskIds.map((id) => mkDef(id, id)),
    task_instances: [
      task('A', 'Completed', [
        { from: 'Queued', to: 'Assigned', at: '2026-08-23T10:05:00Z' },
        { from: 'Assigned', to: 'Running', at: '2026-08-23T10:10:00Z' },
        { from: 'Running', to: 'Completed', at: '2026-08-23T10:20:00Z' },
      ]),
      task('B', 'Failed', [
        { from: 'Queued', to: 'Assigned', at: '2026-08-23T10:20:00Z' },
        { from: 'Assigned', to: 'Running', at: '2026-08-23T10:21:00Z' },
        { from: 'Running', to: 'Failed', at: '2026-08-23T10:40:00Z' },
      ]),
      task('C', 'Completed', [
        { from: 'Assigned', to: 'Running', at: '2026-08-23T10:01:00Z' },
        { from: 'Running', to: 'Completed', at: '2026-08-23T10:15:00Z' },
      ]),
      task('D', 'Failed', [
        { from: 'Assigned', to: 'Running', at: '2026-08-23T10:20:00Z' },
        { from: 'Running', to: 'Failed', at: '2026-08-23T10:20:00Z' },
      ]),
      task('F', 'Running', [
        { from: 'Assigned', to: 'Running', at: '2026-08-23T10:31:00Z' },
      ]),
    ],
    routing_variables: {},
  } as unknown as InstanceSnapshot;
}

describe('buildInstanceGraphModel — Instance-version lifetimes', () => {
  it('cuts v0 by transition ordinal, freezes Running, and exposes later activity neutrally', () => {
    const model = buildInstanceGraphModel(versionLifetimeFixture(), 0);
    const a = model.tasks.find((task) => task.id === 'A')!;
    const b = model.tasks.find((task) => task.id === 'B')!;
    const c = model.tasks.find((task) => task.id === 'C')!;
    const d = model.tasks.find((task) => task.id === 'D')!;

    expect(model).toMatchObject({
      version: 0,
      current: false,
      historical: true,
      boundaryAt: '2026-08-23T10:20:00Z',
      availability: 'available',
    });
    expect(a).toMatchObject({
      state: 'Running',
      running: true,
      animated: false,
      durationMs: 10 * 60 * 1_000,
      afterVersionActivity: {
        state: 'Completed',
        at: '2026-08-23T10:20:00Z',
      },
    });
    expect(b.state).toBeUndefined();
    expect(b.afterVersionActivity).toMatchObject({
      state: 'Assigned',
      at: '2026-08-23T10:20:00Z',
    });
    expect(c).toMatchObject({
      state: 'Completed',
      completedAt: '2026-08-23T10:15:00Z',
      durationMs: 14 * 60 * 1_000,
    });
    expect(d.state).toBe('Running');
    expect(d.afterVersionActivity?.state).toBe('Failed');
  });

  it('uses each successor Patch as the prior version boundary across multiple Patches', () => {
    const v1 = buildInstanceGraphModel(versionLifetimeFixture(), 1);
    expect(v1.boundaryAt).toBe('2026-08-23T10:30:00Z');
    expect(v1.tasks.find((task) => task.id === 'A')?.state).toBe('Completed');
    expect(v1.tasks.find((task) => task.id === 'B')).toMatchObject({
      state: 'Running',
      animated: false,
      durationMs: 9 * 60 * 1_000,
      afterVersionActivity: {
        state: 'Failed',
        at: '2026-08-23T10:40:00Z',
      },
    });
  });

  it('takes HyperNode grounding and gate state from the closing graph projection', () => {
    const v0 = buildInstanceGraphModel(versionLifetimeFixture(), 0);
    const v1 = buildInstanceGraphModel(versionLifetimeFixture(), 1);
    expect(v0.tasks.find((task) => task.id === 'A')?.ground).toBe('pending');
    expect(v0.edges.find((edge) => edge.id === 'ab')?.gates[0]).toMatchObject({
      state: 'Dispatched',
      animated: false,
    });
    expect(v1.tasks.find((task) => task.id === 'A')?.ground).toBe('success');
    expect(v1.edges.find((edge) => edge.id === 'ab')?.gates[0]?.state).toBe('Satisfied');
  });

  it('keeps the current version live and does not manufacture after-version activity', () => {
    const current = buildInstanceGraphModel(versionLifetimeFixture(), null);
    expect(current).toMatchObject({
      version: 2,
      current: true,
      historical: false,
      availability: 'available',
    });
    expect(current.tasks.find((task) => task.id === 'B')?.state).toBe('Failed');
    expect(current.tasks.find((task) => task.id === 'F')).toMatchObject({
      state: 'Running',
      running: true,
      animated: true,
    });
    expect(current.tasks.every((task) => task.afterVersionActivity == null)).toBe(true);
  });

  it('renders retained legacy topology without any latest lifecycle overlay', () => {
    const snapshot = versionLifetimeFixture();
    snapshot.lifetime_evidence_availability = 'not_retained';
    snapshot.version_closures = {};
    const model = buildInstanceGraphModel(snapshot, 0);
    expect(model.availability).toBe('lifecycle-not-retained');
    expect(model.tasks.map((task) => task.id)).toEqual(['A', 'B', 'C', 'D']);
    expect(model.tasks.every((task) => task.state == null && !task.ghost)).toBe(true);
    expect(model.edges[0].gates[0].state).toBeUndefined();
  });

  it('keeps malformed and unavailable selections explicit', () => {
    expect(buildInstanceGraphModel(versionLifetimeFixture(), Number.NaN).availability).toBe(
      'invalid-selection',
    );
    expect(buildInstanceGraphModel(versionLifetimeFixture(), 3).availability).toBe(
      'version-unavailable',
    );
  });

  it('projects the selected version incoming and closing Patch boundaries', () => {
    const snapshot = versionLifetimeFixture();
    const v0 = buildInstanceGraphModel(snapshot, 0);
    const v1 = buildInstanceGraphModel(snapshot, 1);
    const current = buildInstanceGraphModel(snapshot, null);

    expect(
      v0.patchMarkers.map((marker) => ({
        version: marker.resultingVersion,
        emphasis: marker.emphasis,
        regions: marker.affectedRegionCount,
      })),
    ).toEqual([{ version: 1, emphasis: 'outgoing', regions: 1 }]);
    expect(
      v1.patchMarkers.map((marker) => ({
        version: marker.resultingVersion,
        emphasis: marker.emphasis,
      })),
    ).toEqual([
      { version: 1, emphasis: 'incoming' },
      { version: 2, emphasis: 'outgoing' },
    ]);
    expect(
      current.patchMarkers.map((marker) => ({
        version: marker.resultingVersion,
        emphasis: marker.emphasis,
      })),
    ).toEqual([{ version: 2, emphasis: 'incoming' }]);
    expect(current.patchMarkers[0].region.anchor).toEqual({
      kind: 'node',
      nodeId: 'F',
    });
  });
});
