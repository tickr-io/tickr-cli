import { describe, expect, it } from 'vitest';
import type { InstanceSnapshot } from '@/api/client';
import { normalizeFlow, projectFlowTopology } from './flowModel';

const workflow = {
  tasks: [
    { id: 'task-z', name: 'zeta', routing_vars: ['region'] },
    { id: 'task-a', name: 'alpha' },
    { id: 'task-m', name: 'middle' },
  ],
  task_graph: {
    start: 'start',
    end: 'end',
    edges: {
      edge1: {
        id: 'edge1',
        sources: ['task-z'],
        targets: ['task-a', 'task-m'],
        gates: [{
          PredicateHolds: {
            routing_var: 'region',
            op: 'Eq',
            value: { String: 'west' },
          },
        }],
      },
    },
  },
};

const snapshot = {
  id: 'instance',
  workflow_id: 'workflow',
  workflow_name: 'workflow',
  workflow_version: 1,
  name: 'instance',
  state: 'Completed',
  storage: 'archive',
  task_count: 3,
  completed_tasks: 3,
  tags: {},
  transitions: [],
  routing_variables: { region: { kind: 'String', value: 'west' } },
  task_instances: [],
  tasks: workflow.tasks.map((task) => ({
    ...task,
    task_type: 'RegularTask',
    max_attempts: 1,
    nix_expression_path: '',
    inputs: [],
    outputs: [],
    secrets: [],
    routing_vars: task.id === 'task-z' ? [{ name: 'region', var_type: null }] : [],
    emits: [],
  })),
  graph: {
    start: 'start',
    end: 'end',
    nodes: [...workflow.tasks].reverse().map((task) => ({
      id: task.id,
      code: task.id.toUpperCase(),
      kind: 'task',
      ground: 'success',
      grounded_at: null,
    })),
    edges: [{
      id: 'edge1',
      code: 'EDGE1',
      kind: 'ordinary',
      sources: ['task-z'],
      targets: ['task-m', 'task-a'],
      gates: [{
        kind: 'predicate',
        state: 'Satisfied',
        routing_var: 'region',
        op: 'Eq',
        value: { kind: 'String', value: 'west' },
        captures: [],
        transitions: [],
      }],
    }],
  },
} as unknown as InstanceSnapshot;

describe('normalizeFlow', () => {
  it('retains substrate identities and authored sibling order for both payloads', () => {
    const staticFlow = normalizeFlow({ kind: 'workflow', definition: workflow });
    const liveFlow = normalizeFlow({ kind: 'instance', snapshot });

    for (const flow of [staticFlow, liveFlow]) {
      expect(flow.tasks.map((task) => task.id)).toEqual(['task-z', 'task-a', 'task-m']);
      expect(flow.hyperNodes.map((node) => node.id)).toEqual(['task-z', 'task-a', 'task-m']);
      expect(flow.hyperEdges.map((edge) => edge.id)).toEqual(['edge1']);
      expect(flow.hyperEdges[0].sources).toEqual(['task-z']);
      expect(flow.hyperEdges[0].targets).toEqual(['task-a', 'task-m']);
      expect(flow.hyperEdges[0].gates[0]).toEqual(expect.objectContaining({
        edgeId: 'edge1',
        index: 0,
        kind: 'predicate',
        routingVariable: 'region',
      }));
      expect(flow.routingAliases).toContainEqual(expect.objectContaining({
        name: 'region',
        alias: 'R1',
      }));
      expect(flow.diagnostics).toEqual([]);
    }

    const topology = projectFlowTopology(liveFlow);
    expect(topology.junctions).toEqual([
      expect.objectContaining({
        id: 'junction:edge1',
        hyperEdgeId: 'edge1',
        gates: [expect.objectContaining({ kind: 'predicate', state: 'Satisfied' })],
      }),
    ]);
    expect(topology.routes).toHaveLength(3);
    expect(new Set(topology.routes.map((route) => route.hyperEdgeId))).toEqual(
      new Set(['edge1']),
    );
    expect(staticFlow.routingAliases[0].currentValue).toBeUndefined();
    expect(liveFlow.routingAliases[0].currentValue).toEqual({
      kind: 'String',
      value: 'west',
    });

    expect(projectFlowTopology(liveFlow).routes.map((route) => route.id)).toEqual(
      projectFlowTopology(staticFlow).routes.map((route) => route.id),
    );
  });

  it('normalizes the protobuf LoopBoundary discriminant without a diagnostic', () => {
    const flow = normalizeFlow({
      kind: 'workflow',
      definition: {
        tasks: [{ id: 'A', name: 'A' }, { id: 'B', name: 'B' }],
        task_graph: {
          edges: {
            boundary: {
              id: 'boundary',
              kind: 3,
              sources: ['A'],
              targets: ['B'],
              gates: [],
            },
          },
        },
      },
    });
    expect(flow.diagnostics).toEqual([]);
    expect(flow.hyperEdges[0]).toEqual(
      expect.objectContaining({ id: 'boundary', kind: 'loop-boundary' }),
    );
  });

  it('keeps unsupported semantics canonical and reports them without guessed identities', () => {
    const flow = normalizeFlow({
      kind: 'workflow',
      definition: {
        tasks: [{ id: 'A', name: 'A' }, { id: 'B', name: 'B' }],
        task_graph: {
          edges: {
            odd: {
              id: 'odd',
              kind: 'future-structure',
              sources: ['A'],
              targets: ['B'],
              gates: [{ FutureGate: { value: true } }],
            },
          },
        },
      },
    });
    const topology = projectFlowTopology(flow);
    expect(flow.diagnostics.map((item) => item.code)).toEqual([
      'unsupported-gate',
      'unsupported-edge-kind',
    ]);
    expect(flow.hyperEdges[0]).toEqual(expect.objectContaining({ id: 'odd', kind: 'unsupported' }));
    expect(topology.routes).toContainEqual(expect.objectContaining({
      id: 'odd',
      hyperEdgeId: 'odd',
      from: 'A',
      to: 'B',
    }));
  });
});
