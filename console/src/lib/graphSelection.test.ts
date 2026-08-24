import { describe, expect, it } from 'vitest';
import { computeGraphLayout } from './graphLayout';
import { buildHyperGraphModel } from './hyperGraph';
import {
  buildGraphInteractionModel,
  graphSelectionEmphasis,
  toggleGraphSelection,
  type GraphTaskInteractionFacts,
} from './graphSelection';

const definition = {
  tasks: [
    {
      id: 'route',
      name: 'Route',
      task_type: 'RegularTask',
      nix_expression_path: 'p#route',
      routing_vars: ['region'],
    },
    { id: 'west', name: 'West', task_type: 'SensorTask', nix_expression_path: 'p#west' },
    { id: 'east', name: 'East', task_type: 'ShadowTask', nix_expression_path: 'p#east' },
    { id: 'join', name: 'Join', task_type: 'RegularTask', nix_expression_path: 'p#join' },
  ],
  task_graph: {
    edges: {
      west: {
        id: 'west',
        sources: ['route'],
        targets: ['west'],
        gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'west' } } }],
      },
      east: {
        id: 'east',
        sources: ['route'],
        targets: ['east'],
        gates: [{ PredicateHolds: { routing_var: 'region', op: 'Eq', value: { String: 'east' } } }],
      },
      join: {
        id: 'join',
        sources: ['west', 'east'],
        targets: ['join'],
        gates: [{ SignalReceived: { signal_name: 'ready' } }],
      },
    },
  },
};

describe('graph semantic interaction model', () => {
  it('inherits every identity from topology and keeps authored focus order across reflow', () => {
    const graph = buildHyperGraphModel(definition);
    const before = buildGraphInteractionModel(graph.topology, { mode: 'static' });
    computeGraphLayout({ topology: graph.topology, measuredWidth: 390 });
    computeGraphLayout({ topology: graph.topology, measuredWidth: 1_440 });
    const after = buildGraphInteractionModel(graph.topology, { mode: 'static' });

    expect(after.subjects.map((subject) => subject.key))
      .toEqual(before.subjects.map((subject) => subject.key));
    expect(new Set(before.subjects.map((subject) => subject.selection.kind)))
      .toEqual(new Set([
        'task',
        'hyperedge',
        'gate',
        'predicate-decision',
        'predicate-arm',
      ]));
    expect(before.subjects[0].key).toBe('task:route');
    expect(before.subjects.find((subject) => subject.key === 'predicate-arm:east')?.facts)
      .toContainEqual({ label: 'Expression', value: 'region == "east"' });
  });

  it('keeps one selected semantic identity and replaces it without geometry state', () => {
    const task = { kind: 'task' as const, id: 'route' };
    const edge = { kind: 'hyperedge' as const, id: 'join' };
    expect(toggleGraphSelection(null, task)).toEqual(task);
    expect(toggleGraphSelection(task, edge)).toEqual(edge);
    expect(toggleGraphSelection(edge, edge)).toBeNull();
  });

  it('projects runtime inspection and connected producer-consumer emphasis', () => {
    const graph = buildHyperGraphModel(definition);
    const taskFacts = new Map<string, GraphTaskInteractionFacts>([
      ['route', {
        state: 'Running',
        reason: 'waiting for capacity',
        time: '12s',
        execution: 'Task instance ti-route',
        destination: '/workflows/wf/instances/wi/tasks/ti-route',
      }],
    ]);
    const interaction = buildGraphInteractionModel(graph.topology, {
      mode: 'live',
      taskFacts,
    });
    const subject = interaction.byKey.get('task:route')!;
    const emphasis = graphSelectionEmphasis(interaction, subject.selection);

    expect(subject.destination).toBe('/workflows/wf/instances/wi/tasks/ti-route');
    expect(subject.facts).toEqual(expect.arrayContaining([
      { label: 'State', value: 'Running' },
      { label: 'Reason', value: 'waiting for capacity' },
      { label: 'Time', value: '12s' },
    ]));
    expect(emphasis.nodeIds).toEqual(new Set(['route', 'west', 'east']));
    expect(emphasis.edgeIds).toEqual(new Set([
      'decision:route:region:source',
      'west',
      'east',
    ]));
  });
});
