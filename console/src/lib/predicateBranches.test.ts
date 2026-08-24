import { describe, expect, it } from 'vitest';
import {
  buildRoutingVariableAliases,
  detectPredicateDecisions,
  type PredicateBranchEdgeInput,
} from './predicateBranches';

const edge = (
  id: string,
  target: string,
  value: unknown,
  overrides: Partial<PredicateBranchEdgeInput> = {},
): PredicateBranchEdgeInput => ({
  id,
  sources: ['route'],
  targets: [target],
  isLoop: false,
  gates: [{ routingVar: 'region', op: 'Eq', value, state: 'Idle' }],
  ...overrides,
});

const producerVars = new Map([['route', new Set(['region'])]]);

function decisions(edges: PredicateBranchEdgeInput[]) {
  return detectPredicateDecisions(
    edges,
    producerVars,
    buildRoutingVariableAliases(['region']),
  );
}

describe('predicate decision normalization', () => {
  it('assigns deterministic aliases independent of discovery order and carries live values', () => {
    expect(buildRoutingVariableAliases(['zone', 'region', 'zone'], { region: { kind: 'String', value: 'west' } }))
      .toEqual([
        { name: 'region', alias: 'R1', currentValue: { kind: 'String', value: 'west' } },
        { name: 'zone', alias: 'R2' },
      ]);
  });

  it('compresses a same-variable equality fork into one decision with labelled real edge arms', () => {
    expect(decisions([
      edge('west', 'deploy-west', { String: 'west' }),
      edge('east', 'deploy-east', { String: 'east' }),
      edge('central', 'deploy-central', { String: 'central' }),
    ])).toEqual([
      {
        id: 'decision:route:region',
        source: 'route',
        routingVar: 'region',
        alias: 'R1',
        arms: [
          {
            edgeId: 'west',
            target: 'deploy-west',
            label: 'west',
            expression: 'region == "west"',
            state: 'Idle',
          },
          {
            edgeId: 'east',
            target: 'deploy-east',
            label: 'east',
            expression: 'region == "east"',
            state: 'Idle',
          },
          {
            edgeId: 'central',
            target: 'deploy-central',
            label: 'central',
            expression: 'region == "central"',
            state: 'Idle',
          },
        ],
      },
    ]);
  });

  it.each([
    ['mixed routing variables', [edge('a', 'A', 1), edge('b', 'B', 2, { gates: [{ routingVar: 'zone', op: 'Eq', value: 2 }] })]],
    ['an ungated outgoing edge', [edge('a', 'A', 1), edge('b', 'B', 2, { gates: [] })]],
    ['a non-equality predicate', [edge('a', 'A', 1), edge('b', 'B', 2, { gates: [{ routingVar: 'region', op: 'Gt', value: 2 }] })]],
    ['duplicate values', [edge('a', 'A', 1), edge('b', 'B', 1)]],
    ['an additional gate', [edge('a', 'A', 1), edge('b', 'B', 2, { gates: [{ routingVar: 'region', op: 'Eq', value: 2 }, null] })]],
    ['a multi-target HyperEdge arm', [edge('a', 'A', 1), edge('b', 'B', 2, { targets: ['B', 'C'] })]],
    ['a multi-source HyperEdge arm', [edge('a', 'A', 1), edge('b', 'B', 2, { sources: ['route', 'other'] })]],
    ['a legacy Loop HyperEdge', [edge('a', 'A', 1), edge('b', 'B', 2, { isLoop: true })]],
  ])('falls back to canonical edges for %s', (_name, edges) => {
    expect(decisions(edges as PredicateBranchEdgeInput[])).toEqual([]);
  });

  it('rejects a variable the producer did not declare', () => {
    const result = detectPredicateDecisions(
      [edge('a', 'A', 1), edge('b', 'B', 2)],
      new Map([['route', new Set(['zone'])]]),
      buildRoutingVariableAliases(['region', 'zone']),
    );
    expect(result).toEqual([]);
  });
});
