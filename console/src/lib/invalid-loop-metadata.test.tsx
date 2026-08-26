import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { TaskGraphTab } from '@/components/TaskGraphTab';

const taskMember = (id: string) => ({ member: { TaskId: id } });
const childMember = (id: string) => ({ member: { ChildLoopId: id } });

const loopGate = (value: 'continue' | 'done') => ({
  PredicateHolds: {
    routing_var: 'loop_control',
    op: 'Eq',
    value: { String: value },
    state: 'Idle',
    transitions: [],
  },
});

const taskIds = [
  'judge',
  'grilly',
  'griller',
  'depth-1-task',
  'depth-2-task',
  'depth-3-task',
  'depth-4-task',
  'depth-5-task',
];

function definition(loopRegions: unknown) {
  return {
    tasks: taskIds.map((id) => ({
      id,
      name: id,
      nix_expression_path: `fixture#${id}`,
      routing_vars: id === 'judge' ? ['loop_control'] : [],
    })),
    loop_regions: loopRegions,
    task_graph: {
      start: 'start-node',
      end: 'end-node',
      edges: {
        entry: {
          id: 'entry',
          sources: ['start-node'],
          targets: ['judge'],
          gates: [],
        },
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
}

const invalidRegionSets = [
  [
    'broken parent',
    [
      {
        loop_id: 'orphan',
        name: 'orphan',
        parent_loop_id: 'missing',
        members: [taskMember('judge')],
      },
    ],
  ],
  [
    'invalid membership',
    [
      {
        loop_id: 'malformed',
        name: 'malformed',
        parent_loop_id: null,
        members: [{ member: { UnknownMember: 'judge' } }],
      },
    ],
  ],
  [
    'partial overlap',
    [
      {
        loop_id: 'left',
        name: 'left',
        parent_loop_id: null,
        members: [taskMember('judge'), taskMember('grilly')],
      },
      {
        loop_id: 'right',
        name: 'right',
        parent_loop_id: null,
        members: [taskMember('grilly'), taskMember('griller')],
      },
    ],
  ],
  [
    'excessive depth',
    Array.from({ length: 5 }, (_, index) => ({
      loop_id: `depth-${index + 1}`,
      name: `depth-${index + 1}`,
      parent_loop_id: index === 0 ? null : `depth-${index}`,
      members:
        index === 4
          ? [taskMember('depth-5-task')]
          : [
              taskMember(`depth-${index + 1}-task`),
              childMember(`depth-${index + 2}`),
            ],
    })),
  ],
] as const;

describe('invalid-loop-metadata', () => {
  it.each(invalidRegionSets)(
    'renders ordinary topology and one focusable external diagnostic for %s',
    (_name, loopRegions) => {
      const { container } = render(<TaskGraphTab definition={definition(loopRegions)} />);

      expect(container.querySelector('[data-task="judge"]')).toBeInTheDocument();
      expect(container.querySelector('[data-loop-region-hull]')).toBeNull();
      expect(container.querySelector('[data-loop-region-lane]')).toBeNull();
      expect(container.querySelector('[data-loop-lane]')).toBeNull();
      expect(container.querySelector('[data-route-style="legacy-loop"]')).toBeNull();
      expect(container.querySelector('[data-edge="l0"]')).toHaveAttribute(
        'data-route-style',
        'solid',
      );

      const diagnostic = container.querySelector<HTMLElement>(
        '[data-invalid-loop-metadata="true"]',
      );
      expect(diagnostic).toHaveAttribute('role', 'status');
      expect(diagnostic).toHaveAttribute('tabindex', '0');
      diagnostic?.focus();
      expect(document.activeElement).toBe(diagnostic);
    },
  );
});
