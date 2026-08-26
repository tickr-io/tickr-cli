import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { LoopActivationSummary } from '@/api/client';
import { LoopRegionLayer } from '@/components/LoopRegionLayer';
import { TaskGraphTab } from '@/components/TaskGraphTab';
import { useGraphInteraction } from '@/hooks/useGraphInteraction';
import {
  buildGraphInteractionModel,
  graphSelectionEmphasis,
  type GraphBoundaryRouteInteractionFacts,
} from './graphSelection';
import { computeGraphLayout } from './graphLayout';
import { buildHyperGraphModel } from './hyperGraph';
import {
  buildLoopBoundaryRouteFacts,
  type LoopRegionActivationPaint,
} from './loopActivationProjection';

const taskMember = (id: string) => ({ member: { TaskId: id } });
const definition = {
  tasks: ['entry-a', 'entry-b', 'loop-a', 'loop-b', 'success', 'exhausted'].map(
    (id) => ({ id, name: id, nix_expression_path: `fixture#${id}` }),
  ),
  loop_regions: [
    {
      loop_id: 'review-loop',
      name: 'review-loop',
      parent_loop_id: null,
      members: [taskMember('loop-a'), taskMember('loop-b')],
      entries: [
        { ordinal: 0, from_task_id: 'entry-a', to: taskMember('loop-a') },
        { ordinal: 1, from_task_id: 'entry-b', to: taskMember('loop-b') },
      ],
      exit_to: taskMember('success'),
      exhausted_to: taskMember('exhausted'),
    },
  ],
  task_graph: {
    edges: {
      'entry-a-route': {
        id: 'entry-a-route',
        sources: ['entry-a'],
        targets: ['loop-a'],
        gates: [],
      },
      'entry-b-route': {
        id: 'entry-b-route',
        sources: ['entry-b'],
        targets: ['loop-b'],
        gates: [],
      },
      'success-route': {
        id: 'success-route',
        sources: ['loop-a'],
        targets: ['success'],
        gates: [],
      },
      'exhausted-route': {
        id: 'exhausted-route',
        sources: ['loop-b'],
        targets: ['exhausted'],
        gates: [],
      },
    },
  },
};
const topology = buildHyperGraphModel(definition).topology;
const layout = computeGraphLayout({
  topology,
  measuredWidth: 960,
  loopRegions: definition.loop_regions,
});

function activationPaint(
  state: string,
  entryMemberId: string,
): ReadonlyMap<string, LoopRegionActivationPaint> {
  const activation = {
    loop_id: 'review-loop',
    name: 'review-loop',
    activation_id: `${state}-activation`,
    parent_activation_id: null,
    current_child_activation_id: null,
    replaces_activation_id: null,
    replaced_by_activation_id: null,
    entry_member_id: entryMemberId,
    current_member_id: entryMemberId,
    iteration: 1,
    max_iterations: 10,
    state,
    started_at: '2026-08-26T10:00:00Z',
    ended_at: state === 'Running' ? null : '2026-08-26T10:05:00Z',
    failure_reason: null,
    terminal_provenance: null,
  } satisfies LoopActivationSummary;
  return new Map([
    [
      'review-loop',
      {
        mode: 'current' as const,
        activation,
        label: `${state} · iteration 1`,
      },
    ],
  ]);
}

function BoundaryFactSurface({
  facts,
}: {
  facts: ReadonlyMap<string, GraphBoundaryRouteInteractionFacts>;
}) {
  const interactionModel = buildGraphInteractionModel(topology, {
    mode: 'live',
    loopRegions: layout.regions,
    boundaryRoutes: layout.boundaryRoutes,
    boundaryFacts: facts,
  });
  const interaction = useGraphInteraction(interactionModel);
  const emphasis = graphSelectionEmphasis(interactionModel, interaction.activeSubject);
  return (
    <svg>
      <LoopRegionLayer
        regions={layout.regions}
        boundaryRoutes={layout.boundaryRoutes}
        routes={layout.routes}
        boundaryFacts={facts}
        arrowMarkerId="test-arrow"
        activeArrowMarkerId="test-arrow-active"
        interactionModel={interactionModel}
        interaction={interaction}
        activeNodeIds={emphasis.nodeIds}
        activeEdgeIds={emphasis.edgeIds}
        hasSelection={interaction.activeSubject != null}
      />
    </svg>
  );
}

describe('semantic-loop-selection', () => {
  it('gives region, cyclic lane, and real boundary routes distinct emphasis subjects', () => {
    const model = buildGraphInteractionModel(topology, {
      mode: 'static',
      loopRegions: layout.regions,
      boundaryRoutes: layout.boundaryRoutes,
    });
    const region = model.byKey.get('loop-region:review-loop')!;
    const lane = model.byKey.get('loop-lane:review-loop')!;
    const boundary = model.byKey.get(
      'boundary-route:loop-boundary:review-loop:entry:0',
    )!;

    expect(region.nodeIds).toEqual(
      expect.arrayContaining(['review-loop', 'loop-a', 'loop-b']),
    );
    expect(region.edgeIds).toEqual(
      expect.arrayContaining(layout.boundaryRoutes.map((route) => route.routeId)),
    );
    expect(lane.nodeIds).toEqual(['loop-a', 'loop-b']);
    expect(lane.edgeIds).toEqual(
      layout.regions[0].segments.map((segment) => segment.edgeId),
    );
    expect(boundary.nodeIds).toEqual(
      expect.arrayContaining(['entry-a', 'loop-a', 'review-loop']),
    );
    expect(boundary.edgeIds).toEqual([layout.boundaryRoutes[0].routeId]);
    expect(new Set([region.key, lane.key, boundary.key]).size).toBe(3);
  });

  it('selects hull, lane, and labelled port independently by pointer and keyboard', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    const regionHit = container.querySelector(
      '[data-loop-region-hit="review-loop"]',
    )!;
    const laneHit = container.querySelector(
      '[data-loop-region-lane-hit="review-loop"]',
    )!;
    const port = container.querySelector(
      '[data-loop-boundary-port="loop-boundary:review-loop:entry:0:port"]',
    )!;

    fireEvent.click(regionHit);
    expect(screen.getByRole('heading', { name: 'Loop region review-loop' })).toBeVisible();
    expect(container.querySelector('[data-loop-region="review-loop"]')).toHaveAttribute(
      'data-selected',
      'true',
    );

    fireEvent.click(laneHit);
    expect(screen.getByRole('heading', { name: 'Loop lane review-loop' })).toBeVisible();
    expect(container.querySelector('[data-loop-region-lane="review-loop"]')).toHaveAttribute(
      'data-selected',
      'true',
    );

    expect(port).toHaveAttribute(
      'data-graph-subject',
      'boundary-route:loop-boundary:review-loop:entry:0',
    );
    fireEvent.click(port);
    expect(
      screen.getByRole('heading', { name: 'review-loop · Entry 1' }),
    ).toBeVisible();

    const regionFocus = container.querySelector(
      '[data-graph-focus-order][data-graph-subject="loop-region:review-loop"]',
    )!;
    fireEvent.focus(regionFocus);
    fireEvent.keyDown(regionFocus, { key: ' ', code: 'Space' });
    expect(screen.getByRole('heading', { name: 'Loop region review-loop' })).toBeVisible();
  });

  it('keeps candidate, coalesced, and terminal outcome facts on their real routes', () => {
    const absentPaints = new Map<string, LoopRegionActivationPaint>([
      [
        'review-loop',
        { mode: 'not-activated', activation: null, label: 'Not activated' },
      ],
    ]);
    const candidates = buildLoopBoundaryRouteFacts(
      layout.boundaryRoutes,
      absentPaints,
    );
    const running = buildLoopBoundaryRouteFacts(
      layout.boundaryRoutes,
      activationPaint('Running', 'loop-a'),
    );
    const succeeded = buildLoopBoundaryRouteFacts(
      layout.boundaryRoutes,
      activationPaint('Succeeded', 'loop-a'),
    );
    const exhausted = buildLoopBoundaryRouteFacts(
      layout.boundaryRoutes,
      activationPaint('Exhausted', 'loop-b'),
    );

    expect(candidates.get('loop-boundary:review-loop:entry:0')?.fact).toBe('candidate');
    expect(running.get('loop-boundary:review-loop:entry:0')?.fact).toBe('traversed');
    expect(running.get('loop-boundary:review-loop:entry:1')?.fact).toBe('coalesced');
    expect(succeeded.get('loop-boundary:review-loop:succeeded')?.fact).toBe('Succeeded');
    expect(exhausted.get('loop-boundary:review-loop:exhausted')?.fact).toBe('Exhausted');

    const { container, rerender } = render(<BoundaryFactSurface facts={candidates} />);
    expect(container.querySelectorAll('[data-loop-boundary-fact="candidate"]')).toHaveLength(2);
    expect(
      container.querySelector(
        '[data-loop-boundary-route-id="entry-a-route"] [data-loop-boundary-path]',
      ),
    ).toHaveAttribute('marker-end', 'url(#test-arrow)');
    expect(
      container.querySelector(
        '[data-loop-boundary-route-id="entry-a-route"] [data-loop-boundary-label] rect',
      ),
    ).toBeNull();
    rerender(<BoundaryFactSurface facts={running} />);
    expect(container.querySelector('[data-loop-boundary-fact="traversed"]')).toHaveAttribute(
      'data-loop-boundary-route-id',
      'entry-a-route',
    );
    expect(container.querySelector('[data-loop-boundary-fact="coalesced"]')).toHaveAttribute(
      'data-loop-boundary-route-id',
      'entry-b-route',
    );
    rerender(<BoundaryFactSurface facts={succeeded} />);
    expect(container.querySelector('[data-loop-boundary-fact="Succeeded"]')).toHaveAttribute(
      'data-loop-boundary-route-id',
      'success-route',
    );
    rerender(<BoundaryFactSurface facts={exhausted} />);
    expect(container.querySelector('[data-loop-boundary-fact="Exhausted"]')).toHaveAttribute(
      'data-loop-boundary-route-id',
      'exhausted-route',
    );
  });
});
