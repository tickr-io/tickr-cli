import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { TaskGraphTab } from '@/components/TaskGraphTab';

const taskMember = (id: string) => ({ member: { TaskId: id } });
const childMember = (id: string) => ({ member: { ChildLoopId: id } });

const definition = {
  name: 'nested-breadcrumbs',
  tasks: ['prepare', 'inspect', 'repair', 'publish'].map((id) => ({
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
  loop_regions: [
    {
      loop_id: 'outer',
      name: 'outer',
      parent_loop_id: null,
      members: [taskMember('prepare'), childMember('inner'), taskMember('publish')],
    },
    {
      loop_id: 'inner',
      name: 'inner',
      parent_loop_id: 'outer',
      members: [taskMember('inspect'), taskMember('repair')],
    },
  ],
  task_graph: { edges: {} },
};

function cameraState(viewport: Element): string {
  return [
    viewport.getAttribute('data-camera-scale'),
    viewport.getAttribute('data-camera-x'),
    viewport.getAttribute('data-camera-y'),
  ].join(':');
}

describe('loop-breadcrumbs', () => {
  it('shows authored ancestors and moves the camera only through explicit fit actions', () => {
    const { container } = render(<TaskGraphTab definition={definition} />);
    const viewport = container.querySelector<HTMLElement>('.hg-viewport')!;
    const initialCamera = cameraState(viewport);
    const inspect = container.querySelector<HTMLElement>('[data-task="inspect"]')!;

    fireEvent.click(inspect);

    expect(cameraState(viewport)).toBe(initialCamera);
    expect(
      [...container.querySelectorAll('[data-graph-containment-breadcrumbs] button')].map(
        (button) => button.textContent,
      ),
    ).toEqual(['Workflow', 'outer', 'inner']);
    expect(container.querySelector('[data-graph-breadcrumb="inner"]')).toHaveAttribute(
      'aria-current',
      'location',
    );

    fireEvent.click(screen.getByRole('button', { name: 'Fit selection' }));
    expect(cameraState(viewport)).not.toBe(initialCamera);

    fireEvent.click(container.querySelector<HTMLElement>('[data-graph-breadcrumb="outer"]')!);
    expect(container.querySelector('[data-loop-region="outer"]')).toHaveAttribute(
      'data-selected',
      'true',
    );
    expect(screen.getByRole('heading', { name: 'Loop region outer' })).toBeInTheDocument();

    fireEvent.click(container.querySelector<HTMLElement>('[data-graph-breadcrumb="workflow"]')!);
    expect(cameraState(viewport)).toBe(initialCamera);
    expect(
      [...container.querySelectorAll('[data-graph-containment-breadcrumbs] button')].map(
        (button) => button.textContent,
      ),
    ).toEqual(['Workflow']);
  });
});
