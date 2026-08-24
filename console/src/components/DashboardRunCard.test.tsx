import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ClockInstance, InstanceSnapshot } from '@/api/client';
import { useInstanceSnapshot } from '@/api/hooks';
import { DashboardRunCard } from './DashboardRunCard';

vi.mock('@/api/hooks', () => ({
  useInstanceSnapshot: vi.fn(),
}));

const mockSnapshot = vi.mocked(useInstanceSnapshot);
const instance: ClockInstance = {
  id: 'instance-1',
  workflow_instance_code: 'WI-CX8BJJ',
  workflow_id: 'workflow-1',
  name: 'Deploy the settlement service',
  workflow_name: 'settlement_deploy',
  scheduled_at: '2026-08-18T02:22:00Z',
  state: 'InProgress',
};
const snapshot: InstanceSnapshot = {
  id: instance.id,
  workflow_instance_code: instance.workflow_instance_code,
  workflow_id: instance.workflow_id,
  name: instance.name,
  workflow_name: instance.workflow_name,
  workflow_version: 4,
  state: instance.state,
  scheduled_at: instance.scheduled_at,
  triggered_at: instance.scheduled_at,
  started_at: instance.scheduled_at,
  completed_at: null,
  transitions: [],
  triggered_by: { kind: 'Manual', signal_id: null, name: null },
  tags: {},
  storage: 'live',
  task_count: 1,
  completed_tasks: 0,
  tasks: [
    {
      id: 'task-definition-1',
      name: 'Wait for approval',
      task_type: 'RegularTask',
      max_attempts: 3,
      timeout_secs: 300,
      nix_expression_path: '/workflow.ncl',
      inputs: [],
      outputs: [],
      secrets: [],
      routing_vars: [],
      emits: [],
    },
  ],
  task_instances: [
    {
      id: 'task-instance-1',
      task_instance_code: 'TI-CX8BJJ',
      task_id: 'task-definition-1',
      name: 'Wait for approval',
      task_type: 'RegularTask',
      state: 'InProgress',
      executor_id: null,
      attempt: 1,
      started_at: instance.scheduled_at,
      completed_at: null,
      cancel_reason: null,
      kill_confirmation: null,
      transitions: [],
    },
  ],
  graph: { start: 'start', end: 'end', nodes: [], edges: [] },
  routing_variables: {},
};

function renderCard(expanded: boolean, onExpandedChange = vi.fn(), onNavigate = vi.fn()) {
  return {
    ...render(
      <MemoryRouter>
        <DashboardRunCard
          instance={instance}
          expanded={expanded}
          onExpandedChange={onExpandedChange}
          onNavigate={onNavigate}
        />
      </MemoryRouter>,
    ),
    onExpandedChange,
    onNavigate,
  };
}

describe('DashboardRunCard', () => {
  beforeEach(() => {
    mockSnapshot.mockReset();
    mockSnapshot.mockReturnValue({
      data: snapshot,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
    } as never);
  });

  it('keeps Run views visible while the lazy Task region is collapsed', () => {
    const { onExpandedChange } = renderCard(false);

    expect(mockSnapshot).toHaveBeenCalledWith(instance.id, { enabled: false });
    expect(screen.getByRole('link', { name: instance.name })).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1',
    );
    expect(screen.getByRole('link', { name: 'Graph' })).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1?tab=graph',
    );
    expect(screen.getByRole('link', { name: 'Gates' })).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1?tab=gates',
    );
    expect(screen.queryByText('Task instances')).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Tasks' }));
    expect(onExpandedChange).toHaveBeenCalledWith(true);
  });

  it('renders each minted Task instance with direct Logs, Gates, and Events routes', () => {
    const { onNavigate } = renderCard(true);

    expect(mockSnapshot).toHaveBeenCalledWith(instance.id, { enabled: true });
    expect(screen.getByText('1 minted · 1 declared')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Wait for approval' })).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1/tasks/task-instance-1',
    );
    expect(screen.getByText('attempt 2 / 3')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Logs' })).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1/tasks/task-instance-1?tab=logs',
    );
    expect(screen.getAllByRole('link', { name: 'Gates' })[1]).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1/tasks/task-instance-1?tab=gates',
    );
    expect(screen.getByRole('link', { name: 'Events' })).toHaveAttribute(
      'href',
      '/workflows/workflow-1/instances/instance-1/tasks/task-instance-1?tab=events',
    );

    fireEvent.click(screen.getByRole('link', { name: 'Logs' }));
    expect(onNavigate).toHaveBeenCalledOnce();
  });
});
