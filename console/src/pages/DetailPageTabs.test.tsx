import { render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { InstanceSnapshot } from '@/api/client';
import {
  useCancelRun,
  useCancelTask,
  useInstanceSnapshot,
  useInstanceReplays,
  useReplayRun,
} from '@/api/hooks';
import { InstanceDetailPage } from './InstanceDetailPage';
import { TaskDetailPage } from './TaskDetailPage';

vi.mock('@/api/hooks', async (importOriginal) => {
  const actual = (await importOriginal()) as object;
  return {
    ...actual,
    useInstanceSnapshot: vi.fn(),
    useCancelRun: vi.fn(),
    useInstanceReplays: vi.fn(),
    useCancelTask: vi.fn(),
    useReplayRun: vi.fn(),
  };
});

const snapshot: InstanceSnapshot = {
  id: 'instance-1',
  workflow_instance_code: 'WI-CX8BJJ',
  workflow_id: 'workflow-1',
  name: 'Deploy the settlement service',
  workflow_name: 'settlement_deploy',
  workflow_version: 4,
  state: 'InProgress',
  scheduled_at: '2026-08-18T02:22:00Z',
  triggered_at: '2026-08-18T02:22:00Z',
  started_at: '2026-08-18T02:22:01Z',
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
      max_attempts: 1,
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
      attempt: 0,
      started_at: '2026-08-18T02:22:01Z',
      completed_at: null,
      cancel_reason: null,
      kill_confirmation: null,
      transitions: [],
    },
  ],
  graph: { start: 'start', end: 'end', nodes: [], edges: [] },
  routing_variables: {},
};

function renderRoute(path: string, element: React.ReactNode) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route
          path="/workflows/:workflowId/instances/:instanceId"
          element={element}
        />
        <Route
          path="/workflows/:workflowId/instances/:instanceId/tasks/:taskId"
          element={element}
        />
      </Routes>
    </MemoryRouter>,
  );
}

describe('detail-page URL tabs', () => {
  beforeEach(() => {
    vi.mocked(useInstanceSnapshot).mockReturnValue({
      data: snapshot,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
    } as never);
    vi.mocked(useInstanceReplays).mockReturnValue({
      data: [],
      isLoading: false,
      error: null,
    } as never);
    vi.mocked(useCancelRun).mockReturnValue({
      isPending: false,
      mutate: vi.fn(),
    } as never);
    vi.mocked(useCancelTask).mockReturnValue({
      isPending: false,
      mutate: vi.fn(),
    } as never);
    vi.mocked(useReplayRun).mockReturnValue({
      isPending: false,
      mutate: vi.fn(),
      error: null,
    } as never);
  });

  it('opens an Instance view from its tab query parameter', () => {
    renderRoute(
      '/workflows/workflow-1/instances/instance-1?tab=gates',
      <InstanceDetailPage />,
    );

    expect(screen.getByRole('tab', { name: 'Gates' })).toHaveAttribute('data-state', 'active');
    expect(screen.getByText('No gates on this instance')).toBeInTheDocument();
  });

  it('opens a Task instance view from its tab query parameter', () => {
    renderRoute(
      '/workflows/workflow-1/instances/instance-1/tasks/task-instance-1?tab=gates',
      <TaskDetailPage />,
    );

    expect(screen.getByRole('tab', { name: 'Gates' })).toHaveAttribute('data-state', 'active');
    expect(screen.getByText('Plain dependencies')).toBeInTheDocument();
  });

  it('falls back to Overview for an unknown tab value', () => {
    renderRoute(
      '/workflows/workflow-1/instances/instance-1?tab=unknown',
      <InstanceDetailPage />,
    );

    expect(screen.getByRole('tab', { name: 'Overview' })).toHaveAttribute('data-state', 'active');
  });
});
