import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import {
  MemoryRouter,
  Route,
  Routes,
  useLocation,
  useNavigate,
} from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { InstanceSnapshot } from '@/api/client';
import {
  useCancelRun,
  useCancelTask,
  useInstanceSnapshot,
  useInstanceLoopHistory,
  useInstanceReplays,
  useReplayRun,
  usePatchSource,
  useWorkflowDetail,
} from '@/api/hooks';
import { InstanceDetailPage } from './InstanceDetailPage';
import { TaskDetailPage } from './TaskDetailPage';

vi.mock('@/api/hooks', async (importOriginal) => {
  const actual = (await importOriginal()) as object;
  return {
    ...actual,
    useInstanceSnapshot: vi.fn(),
    useInstanceLoopHistory: vi.fn(),
    useCancelRun: vi.fn(),
    useInstanceReplays: vi.fn(),
    useCancelTask: vi.fn(),
    useReplayRun: vi.fn(),
    usePatchSource: vi.fn(),
    useWorkflowDetail: vi.fn(),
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

function LocationProbe() {
  const location = useLocation();
  const navigate = useNavigate();
  return (
    <>
      <output data-testid="location">
        {location.pathname}
        {location.search}
      </output>
      <button type="button" onClick={() => navigate(-1)}>
        Browser back
      </button>
    </>
  );
}

function renderRoute(path: string, element: React.ReactNode) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route
          path="/workflows/:workflowId/instances/:instanceId"
          element={
            <>
              {element}
              <LocationProbe />
            </>
          }
        />
        <Route
          path="/workflows/:workflowId/instances/:instanceId/tasks/:taskId"
          element={
            <>
              {element}
              <LocationProbe />
            </>
          }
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
    vi.mocked(useInstanceLoopHistory).mockReturnValue({
      data: undefined,
      isSuccess: true,
      hasNextPage: false,
      isFetchingNextPage: false,
      isLoading: false,
      fetchNextPage: vi.fn(),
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
    vi.mocked(usePatchSource).mockReturnValue({
      data: {
        patch_key: 'patch-1',
        source: 'ops = []',
        source_format: 'nickel',
        applied_version: 1,
      },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
    } as never);
    vi.mocked(useWorkflowDetail).mockReturnValue({
      data: undefined,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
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

  it('opens a Patch marker source through durable URL state and browser back', async () => {
    const patchedSnapshot = {
      ...snapshot,
      version: 1,
      graph: {
        start: 'start',
        end: 'end',
        nodes: [
          {
            id: 'task-1',
            code: 'T1',
            kind: 'task',
            ground: 'pending',
            grounded_at: null,
          },
        ],
        edges: [],
      },
      applied_patches: [
        {
          patch_key: 'patch-1',
          prior_version: 0,
          version: 1,
          provenance: 'external',
          applied_at: '2026-08-25T12:00:00Z',
          reason: null,
          ops: [{ op: 'AddNode', node_id: 'task-1', sources: [], targets: [] }],
          minted_map: {},
        },
      ],
      version_snapshots: {
        '0': { start: 'start', end: 'end', nodes: [], edges: [] },
      },
    } as unknown as InstanceSnapshot;
    vi.mocked(useInstanceSnapshot).mockReturnValue({
      data: patchedSnapshot,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
    } as never);
    const { container } = renderRoute(
      '/workflows/workflow-1/instances/instance-1?tab=graph',
      <InstanceDetailPage />,
    );

    const marker = await waitFor(() => {
      const element = container.querySelector('[data-patch-key="patch-1"]');
      expect(element).not.toBeNull();
      return element!;
    });
    fireEvent.click(marker);
    expect(screen.getByTestId('location')).toHaveTextContent(
      '/workflows/workflow-1/instances/instance-1?tab=code&instanceVersion=1',
    );
    expect(screen.getByRole('tab', { name: 'Code' })).toHaveAttribute(
      'data-state',
      'active',
    );

    fireEvent.click(screen.getByRole('button', { name: 'Browser back' }));
    expect(screen.getByTestId('location')).toHaveTextContent(
      '/workflows/workflow-1/instances/instance-1?tab=graph',
    );
    expect(screen.getByRole('tab', { name: 'Graph' })).toHaveAttribute(
      'data-state',
      'active',
    );
  });
});
