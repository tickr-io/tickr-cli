import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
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
  useInstanceReplays,
  useInstanceLoopHistory,
  useInstanceSnapshot,
} from '@/api/hooks';
import { InstanceDetailPage } from './InstanceDetailPage';

vi.mock('@/api/hooks', async (importOriginal) => {
  const actual = (await importOriginal()) as object;
  return {
    ...actual,
    useCancelRun: vi.fn(),
    useInstanceReplays: vi.fn(),
    useInstanceLoopHistory: vi.fn(),
    useInstanceSnapshot: vi.fn(),
  };
});

vi.mock('@/components/InstanceGraphTab', () => ({
  InstanceGraphTab: ({
    selectedVersion,
    onSelectVersion,
  }: {
    selectedVersion: number | null;
    onSelectVersion: (version: number | null) => void;
  }) => (
    <section aria-label="Graph test surface">
      <output data-testid="graph-version">{String(selectedVersion)}</output>
      <button type="button" onClick={() => onSelectVersion(1)}>
        Select v1 on Graph
      </button>
    </section>
  ),
}));

vi.mock('@/components/InstanceCodeTab', () => ({
  InstanceCodeTab: ({
    selectedVersion,
    onOpenGraph,
  }: {
    selectedVersion: number | null;
    onOpenGraph: () => void;
  }) => (
    <section aria-label="Code test surface">
      <output data-testid="code-version">{String(selectedVersion)}</output>
      <button type="button" onClick={onOpenGraph}>
        Focus on Graph
      </button>
    </section>
  ),
}));

const snapshot = {
  id: 'instance-1',
  workflow_id: 'workflow-1',
  name: 'Patch history reader',
  workflow_name: 'patch_history_reader',
  workflow_version: 4,
  version: 2,
  state: 'InProgress',
  scheduled_at: '2026-08-23T09:00:00Z',
  triggered_at: '2026-08-23T09:00:00Z',
  started_at: '2026-08-23T09:00:01Z',
  completed_at: null,
  transitions: [],
  triggered_by: { kind: 'Manual', signal_id: null, name: null },
  tags: {},
  storage: 'live',
  task_count: 0,
  completed_tasks: 0,
  tasks: [],
  task_instances: [],
  graph: { start: 'start', end: 'end', nodes: [], edges: [] },
  routing_variables: {},
  applied_patches: [],
} as unknown as InstanceSnapshot;

function HistoryControls() {
  const location = useLocation();
  const navigate = useNavigate();
  return (
    <aside>
      <output data-testid="location-search">{location.search}</output>
      <button type="button" onClick={() => navigate(-1)}>
        Back
      </button>
      <button type="button" onClick={() => navigate(1)}>
        Forward
      </button>
    </aside>
  );
}

describe('Instance version URL navigation', () => {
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
  });

  it('survives tab changes, reload state, and browser back and forward', async () => {
    const user = userEvent.setup();
    render(
      <MemoryRouter
        initialEntries={[
          '/workflows/workflow-1/instances/instance-1?tab=graph&instanceVersion=0',
        ]}
      >
        <Routes>
          <Route
            path="/workflows/:workflowId/instances/:instanceId"
            element={
              <>
                <InstanceDetailPage />
                <HistoryControls />
              </>
            }
          />
        </Routes>
      </MemoryRouter>,
    );

    expect(screen.getByTestId('graph-version')).toHaveTextContent('0');
    await user.click(screen.getByRole('button', { name: 'Select v1 on Graph' }));
    await waitFor(() =>
      expect(screen.getByTestId('location-search')).toHaveTextContent(
        '?tab=graph&instanceVersion=1',
      ),
    );

    await user.click(screen.getByRole('tab', { name: 'Code' }));
    await waitFor(() =>
      expect(screen.getByTestId('code-version')).toHaveTextContent('1'),
    );
    expect(screen.getByTestId('location-search')).toHaveTextContent(
      '?tab=code&instanceVersion=1',
    );

    await user.click(screen.getByRole('button', { name: 'Focus on Graph' }));
    await waitFor(() =>
      expect(screen.getByRole('tab', { name: 'Graph' })).toHaveAttribute(
        'data-state',
        'active',
      ),
    );
    expect(screen.getByTestId('graph-version')).toHaveTextContent('1');

    await user.click(screen.getByRole('button', { name: 'Back' }));
    await waitFor(() =>
      expect(screen.getByTestId('code-version')).toHaveTextContent('1'),
    );
    await user.click(screen.getByRole('button', { name: 'Back' }));
    await waitFor(() =>
      expect(screen.getByTestId('graph-version')).toHaveTextContent('1'),
    );
    await user.click(screen.getByRole('button', { name: 'Back' }));
    await waitFor(() =>
      expect(screen.getByTestId('graph-version')).toHaveTextContent('0'),
    );

    await user.click(screen.getByRole('button', { name: 'Forward' }));
    await waitFor(() =>
      expect(screen.getByTestId('graph-version')).toHaveTextContent('1'),
    );
    await user.click(screen.getByRole('button', { name: 'Forward' }));
    await waitFor(() =>
      expect(screen.getByTestId('code-version')).toHaveTextContent('1'),
    );
  });
  it('passes a malformed durable selection through as unavailable', () => {
    render(
      <MemoryRouter
        initialEntries={[
          '/workflows/workflow-1/instances/instance-1?tab=code&instanceVersion=wat',
        ]}
      >
        <Routes>
          <Route
            path="/workflows/:workflowId/instances/:instanceId"
            element={<InstanceDetailPage />}
          />
        </Routes>
      </MemoryRouter>,
    );

    expect(screen.getByTestId('code-version')).toHaveTextContent('NaN');
  });
});
