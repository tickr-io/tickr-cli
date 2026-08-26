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
import type { InstanceContext, InstanceSnapshot } from '@/api/client';
import {
  useCancelRun,
  useInstanceContext,
  useInstanceLoopHistory,
  useInstanceReplays,
  useInstanceSnapshot,
} from '@/api/hooks';
import { InstanceDetailPage } from './InstanceDetailPage';

vi.mock('@/api/hooks', async (importOriginal) => {
  const actual = (await importOriginal()) as object;
  return {
    ...actual,
    useInstanceSnapshot: vi.fn(),
    useInstanceLoopHistory: vi.fn(),
    useCancelRun: vi.fn(),
    useInstanceReplays: vi.fn(),
    useInstanceContext: vi.fn(),
  };
});

const SIGNAL_ID = '11111111-1111-1111-1111-111111111111';
const snapshot = {
  id: 'instance-1',
  workflow_instance_code: 'WI-TEST01',
  workflow_id: 'workflow-1',
  workflow_name: 'settlement',
  workflow_version: 4,
  name: 'Settlement run',
  state: 'Completed',
  scheduled_at: '2026-08-23T12:00:00Z',
  triggered_at: '2026-08-23T12:00:01Z',
  started_at: '2026-08-23T12:00:02Z',
  completed_at: '2026-08-23T12:05:00Z',
  transitions: [],
  triggered_by: { kind: 'External', signal_id: SIGNAL_ID, name: 'settlement-ready' },
  tags: {},
  storage: 'archive',
  task_count: 0,
  completed_tasks: 0,
  tasks: [],
  task_instances: [],
  graph: { start: 'start', end: 'end', nodes: [], edges: [] },
  routing_variables: {},
} as InstanceSnapshot;

const context: InstanceContext = {
  storage: 'archive',
  run: { availability: 'available', complete: true, entries: [] },
  trigger: {
    availability: 'available',
    complete: true,
    entries: [
      {
        name: 'account-id',
        kind: 'string',
        value: 'acct-7',
        secret: false,
        present: true,
        producer: `signal · ${SIGNAL_ID}`,
        created_at: '2026-08-23T12:00:01Z',
      },
    ],
  },
  gates: [],
};

function HistoryState() {
  const location = useLocation();
  const navigate = useNavigate();
  return (
    <>
      <output data-testid="location-search">{location.search}</output>
      <button type="button" onClick={() => navigate(-1)}>
        Browser back
      </button>
      <button type="button" onClick={() => navigate(1)}>
        Browser forward
      </button>
    </>
  );
}

function renderPage(initialEntry: string) {
  return render(
    <MemoryRouter initialEntries={[initialEntry]}>
      <HistoryState />
      <Routes>
        <Route
          path="/workflows/:workflowId/instances/:instanceId"
          element={<InstanceDetailPage />}
        />
      </Routes>
    </MemoryRouter>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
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
  vi.mocked(useCancelRun).mockReturnValue({ isPending: false, mutate: vi.fn() } as never);
  vi.mocked(useInstanceReplays).mockReturnValue({
    data: [],
    isLoading: false,
    error: null,
  } as never);
  vi.mocked(useInstanceContext).mockReturnValue({
    data: context,
    error: null,
    refetch: vi.fn(),
  } as never);
});

describe('Workflow instance Context navigation', () => {
  it('uses keyboard-operable URL state and browser history for the trigger action', async () => {
    const user = userEvent.setup();
    renderPage('/workflows/workflow-1/instances/instance-1?tab=overview');
    const action = screen.getByRole('button', { name: 'View trigger context' });
    expect(action).toBeVisible();

    action.focus();
    await user.keyboard('{Enter}');

    await waitFor(() =>
      expect(screen.getByRole('tab', { name: 'Context' })).toHaveAttribute(
        'data-state',
        'active',
      ),
    );
    expect(screen.getByTestId('location-search')).toHaveTextContent(
      '?tab=context&scope=trigger',
    );
    const triggerGroup = document.querySelector('[data-context-scope="trigger"]');
    await waitFor(() => expect(triggerGroup).toHaveFocus());

    await user.click(screen.getByRole('button', { name: 'Browser back' }));
    expect(screen.getByRole('tab', { name: 'Overview' })).toHaveAttribute(
      'data-state',
      'active',
    );

    await user.click(screen.getByRole('button', { name: 'Browser forward' }));
    expect(screen.getByRole('tab', { name: 'Context' })).toHaveAttribute('data-state', 'active');
    expect(screen.getByTestId('location-search')).toHaveTextContent(
      '?tab=context&scope=trigger',
    );
    await waitFor(() =>
      expect(document.querySelector('[data-context-scope="trigger"]')).toHaveFocus(),
    );
  });

  it('restores a shared trigger deep-link and rejects an unknown selected group', async () => {
    const shared = renderPage(
      '/workflows/workflow-1/instances/instance-1?tab=context&scope=trigger',
    );
    expect(screen.getByRole('tab', { name: 'Context' })).toHaveAttribute('data-state', 'active');
    await waitFor(() =>
      expect(document.querySelector('[data-context-scope="trigger"]')).toHaveFocus(),
    );
    shared.unmount();

    renderPage('/workflows/workflow-1/instances/instance-1?tab=context&scope=gate%3Amissing');
    expect(screen.getByText('Context group unavailable')).toBeInTheDocument();
    expect(screen.getByText(/gate:missing/)).toBeInTheDocument();
    expect(document.querySelector('[data-selected="true"]')).toBeNull();
  });
});
