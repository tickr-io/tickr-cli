import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation, useNavigate } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { InstanceSnapshot, LoopActivationSummary, LoopHistory } from '@/api/client';
import {
  useCancelRun,
  useInstanceLoopHistory,
  useInstanceReplays,
  useInstanceSnapshot,
} from '@/api/hooks';
import { resolveLoopActivationSelection } from '@/lib/loopActivation';
import { InstanceDetailPage } from '@/pages/InstanceDetailPage';
import { InstanceLoopActivationInspector } from './InstanceLoopActivationInspector';

vi.mock('@/api/hooks', async (importOriginal) => {
  const actual = (await importOriginal()) as object;
  return {
    ...actual,
    useCancelRun: vi.fn(),
    useInstanceLoopHistory: vi.fn(),
    useInstanceReplays: vi.fn(),
    useInstanceSnapshot: vi.fn(),
  };
});

const root: LoopActivationSummary = {
  loop_id: 'loop-root',
  name: 'Review cycle',
  activation_id: 'activation-root',
  parent_activation_id: null,
  replaces_activation_id: null,
  replaced_by_activation_id: null,
  entry_member_id: 'draft',
  current_member_id: 'inner-loop',
  iteration: 2,
  max_iterations: 5,
  state: 'Running',
  failure_reason: null,
  terminal_provenance: null,
  current_child_activation_id: 'activation-child',
  started_at: '2026-08-25T10:00:00Z',
  ended_at: null,
};

const child: LoopActivationSummary = {
  loop_id: 'loop-child',
  name: 'Issue repair',
  activation_id: 'activation-child',
  parent_activation_id: root.activation_id,
  replaces_activation_id: 'activation-interrupted',
  replaced_by_activation_id: 'activation-replacement',
  entry_member_id: 'review',
  current_member_id: 'repair',
  iteration: 3,
  max_iterations: 4,
  state: 'Failed',
  failure_reason: 'TaskFailed',
  terminal_provenance: 'Recovery',
  current_child_activation_id: null,
  started_at: '2026-08-25T10:01:00Z',
  ended_at: '2026-08-25T10:04:00Z',
};

const replacement: LoopActivationSummary = {
  ...child,
  activation_id: 'activation-replacement',
  replaces_activation_id: child.activation_id,
  replaced_by_activation_id: null,
  state: 'Running',
  failure_reason: null,
  terminal_provenance: null,
  started_at: '2026-08-25T10:05:00Z',
  ended_at: null,
};

const history: LoopHistory = {
  definitions: [],
  activations: [replacement, child, root],
  turns: [
    {
      turn_id: 'turn-child',
      completion_id: 'completion-child',
      loop_id: child.loop_id,
      activation_id: child.activation_id,
      parent_activation_id: root.activation_id,
      iteration: 3,
      member_id: 'repair',
      member_kind: 'task',
      task_instance_id: 'task-instance-repair',
      attempt: 0,
      started_at: '2026-08-25T10:02:00Z',
      ended_at: '2026-08-25T10:03:00Z',
      outcome: 'Completed',
      emitted_control: 'fail',
    },
    {
      turn_id: 'turn-other',
      completion_id: 'completion-other',
      loop_id: root.loop_id,
      activation_id: root.activation_id,
      parent_activation_id: null,
      iteration: 2,
      member_id: 'draft',
      member_kind: 'task',
      task_instance_id: 'task-instance-draft',
      attempt: 0,
      started_at: '2026-08-25T10:00:00Z',
      ended_at: '2026-08-25T10:01:00Z',
      outcome: 'Completed',
      emitted_control: '',
    },
  ],
  ignored_events: [
    {
      audit_id: 'audit-child',
      task_instance_id: 'task-instance-repair',
      event_kind: 'TaskCompleted',
      received: { loop_id: child.loop_id, activation_id: child.activation_id, iteration: 2 },
      current: { loop_id: child.loop_id, activation_id: child.activation_id, iteration: 3 },
      reason: 'stale iteration',
      received_at: '2026-08-25T10:03:30Z',
    },
  ],
  command_outcomes: [],
  activations_truncated: false,
  records_truncated: false,
};

function snapshotWithLoopHistory(): InstanceSnapshot {
  return {
    id: 'instance-1',
    workflow_instance_code: 'WI-LOOP01',
    workflow_id: 'workflow-1',
    name: 'Review workflow',
    workflow_name: 'review',
    workflow_version: 1,
    state: 'InProgress',
    scheduled_at: '2026-08-25T10:00:00Z',
    triggered_at: '2026-08-25T10:00:00Z',
    started_at: '2026-08-25T10:00:00Z',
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
    version: 0,
    applied_patches: [],
    version_snapshots: {},
    version_closures: {},
    lifetime_evidence_availability: 'available',
    loop_history: history,
  };
}

function LocationProbe() {
  const location = useLocation();
  const navigate = useNavigate();
  return (
    <div>
      <output data-testid="location">{location.search}</output>
      <button type="button" onClick={() => navigate(-1)}>
        Back
      </button>
      <button type="button" onClick={() => navigate(1)}>
        Forward
      </button>
    </div>
  );
}

beforeEach(() => {
  vi.mocked(useInstanceSnapshot).mockReturnValue({
    data: snapshotWithLoopHistory(),
    error: null,
    refetch: vi.fn(),
    dataUpdatedAt: Date.now(),
    isFetching: false,
  } as never);
  vi.mocked(useInstanceLoopHistory).mockReturnValue({
    data: undefined,
    isSuccess: true,
    hasNextPage: false,
    isFetchingNextPage: false,
    isLoading: false,
    fetchNextPage: vi.fn(),
  } as never);
  vi.mocked(useInstanceReplays).mockReturnValue({ data: [], error: null } as never);
  vi.mocked(useCancelRun).mockReturnValue({ isPending: false, mutate: vi.fn() } as never);
});

describe('Loop activation inspector', () => {
  it('shows one activation facts, lineage, turns, audits, and recovery navigation', async () => {
    const onSelectActivation = vi.fn();
    const selection = resolveLoopActivationSelection(history, child.activation_id, true);
    render(
      <InstanceLoopActivationInspector
        history={history}
        selection={selection}
        loadingPinnedActivation={false}
        canLoadOlder={false}
        loadingOlder={false}
        onSelectActivation={onSelectActivation}
        onFollowCurrent={vi.fn()}
        onLoadOlder={vi.fn()}
      />,
    );

    const facts = screen.getByRole('region', { name: 'Activation facts' });
    expect(within(facts).getByText(/Issue repair · loop-child/)).toBeInTheDocument();
    expect(within(facts).getByText(child.activation_id)).toBeInTheDocument();
    expect(within(facts).getByText(root.activation_id)).toBeInTheDocument();
    expect(within(facts).getByText('review')).toBeInTheDocument();
    expect(within(facts).getByText('repair')).toBeInTheDocument();
    expect(within(facts).getByText('3 / 4')).toBeInTheDocument();
    expect(within(facts).getByText('Failed')).toBeInTheDocument();
    expect(within(facts).getByText('TaskFailed')).toBeInTheDocument();

    const lineage = screen.getByRole('region', { name: 'Pinned activation lineage' });
    expect(within(lineage).getByText('1. Review cycle')).toBeInTheDocument();
    expect(within(lineage).getByText('2. Issue repair')).toBeInTheDocument();

    const turns = screen.getByRole('region', { name: 'Activation turn history' });
    expect(within(turns).getByText('repair')).toBeInTheDocument();
    expect(within(turns).queryByText('draft')).not.toBeInTheDocument();
    expect(screen.getByText('stale iteration')).toBeInTheDocument();

    await userEvent.click(
      screen.getByRole('button', { name: child.replaced_by_activation_id! }),
    );
    expect(onSelectActivation).toHaveBeenCalledWith(replacement.activation_id);
  });

  it('uses one query parameter for pin, follow-current, reload, and browser navigation', async () => {
    render(
      <MemoryRouter
        initialEntries={[
          `/workflows/workflow-1/instances/instance-1?activation=${child.activation_id}`,
        ]}
      >
        <Routes>
          <Route
            path="/workflows/:workflowId/instances/:instanceId"
            element={
              <>
                <InstanceDetailPage />
                <LocationProbe />
              </>
            }
          />
        </Routes>
      </MemoryRouter>,
    );

    expect(screen.getByRole('combobox', { name: 'Loop activation' })).toHaveValue(
      child.activation_id,
    );
    fireEvent.change(screen.getByRole('combobox', { name: 'Loop activation' }), {
      target: { value: root.activation_id },
    });
    expect(screen.getByTestId('location')).toHaveTextContent(`activation=${root.activation_id}`);

    await userEvent.click(screen.getByRole('button', { name: 'Follow current' }));
    expect(screen.getByTestId('location')).not.toHaveTextContent('activation=');
    expect(screen.getByRole('combobox', { name: 'Loop activation' })).toHaveValue(
      replacement.activation_id,
    );

    await userEvent.click(screen.getByRole('button', { name: 'Back' }));
    await waitFor(() =>
      expect(screen.getByTestId('location')).toHaveTextContent(`activation=${root.activation_id}`),
    );
    expect(screen.getByRole('combobox', { name: 'Loop activation' })).toHaveValue(
      root.activation_id,
    );

    await userEvent.click(screen.getByRole('button', { name: 'Forward' }));
    await waitFor(() => expect(screen.getByTestId('location')).not.toHaveTextContent('activation='));
  });

  it('clears stale and impossible explicit selections through follow-current', async () => {
    const cycle = {
      ...root,
      activation_id: 'activation-cycle',
      parent_activation_id: 'activation-cycle',
    };
    const impossibleHistory = { ...history, activations: [cycle, replacement, root] };
    const impossible = resolveLoopActivationSelection(impossibleHistory, cycle.activation_id, true);
    expect(impossible.invalidRequested).toBe(true);
    expect(impossible.mode).toBe('follow-current');
    expect(impossible.selected?.activation_id).toBe(replacement.activation_id);

    const pending = resolveLoopActivationSelection(history, 'activation-not-loaded', false);
    expect(pending.needsMoreHistory).toBe(true);
    expect(pending.invalidRequested).toBe(false);

    render(
      <MemoryRouter
        initialEntries={[
          '/workflows/workflow-1/instances/instance-1?activation=activation-stale',
        ]}
      >
        <Routes>
          <Route
            path="/workflows/:workflowId/instances/:instanceId"
            element={
              <>
                <InstanceDetailPage />
                <LocationProbe />
              </>
            }
          />
        </Routes>
      </MemoryRouter>,
    );
    await waitFor(() =>
      expect(screen.getByTestId('location')).not.toHaveTextContent('activation='),
    );
    expect(screen.getByRole('combobox', { name: 'Loop activation' })).toHaveValue(
      replacement.activation_id,
    );
  });
});
