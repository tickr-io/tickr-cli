import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import { MemoryRouter, Routes, Route } from 'react-router-dom';
import type { Workflow } from '@/api/client';
import { WorkflowsPage } from './WorkflowsPage';

vi.mock('@/api/hooks', () => ({
  useWorkflows: vi.fn(),
  useSetWorkflowStatus: vi.fn(),
}));
import { useSetWorkflowStatus, useWorkflows } from '@/api/hooks';
import type { SetWorkflowStatusMutation, WorkflowsQueryResult } from '@/api/hooks';

const mockUse = vi.mocked(useWorkflows);
const mockSetStatus = vi.mocked(useSetWorkflowStatus);
const mutateStatus = vi.fn();

function wf(name: string, over: Partial<Workflow> = {}): Workflow {
  return {
    id: `id-${name}`,
    namespace: 'default',
    slug: name,
    name,
    trigger: 'FireNow',
    version: 1,
    build_status: 'Ready',
    status: 'Active',
    build_version: 1,
    latest_run_state: 'Completed',
    completed_runs: 3,
    ...over,
  };
}

function setData(data: Workflow[] | undefined, isLoading = false) {
  mockUse.mockReturnValue({
    data,
    isLoading,
    error: null,
    refetch: vi.fn(),
  } as unknown as WorkflowsQueryResult);
}

function renderPage() {
  return render(
    <MemoryRouter initialEntries={['/']}>
      <Routes>
        <Route path="/" element={<WorkflowsPage />} />
        <Route path="/workflows/:id" element={<div>detail-page</div>} />
      </Routes>
    </MemoryRouter>,
  );
}

describe('WorkflowsPage', () => {
  beforeEach(() => {
    mockUse.mockReset();
    mutateStatus.mockReset();
    mockSetStatus.mockReturnValue({
      data: undefined,
      error: null,
      isPending: false,
      variables: undefined,
      mutate: mutateStatus,
    } as unknown as SetWorkflowStatusMutation);
  });

  it('renders definition status and its application-settled action', () => {
    setData([wf('alpha')]);
    renderPage();
    const headers = screen.getAllByRole('columnheader').map((h) => h.textContent);
    expect(headers).toEqual([
      'Name',
      'Trigger',
      'Version',
      'Build',
      'Status',
      'Latest run',
      'Completed runs',
      'Action',
    ]);
    expect(screen.getByRole('button', { name: 'Deactivate' })).toBeInTheDocument();
  });

  it('requests the opposite immutable status without navigating the row', () => {
    setData([wf('alpha')]);
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Deactivate' }));
    expect(mutateStatus).toHaveBeenCalledWith({
      workflowId: 'id-alpha',
      target: 'Inactive',
    });
    expect(screen.queryByText('detail-page')).not.toBeInTheDocument();
  });

  it('sorts rows alphabetically by name regardless of payload order', () => {
    setData([wf('charlie'), wf('alpha'), wf('bravo')]);
    renderPage();
    const rows = screen.getAllByRole('row').slice(1); // drop header row
    const names = rows.map((r) => within(r).getAllByRole('cell')[0].textContent);
    expect(names).toEqual([
      'alphadefault.alphaid-alpha',
      'bravodefault.bravoid-bravo',
      'charliedefault.charlieid-charlie',
    ]);
  });

  it('navigates to the workflow detail route when a row is clicked', () => {
    setData([wf('alpha')]);
    renderPage();
    fireEvent.click(screen.getByText('alpha'));
    expect(screen.getByText('detail-page')).toBeInTheDocument();
  });

  it('filters client-side on the name+id substring', () => {
    setData([wf('alpha'), wf('beta')]);
    renderPage();
    fireEvent.change(screen.getByPlaceholderText('Search workflows…'), {
      target: { value: 'bet' },
    });
    expect(screen.getByText('beta')).toBeInTheDocument();
    expect(screen.queryByText('alpha')).not.toBeInTheDocument();
  });

  it('shows the unfiltered empty state when no workflows exist', () => {
    setData([]);
    renderPage();
    expect(screen.getByText('No workflows registered')).toBeInTheDocument();
  });

  it('shows the filtered empty state when a search matches nothing', () => {
    setData([wf('alpha')]);
    renderPage();
    fireEvent.change(screen.getByPlaceholderText('Search workflows…'), {
      target: { value: 'zzz' },
    });
    expect(screen.getByText('No workflows match')).toBeInTheDocument();
  });
});
