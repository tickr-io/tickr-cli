import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { TenantInfo, Workflow } from '@/api/client';
import { ThemeProvider } from '@/contexts/ThemeContext';
import { deriveTenantLifecycle } from '@/contexts/TenantLifecycleContext';
import { Layout } from './Layout';
import { SettingsPage } from '@/pages/SettingsPage';
import { WorkflowsPage } from '@/pages/WorkflowsPage';

vi.mock('@/api/hooks', async (importOriginal) => {
  const actual = (await importOriginal()) as Record<string, unknown>;
  return {
    ...actual,
    useTenant: vi.fn(),
    useWorkflows: vi.fn(),
    useSetWorkflowStatus: vi.fn(),
  };
});

import { useSetWorkflowStatus, useTenant, useWorkflows } from '@/api/hooks';

const mockTenant = vi.mocked(useTenant);
const mockWorkflows = vi.mocked(useWorkflows);
const mockSetStatus = vi.mocked(useSetWorkflowStatus);

function tenant(lifecycle: TenantInfo['lifecycle']): TenantInfo {
  return {
    slug: 'gentle-comet',
    id: '4f1c0000-0000-5000-8000-000000000000',
    workflow_count: 1,
    tier: 'guest',
    lease_deadline: '2030-01-01T00:00:00Z',
    drain_deadline: '2030-01-01T00:05:00Z',
    lifecycle,
    mutation_admission: lifecycle === 'active' ? 'allowed' : 'closed',
    guest_frontend_url: 'https://guest.tickr.io',
  };
}
function renderRoute(path: string, element: React.ReactNode) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <ThemeProvider>
        <MemoryRouter initialEntries={[path]}>
          <Routes>
            <Route element={<Layout />}>
              <Route path={path} element={element} />
            </Route>
          </Routes>
        </MemoryRouter>
      </ThemeProvider>
    </QueryClientProvider>,
  );
}

describe('Guest lifecycle Console surface', () => {
  beforeEach(() => {
    mockTenant.mockReset();
    mockWorkflows.mockReset();
    mockSetStatus.mockReset();
    mockSetStatus.mockReturnValue({
      mutate: vi.fn(),
      isPending: false,
      data: undefined,
      error: null,
      variables: undefined,
    } as never);
  });

  it('closes local mutation admission at exact durable deadlines', () => {
    const projection = tenant('active');
    const leaseDeadline = Date.parse(projection.lease_deadline!);
    const drainDeadline = Date.parse(projection.drain_deadline!);
    expect(deriveTenantLifecycle(projection, leaseDeadline - 1).lifecycle).toBe('active');
    expect(deriveTenantLifecycle(projection, leaseDeadline)).toMatchObject({
      lifecycle: 'draining',
      mutationAllowed: false,
    });
    expect(deriveTenantLifecycle(projection, drainDeadline)).toMatchObject({
      lifecycle: 'expired',
      mutationAllowed: false,
    });
  });

  it('distinguishes Active and Draining with their fixed deadlines', () => {
    mockTenant.mockReturnValue({ data: tenant('active'), isLoading: false, isError: false } as never);
    const active = renderRoute('/settings', <SettingsPage />);
    expect(screen.getByText('Guest session active')).toBeInTheDocument();
    expect(screen.getByText('2030-01-01T00:00:00Z')).toBeInTheDocument();
    active.unmount();

    mockTenant.mockReturnValue({ data: tenant('draining'), isLoading: false, isError: false } as never);
    renderRoute('/settings', <SettingsPage />);
    expect(screen.getByText('Guest session draining')).toBeInTheDocument();
    expect(screen.getByText(/Existing work may finish until the drain deadline/)).toBeInTheDocument();
    expect(screen.getByText('Closed')).toBeInTheDocument();
  });

  it('keeps Workflow diagnostics visible while mutation controls are inaccessible', () => {
    mockTenant.mockReturnValue({ data: tenant('draining'), isLoading: false, isError: false } as never);
    mockWorkflows.mockReturnValue({
      data: [
        {
          id: 'wf-1',
          namespace: 'default',
          slug: 'diagnostic-flow',
          name: 'Diagnostic flow',
          trigger: 'FireNow',
          version: 1,
          build_status: 'Ready',
          status: 'Active',
          build_version: 1,
          latest_run_state: 'Completed',
          completed_runs: 3,
        } satisfies Workflow,
      ],
      isLoading: false,
      error: null,
      refetch: vi.fn(),
    } as never);

    renderRoute('/workflows', <WorkflowsPage />);
    expect(screen.getByText('Diagnostic flow')).toBeInTheDocument();
    expect(screen.getByText('Read only')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Deactivate' })).not.toBeInTheDocument();
    expect(screen.getByText(/local definitions/i)).toBeInTheDocument();
  });

  it('keeps the expired Installation selected and hands off fresh flows through the CLI', () => {
    mockTenant.mockReturnValue({ data: tenant('expired'), isLoading: false, isError: false } as never);
    renderRoute('/settings', <SettingsPage />);

    expect(screen.getByText('Guest session expired')).toBeInTheDocument();
    expect(screen.getByText(/never copy, merge, promote, or overwrite/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Start fresh Guest' }));
    expect(screen.getByText('tickr setup --guest --frontend https://guest.tickr.io')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Sign up' }));
    expect(
      screen.getByText(
        'tickr auth login --provider email --frontend https://guest.tickr.io',
      ),
    ).toBeInTheDocument();
  });
});
