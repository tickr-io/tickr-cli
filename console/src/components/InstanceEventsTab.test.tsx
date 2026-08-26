import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, waitFor, act, fireEvent, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import type { Event, EventPage } from '@/api/client';
import { EventsPage } from '@/pages/EventsPage';
import { InstanceEventsTab, TaskEventsTab } from './InstanceEventsTab';

vi.mock('@/api/client', async () => {
  const actual = await vi.importActual<Record<string, unknown>>('@/api/client');
  return { ...actual, api: { GET: vi.fn() } };
});
import { api } from '@/api/client';

const mockGet = vi.mocked(api.GET as unknown as (...args: unknown[]) => Promise<unknown>);

interface MockRequestOptions {
  params?: { query?: Record<string, unknown> };
}

/** Test seam for the in-process openapi-fetch call options captured by vi. */
function requestQuery(options: unknown): Record<string, unknown> {
  // The mock intercepts this generated client call before transport serialization.
  const requestOptions = options as MockRequestOptions;
  return requestOptions.params?.query ?? {};
}

function ev(seq: number, event_type: string): Event {
  const id = `00000000-0000-0000-0000-${String(seq).padStart(12, '0')}`;
  const facts: Event['normalized']['facts'] =
    event_type === 'TaskQueued'
      ? { kind: 'task_queued', task_instance_id: id }
      : event_type === 'WorkflowFailed'
        ? { kind: 'workflow_failed', workflow_instance_id: id }
        : { kind: 'workflow_completed', workflow_instance_id: id };
  return {
    seq,
    id,
    server_event_code: `SE-${String(seq).padStart(6, '0')}`,
    ts: new Date(Date.now() - 5_000).toISOString(),
    event_type,
    payload: { [event_type]: {} },
    normalized: { subject: null, references: [], facts },
  };
}

function page(items: Event[], over: Partial<EventPage> = {}): EventPage {
  return {
    items,
    matching_count: items.length,
    snapshot_high_water: Math.max(0, ...items.map((event) => event.seq)),
    older_cursor: null,
    newer_cursor: null,
    at_live_head: true,
    ...over,
  };
}

function ok(value: EventPage) {
  return { data: value, error: undefined, response: { ok: true, status: 200, statusText: 'OK' } };
}

function queryAt(index: number): Record<string, unknown> {
  return requestQuery(mockGet.mock.calls[index][1]);
}

beforeEach(() => {
  vi.clearAllMocks();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('retained Event history hooks and instance tabs', () => {
  it('keeps an older 200-row snapshot stable under arrivals and returns to a fresh live head', async () => {
    let liveReads = 0;
    mockGet.mockImplementation((_path: unknown, opts: unknown) => {
      const query = requestQuery(opts);
      if (query.cursor === 'older-v1') {
        return Promise.resolve(
          ok(
            page([ev(3, 'TaskQueued'), ev(2, 'TaskQueued'), ev(1, 'TaskQueued')], {
              matching_count: 203,
              snapshot_high_water: 203,
              newer_cursor: 'newer-v1',
              at_live_head: false,
            }),
          ),
        );
      }
      liveReads += 1;
      return Promise.resolve(
        ok(
          liveReads === 1
            ? page([ev(203, 'WorkflowCompleted'), ev(202, 'TaskQueued')], {
                matching_count: 203,
                snapshot_high_water: 203,
                older_cursor: 'older-v1',
              })
            : page([ev(204, 'WorkflowFailed'), ev(203, 'WorkflowCompleted')], {
                matching_count: 204,
                snapshot_high_water: 204,
                older_cursor: 'older-v2',
              }),
        ),
      );
    });

    vi.useFakeTimers({ shouldAdvanceTime: true });
    render(
      <MemoryRouter>
        <InstanceEventsTab instanceId="11111111-1111-4111-8111-111111111111" active />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getByText('1–2 of 203 matching Events')).toBeInTheDocument());

    fireEvent.click(screen.getByRole('button', { name: 'Older' }));
    await waitFor(() => expect(screen.getByText('201–203 of 203 matching Events')).toBeInTheDocument());
    expect(queryAt(1)).toEqual({ cursor: 'older-v1' });
    const callsOnOlderPage = mockGet.mock.calls.length;

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(mockGet).toHaveBeenCalledTimes(callsOnOlderPage);
    expect(screen.getAllByText('TaskQueued')).toHaveLength(3);

    fireEvent.click(screen.getByRole('button', { name: 'Return to live' }));
    await waitFor(() => expect(screen.getByText('1–2 of 204 matching Events')).toBeInTheDocument());
    expect(queryAt(mockGet.mock.calls.length - 1)).toEqual({});
    expect(screen.getByText('WorkflowFailed')).toBeInTheDocument();
  });

  it('polls the full newest live-head page without an incremental client cursor', async () => {
    let reads = 0;
    mockGet.mockImplementation(() => {
      reads += 1;
      return Promise.resolve(
        ok(
          reads === 1
            ? page([ev(3, 'WorkflowCompleted'), ev(2, 'TaskQueued'), ev(1, 'TaskQueued')])
            : page([ev(4, 'WorkflowFailed'), ev(3, 'WorkflowCompleted'), ev(2, 'TaskQueued')]),
        ),
      );
    });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    render(
      <MemoryRouter>
        <InstanceEventsTab instanceId="11111111-1111-4111-8111-111111111111" active />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getAllByTestId('event-row')).toHaveLength(3));

    await act(async () => {
      await vi.advanceTimersByTimeAsync(5_000);
    });
    await waitFor(() => expect(screen.getByText('WorkflowFailed')).toBeInTheDocument());
    expect(screen.getByText('WorkflowFailed').closest('[data-testid="event-row"]')).toHaveClass(
      'animate-in',
    );
    expect(queryAt(0)).toEqual({});
    expect(queryAt(1)).toEqual({});
    expect(screen.getAllByTestId('event-row')).toHaveLength(3);
  });

  it('ignores an in-flight live-head poll after the operator pauses', async () => {
    let finishPoll: ((response: ReturnType<typeof ok>) => void) | undefined;
    const pendingPoll = new Promise<ReturnType<typeof ok>>((resolve) => {
      finishPoll = resolve;
    });
    mockGet
      .mockResolvedValueOnce(
        ok(
          page([ev(10, 'WorkflowCompleted')], {
            matching_count: 10,
            snapshot_high_water: 10,
          }),
        ),
      )
      .mockReturnValueOnce(pendingPoll);
    vi.useFakeTimers({ shouldAdvanceTime: true });
    render(
      <MemoryRouter>
        <EventsPage />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getByText('1–1 of 10 matching Events')).toBeInTheDocument());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5_000);
    });
    expect(mockGet).toHaveBeenCalledTimes(2);

    fireEvent.click(screen.getByRole('button', { name: 'Pause Event updates' }));
    await act(async () => {
      if (finishPoll) {
        finishPoll(
          ok(
            page([ev(11, 'WorkflowFailed')], {
              matching_count: 11,
              snapshot_high_water: 11,
            }),
          ),
        );
        await pendingPoll;
      }
    });

    expect(screen.getByText('Paused snapshot')).toBeInTheDocument();
    const rows = screen.getAllByTestId('event-row');
    expect(rows).toHaveLength(1);
    expect(within(rows[0]).getByText('WorkflowCompleted')).toBeInTheDocument();
    expect(within(rows[0]).queryByText('WorkflowFailed')).not.toBeInTheDocument();
    expect(screen.getByText('1–1 of 10 matching Events')).toBeInTheDocument();
  });

  it('drops an opaque cursor whenever a structured filter changes', async () => {
    mockGet.mockImplementation((_path: unknown, opts: unknown) => {
      const query = requestQuery(opts);
      if (query.cursor === 'older-unfiltered') {
        return Promise.resolve(
          ok(
            page([ev(1, 'WorkflowCompleted')], {
              matching_count: 201,
              newer_cursor: 'newer-unfiltered',
              at_live_head: false,
            }),
          ),
        );
      }
      return Promise.resolve(
        ok(
          page([ev(201, 'TaskQueued')], {
            matching_count: query.category ? 1 : 201,
            older_cursor: query.category ? null : 'older-unfiltered',
          }),
        ),
      );
    });
    render(
      <MemoryRouter>
        <EventsPage />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getByRole('button', { name: 'Older' })).toBeEnabled());
    fireEvent.click(screen.getByRole('button', { name: 'Older' }));
    await waitFor(() => expect(queryAt(1)).toEqual({ cursor: 'older-unfiltered' }));

    fireEvent.click(screen.getByRole('button', { name: 'Task' }));
    await waitFor(() => expect(queryAt(2)).toEqual({ category: ['Task'] }));
    expect(queryAt(2)).not.toHaveProperty('cursor');
  });

  it('preserves the visible snapshot when the server rejects an opaque cursor', async () => {
    mockGet
      .mockResolvedValueOnce(
        ok(
          page([ev(200, 'WorkflowCompleted')], {
            matching_count: 400,
            older_cursor: 'cursor-bound-to-old-filter',
          }),
        ),
      )
      .mockResolvedValueOnce({
        data: undefined,
        error: 'cursor does not match active filters',
        response: { ok: false, status: 400, statusText: 'Bad Request' },
      });
    render(
      <MemoryRouter>
        <InstanceEventsTab instanceId="11111111-1111-4111-8111-111111111111" active />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getByRole('button', { name: 'Older' })).toBeEnabled());
    fireEvent.click(screen.getByRole('button', { name: 'Older' }));

    await waitFor(() =>
      expect(screen.getByRole('alert')).toHaveTextContent(/cursor does not match active filters/i),
    );
    expect(screen.getByTestId('event-row')).toBeInTheDocument();
    expect(screen.getByText('1–1 of 400 matching Events')).toBeInTheDocument();
  });

  it('uses the exact instance routes and preserves normalized inspector parity', async () => {
    mockGet.mockResolvedValue(ok(page([ev(8, 'WorkflowCompleted')])));
    const { rerender } = render(
      <MemoryRouter>
        <InstanceEventsTab instanceId="11111111-1111-4111-8111-111111111111" active />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getByTestId('event-row')).toBeInTheDocument());
    expect(mockGet.mock.calls[0][0]).toBe('/api/workflows/instances/{id}/events');
    fireEvent.click(screen.getByRole('button', { name: /Inspect workflow completed/ }));
    expect(screen.getByRole('heading', { name: 'workflow completed' })).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));

    vi.clearAllMocks();
    rerender(
      <MemoryRouter>
        <TaskEventsTab
          instanceId="11111111-1111-4111-8111-111111111111"
          taskId="22222222-2222-4222-8222-222222222222"
          active
        />
      </MemoryRouter>,
    );
    await waitFor(() => expect(mockGet).toHaveBeenCalled());
    expect(mockGet.mock.calls[0][0]).toBe(
      '/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events',
    );
  });

  it('shows an honest empty state for an exact instance with no retained Events', async () => {
    mockGet.mockResolvedValue(ok(page([])));
    render(
      <MemoryRouter>
        <InstanceEventsTab instanceId="11111111-1111-4111-8111-111111111111" active />
      </MemoryRouter>,
    );
    await waitFor(() => expect(screen.getByText('No events yet')).toBeInTheDocument());
  });
});
