import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import browserFixture from '@/test/fixtures/event-log-enrichment.json';
import type { Event } from '@/api/client';
import type { UseQueryResult } from '@tanstack/react-query';
import { EventsPage } from './EventsPage';

vi.mock('@/api/hooks', async () => {
  const actual = await vi.importActual<typeof import('@/api/hooks')>('@/api/hooks');
  return { ...actual, useEventTail: vi.fn(), useServerEvent: vi.fn() };
});
import { useEventTail, useServerEvent, type EventTail } from '@/api/hooks';

const mockTail = vi.mocked(useEventTail);
const mockServerEvent = vi.mocked(useServerEvent);


function factsFor(eventType: string, identity: string): Event['normalized']['facts'] {
  switch (eventType) {
    case 'WorkflowCompleted':
      return { kind: 'workflow_completed', workflow_instance_id: identity };
    case 'WorkflowTriggered':
      return { kind: 'workflow_triggered', workflow_instance_id: identity };
    case 'TaskQueued':
      return { kind: 'task_queued', task_instance_id: identity };
    case 'TaskStarted':
      return {
        kind: 'task_started',
        task_instance_id: identity,
        workflow_instance_id: identity,
        task_id: identity,
        executor_id: identity,
      };
    case 'GateDispatched':
      return { kind: 'gate_dispatched', workflow_instance_id: identity, edge_id: identity };
    case 'GateOutcome':
      return {
        kind: 'gate_outcome',
        workflow_instance_id: identity,
        edge_id: identity,
        signal_id: identity,
      };
    default:
      return { kind: 'unknown', raw_event_type: eventType };
  }
}
let seqCounter = 0;
function ev(event_type: string, over: Partial<Event> = {}): Event {
  seqCounter += 1;
  const id = `00000000-0000-0000-0000-${String(seqCounter).padStart(12, '0')}`;
  return {
    seq: seqCounter,
    id,
    ts: new Date(Date.now() - 5_000).toISOString(),
    event_type,
    payload: { [event_type]: {} },
    normalized: {
      subject: null,
      references: [],
      facts: factsFor(event_type, id),
    },
    ...over,
    server_event_code: over.server_event_code ?? `SE-${String(seqCounter).padStart(6, '0')}`,
  };
}

function setTail(events: Event[], over: Partial<EventTail> = {}) {
  mockTail.mockReturnValue({
    events,
    newSeqs: new Set<number>(),
    isLoading: false,
    error: null,
    ...over,
  });
}

function renderPage() {
  return render(
    <MemoryRouter>
      <EventsPage />
    </MemoryRouter>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  seqCounter = 0;
  mockServerEvent.mockReturnValue({
    data: undefined,
    isLoading: false,
    error: null,
  } as UseQueryResult<Event, Error>);
});

describe('EventsPage', () => {
  it('renders real event rows newest-first with vocabulary intact', () => {
    setTail([ev('WorkflowCompleted'), ev('TaskQueued'), ev('GateDispatched')]);
    renderPage();
    const rows = screen.getAllByTestId('event-row');
    expect(rows).toHaveLength(3);
    expect(within(rows[0]).getByText('WorkflowCompleted')).toBeInTheDocument();
    expect(screen.getByText('workflow completed')).toBeInTheDocument();
  });

  it('opens the evidence inspector from keyboard selection and preserves selected-row treatment', async () => {
    setTail([ev('WorkflowCompleted')]);
    const user = userEvent.setup();
    renderPage();
    const row = screen.getByTestId('event-row');
    const inspect = screen.getByRole('button', { name: /Inspect workflow completed/ });
    inspect.focus();
    await user.keyboard('{Enter}');
    expect(inspect).toHaveAttribute('aria-pressed', 'true');
    expect(row).toHaveAttribute('data-selected', 'true');
    expect(screen.getByRole('heading', { name: 'workflow completed' })).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(inspect).toHaveAttribute('aria-pressed', 'false');
  });

  it('renders the dense browser fixture and opens large evidence without clipping it from the inspector', () => {
    setTail(browserFixture as unknown as Event[]);
    render(
      <MemoryRouter>
        <EventsPage />
      </MemoryRouter>,
    );
    expect(screen.getAllByTestId('event-row')).toHaveLength(browserFixture.length);
    expect(screen.getByText(/Extract and reconcile every outstanding order/)).toBeInTheDocument();
    expect(screen.getByText(/reason LivenessTimeout/)).toBeInTheDocument();
    expect(screen.getByText(/routing alpha, very_large_value/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /Inspect task completed/ }));
    fireEvent.click(screen.getByText('Raw payload · unchanged evidence'));
    expect(screen.getByText(/collapsed until opened/)).toBeInTheDocument();
  });

  it('category filters expose entity families and every lifecycle outcome', () => {
    setTail([
      ev('WorkflowTriggered'),
      ev('TaskQueued'),
      ev('GateOutcome'),
      ev('WorkflowCompleted'),
      ev('TaskFailed'),
      ev('TaskCancelled'),
      ev('TaskParked'),
    ]);
    renderPage();
    expect(screen.queryByRole('button', { name: 'Cluster' })).not.toBeInTheDocument();

    const expectedCounts = {
      Task: 4,
      Gate: 1,
      Success: 1,
      Failure: 1,
      Cancelled: 1,
      Waiting: 1,
    };
    for (const [filter, count] of Object.entries(expectedCounts)) {
      fireEvent.click(screen.getByRole('button', { name: filter }));
      expect(screen.getAllByTestId('event-row')).toHaveLength(count);
    }

    fireEvent.click(screen.getByRole('button', { name: 'All' }));
    expect(screen.getAllByTestId('event-row')).toHaveLength(7);
  });

  it('pause flips the tail inactive and resume re-activates it', () => {
    setTail([ev('TaskStarted')]);
    renderPage();
    expect(mockTail).toHaveBeenLastCalledWith(true);
    expect(screen.getByText(/Live · polling/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Pause' }));
    expect(mockTail).toHaveBeenLastCalledWith(false);
    expect(screen.getByText(/Paused · polling/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Resume' }));
    expect(mockTail).toHaveBeenLastCalledWith(true);
  });

  it('states the liveness story in the footer', () => {
    setTail([ev('TaskStarted')]);
    renderPage();
    expect(screen.getByText(/~10–17s of occurring/)).toBeInTheDocument();
    expect(screen.getByText(/history is durable/)).toBeInTheDocument();
    expect(screen.getByText(/Showing 1 of 1 buffered/)).toBeInTheDocument();
  });

  it('shows the error state only when there is nothing buffered to show', () => {
    setTail([], { error: new Error('events projection unavailable') });
    renderPage();
    expect(screen.getByText(/events projection unavailable/)).toBeInTheDocument();

    // With a buffer, a transient poll failure degrades silently (stale tail
    // beats an error wall).
    setTail([ev('TaskStarted')], { error: new Error('boom') });
    renderPage();
    expect(screen.getAllByTestId('event-row').length).toBeGreaterThan(0);
  });

  it('renders the empty state before any events exist', () => {
    setTail([]);
    renderPage();
    expect(screen.getByText('No events yet')).toBeInTheDocument();
  });

  it('makes routed Server Event evidence focusable and Escape-closeable', () => {
    const externalEventId = '123e4567-e89b-12d3-a456-426614174000';
    const serverEvent = ev('WorkflowInstanceCreated');
    serverEvent.normalized.references.push({
      kind: 'ExternalEvent',
      id: externalEventId,
      code: 'EV-41JVPA',
      name: null,
      workflow_id: null,
      workflow_instance_id: null,
    });
    setTail([serverEvent]);
    mockServerEvent.mockReturnValue({
      data: serverEvent,
      isLoading: false,
      error: null,
    } as UseQueryResult<Event, Error>);
    render(
      <MemoryRouter initialEntries={[`/events/${serverEvent.id}`]}>
        <Routes>
          <Route path="/events" element={<EventsPage />} />
          <Route path="/events/:serverEventId" element={<EventsPage />} />
        </Routes>
      </MemoryRouter>,
    );

    expect(screen.getByRole('dialog', { name: 'Server Event detail' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Close detail' })).toHaveFocus();
    expect(screen.getByRole('button', { name: 'Reveal full Event UUID' }).closest('a')).toBeNull();
    expect(screen.getByRole('link', { name: 'Open External Event' })).toHaveAttribute(
      'href',
      `/activity/events/${externalEventId}`,
    );
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: 'Server Event detail' })).not.toBeInTheDocument();
  });
});
