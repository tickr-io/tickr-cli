import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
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

let seqCounter = 0;
function ev(event_type: string, over: Partial<Event> = {}): Event {
  seqCounter += 1;
  return {
    seq: seqCounter,
    id: `00000000-0000-0000-0000-${String(seqCounter).padStart(12, '0')}`,
    ts: new Date(Date.now() - 5_000).toISOString(),
    event_type,
    payload: { [event_type]: {} },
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

  it('category filters isolate the matching slice; Cluster filter does not exist', () => {
    setTail([ev('WorkflowTriggered'), ev('TaskQueued'), ev('GateOutcome')]);
    renderPage();
    expect(screen.queryByRole('button', { name: 'Cluster' })).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Task' }));
    const rows = screen.getAllByTestId('event-row');
    expect(rows).toHaveLength(1);
    expect(within(rows[0]).getByText('TaskQueued')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'All' }));
    expect(screen.getAllByTestId('event-row')).toHaveLength(3);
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
    const serverEvent = ev('WorkflowInstanceCreated', {
      external_event_id: '123e4567-e89b-12d3-a456-426614174000',
      external_event_code: 'EV-41JVPA',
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
      `/activity/events/${serverEvent.external_event_id}`,
    );
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: 'Server Event detail' })).not.toBeInTheDocument();
  });
});
