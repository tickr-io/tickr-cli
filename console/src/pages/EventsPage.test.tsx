import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import browserFixture from '@/test/fixtures/event-log-enrichment.json';
import type { Event } from '@/api/client';
import type { UseQueryResult } from '@tanstack/react-query';
import type { EventTail } from '@/api/hooks';
import { EventsPage } from './EventsPage';

vi.mock('@/api/hooks', async () => {
  const actual = await vi.importActual<typeof import('@/api/hooks')>('@/api/hooks');
  return { ...actual, useEventTail: vi.fn(), useServerEvent: vi.fn() };
});
import { useEventTail, useServerEvent } from '@/api/hooks';

const mockTail = vi.mocked(useEventTail);
const mockServerEvent = vi.mocked(useServerEvent);
let seqCounter = 0;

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
    default:
      return { kind: 'unknown', raw_event_type: eventType };
  }
}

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

function setTail(events: Event[], over: Partial<EventTail> = {}): EventTail {
  const tail: EventTail = {
    events,
    newSeqs: new Set<number>(),
    isLoading: false,
    isFetching: false,
    error: null,
    matchingCount: events.length,
    snapshotHighWater: Math.max(0, ...events.map((event) => event.seq)),
    pageStart: events.length > 0 ? 1 : 0,
    olderCursor: null,
    newerCursor: null,
    atLiveHead: true,
    loadOlder: vi.fn(),
    loadNewer: vi.fn(),
    returnToLive: vi.fn(),
    ...over,
  };
  mockTail.mockReturnValue(tail);
  return tail;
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

describe('EventsPage retained history', () => {
  it('renders normalized Event rows newest-first with vocabulary intact', () => {
    setTail([ev('WorkflowCompleted'), ev('TaskQueued'), ev('GateDispatched')]);
    renderPage();
    const rows = screen.getAllByTestId('event-row');
    expect(rows).toHaveLength(3);
    expect(within(rows[0]).getByText('WorkflowCompleted')).toBeInTheDocument();
    expect(screen.getByText('workflow completed')).toBeInTheDocument();
    expect(screen.getByText('What changed')).toBeInTheDocument();
    expect(screen.getByText('Raw type')).toBeInTheDocument();
    expect(screen.getAllByTestId('event-time-band').length).toBeGreaterThan(0);
  });
  it('renders Loop summaries, operational fact chips, filters, and exact types', () => {
    const workflowInstanceId = 'aaaaaaaa-1111-2222-3333-444444444444';
    const loopId = 'bbbbbbbb-1111-2222-3333-444444444444';
    const activationId = 'cccccccc-1111-2222-3333-444444444444';
    const loopEvent = ev('LoopControlIgnored', {
      normalized: {
        subject: {
          kind: 'Loop',
          id: loopId,
          code: 'LP-REVIEW',
          name: 'review',
          workflow_id: null,
          workflow_instance_id: workflowInstanceId,
        },
        references: [],
        facts: {
          kind: 'loop_control_ignored',
          workflow_instance_id: workflowInstanceId,
          activation_id: activationId,
          parent_activation_id: null,
          iteration: 4,
          command: 'done',
          cause: 'first-terminal-wins',
        },
      },
    });
    setTail([loopEvent]);

    renderPage();

    expect(screen.getByText('Loop control ignored')).toBeInTheDocument();
    expect(screen.getByLabelText('Loop review')).toBeInTheDocument();
    expect(screen.getByLabelText(`Activation ${activationId}`)).toBeInTheDocument();
    expect(screen.getByLabelText('Iteration 4')).toBeInTheDocument();
    expect(screen.getByLabelText('Command done')).toBeInTheDocument();
    expect(screen.getByLabelText('Cause first-terminal-wins')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Loop' })).toBeInTheDocument();
    expect(screen.getByRole('option', { name: 'LoopActivated' })).toBeInTheDocument();
    expect(screen.queryByRole('option', { name: 'TickReceived' })).not.toBeInTheDocument();
  });


  it('renders a fixed 200-row page with a snapshot matching range and opaque navigation', () => {
    const events = Array.from({ length: 200 }, () => ev('TaskQueued'));
    const tail = setTail(events, {
      matchingCount: 4_821,
      snapshotHighWater: 9_114,
      olderCursor: 'opaque-older',
    });
    renderPage();

    expect(screen.getAllByTestId('event-row')).toHaveLength(200);
    expect(screen.getByText('1–200 of 4,821 matching Events')).toBeInTheDocument();
    expect(screen.getByText('high-water 9114')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Newer' })).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Older' }));
    expect(tail.loadOlder).toHaveBeenCalledTimes(1);
  });

  it('sends structured complete-history filters and clears every dimension without filtering loaded rows', () => {
    setTail([ev('WorkflowTriggered'), ev('TaskQueued')], { matchingCount: 2 });
    renderPage();

    fireEvent.click(screen.getByRole('button', { name: 'Task' }));
    fireEvent.click(screen.getByRole('button', { name: 'Gate' }));
    fireEvent.click(screen.getByRole('button', { name: 'Loop' }));
    fireEvent.click(screen.getByRole('button', { name: 'Failure' }));
    fireEvent.change(screen.getByLabelText('Exact Event type'), {
      target: { value: 'TaskFailed' },
    });
    fireEvent.change(screen.getByLabelText('Occurred after'), {
      target: { value: '2026-08-24T10:00' },
    });
    fireEvent.change(screen.getByLabelText('Occurred before'), {
      target: { value: '2026-08-25T11:30' },
    });
    const workflowId = '11111111-1111-4111-8111-111111111111';
    fireEvent.change(screen.getByLabelText('Workflow UUID'), {
      target: { value: workflowId },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Apply' }));

    expect(mockTail).toHaveBeenLastCalledWith(true, {
      occurred_after: new Date('2026-08-24T10:00').toISOString(),
      occurred_before: new Date('2026-08-25T11:30').toISOString(),
      category: ['Task', 'Gate', 'Loop'],
      attention: ['Failure'],
      event_type: ['TaskFailed'],
      workflow_id: workflowId,
    });
    // Structured filters are server-owned: the currently loaded mixed page is
    // not post-filtered while its replacement request is in flight.
    expect(screen.getAllByTestId('event-row')).toHaveLength(2);

    fireEvent.click(screen.getByRole('button', { name: /Clear filters/ }));
    expect(mockTail).toHaveBeenLastCalledWith(true, {});
  });

  it('renders sparse complete-history matches as a normal short page', () => {
    const first = ev('GateTimeoutFired');
    const second = ev('GateTimeoutFired');
    setTail([first, second], {
      matchingCount: 2,
      snapshotHighWater: 18_900,
    });
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Failure' }));

    expect(mockTail).toHaveBeenLastCalledWith(true, { attention: ['Failure'] });
    expect(screen.getAllByTestId('event-row')).toHaveLength(2);
    expect(screen.getByText('1–2 of 2 matching Events')).toBeInTheDocument();
  });

  it('exposes common complete-history filters before the full filter panel', () => {
    setTail([ev('TaskFailed')]);
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Failures only' }));
    expect(mockTail).toHaveBeenLastCalledWith(true, { attention: ['Failure'] });
    fireEvent.click(screen.getByRole('button', { name: 'Waiting only' }));
    expect(mockTail).toHaveBeenLastCalledWith(true, { attention: ['Failure', 'Waiting'] });
  });

  it('keeps Find on this page explicitly local to loaded names and codes', async () => {
    const alpha = ev('TaskQueued');
    alpha.normalized.subject = {
      kind: 'TaskInstance',
      id: alpha.id,
      name: 'Reconcile alpha orders',
      code: 'TI-ALPHA',
    };
    const beta = ev('TaskQueued');
    beta.normalized.subject = {
      kind: 'TaskInstance',
      id: beta.id,
      name: 'Ship beta orders',
      code: 'TI-BETA',
    };
    setTail([alpha, beta], { matchingCount: 4_821 });
    const user = userEvent.setup();
    renderPage();

    await user.type(screen.getByLabelText('Find on this page'), 'alpha');
    expect(screen.getAllByTestId('event-row')).toHaveLength(1);
    expect(screen.getByText('Reconcile alpha orders')).toBeInTheDocument();
    expect(screen.getByText(/1 visible on this page/)).toBeInTheDocument();
    expect(screen.getByText(/local to 2 loaded rows/)).toBeInTheDocument();
    expect(mockTail).toHaveBeenLastCalledWith(true, {});
  });

  it('preserves the paused snapshot and filters, while Return to live resumes and refreshes', () => {
    const tail = setTail([ev('TaskStarted')], {
      matchingCount: 450,
      snapshotHighWater: 300,
      atLiveHead: false,
      newerCursor: 'opaque-newer',
    });
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: 'Task' }));
    fireEvent.click(screen.getByRole('button', { name: 'Pause Event updates' }));

    expect(mockTail).toHaveBeenLastCalledWith(false, { category: ['Task'] });
    expect(screen.getByText('Paused snapshot')).toBeInTheDocument();
    expect(screen.getByText('1–1 of 450 matching Events')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Return to live' }));
    expect(tail.returnToLive).toHaveBeenCalledTimes(1);
    expect(mockTail).toHaveBeenLastCalledWith(true, { category: ['Task'] });
  });

  it('shows honest complete-history, local-search, and preserved-page error states', async () => {
    setTail([], { matchingCount: 0 });
    const { rerender } = renderPage();
    expect(screen.getByText('No events yet')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Workflow' }));
    expect(screen.getByText('No matching events')).toBeInTheDocument();

    const named = ev('TaskQueued');
    named.normalized.subject = {
      kind: 'TaskInstance',
      id: named.id,
      name: 'Only retained row',
      code: 'TI-001',
    };
    setTail([named], { error: new Error('cursor does not match active filters') });
    rerender(
      <MemoryRouter>
        <EventsPage />
      </MemoryRouter>,
    );
    expect(screen.getByRole('alert')).toHaveTextContent(/visible snapshot is preserved/i);
    expect(screen.getByRole('alert')).toHaveTextContent(/cursor does not match active filters/i);

    await userEvent.type(screen.getByLabelText('Find on this page'), 'missing');
    expect(screen.getByText('No loaded row matches')).toBeInTheDocument();
  });

  it('opens the exact normalized evidence inspector from keyboard selection', async () => {
    setTail(browserFixture as unknown as Event[], {
      matchingCount: browserFixture.length,
      snapshotHighWater: 9_001,
    });
    const user = userEvent.setup();
    renderPage();

    const inspect = screen.getByRole('button', { name: /Inspect task completed/ });
    inspect.focus();
    await user.keyboard('{Enter}');
    expect(inspect).toHaveAttribute('aria-pressed', 'true');
    expect(inspect.closest('[data-testid="event-row"]')).toHaveAttribute('data-selected', 'true');
    expect(screen.getByRole('complementary', { name: 'Selected Event facts' })).toBeInTheDocument();
    fireEvent.click(screen.getByText('Raw payload · unchanged evidence'));
    expect(screen.getByText(/collapsed until opened/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(inspect).toHaveAttribute('aria-pressed', 'false');
  });

  it('keeps the live-head loading and projection failure states truthful', () => {
    setTail([], { isLoading: true, isFetching: true });
    renderPage();
    expect(screen.getByText('Loading history…')).toBeInTheDocument();

    setTail([], { error: new Error('events projection unavailable') });
    renderPage();
    expect(screen.getByText(/events projection unavailable/)).toBeInTheDocument();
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
