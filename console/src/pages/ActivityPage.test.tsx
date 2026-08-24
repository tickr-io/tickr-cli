import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, within } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import type { UseQueryResult } from '@tanstack/react-query';
import { ActivityPage } from './ActivityPage';
import type {
  ActivityEvent,
  ActivityEventDetail,
  ActivityEventsPage,
  ActivitySignal,
  ActivitySignalDetail,
  ActivitySignalsPage,
} from '@/api/client';

vi.mock('@/api/hooks', () => ({
  useActivityEvents: vi.fn(),
  useActivitySignals: vi.fn(),
  useActivityEvent: vi.fn(),
  useActivitySignal: vi.fn(),
}));

import {
  useActivityEvent,
  useActivityEvents,
  useActivitySignal,
  useActivitySignals,
} from '@/api/hooks';

const eventId = '123e4567-e89b-12d3-a456-426614174000';
const signalId = '223e4567-e89b-12d3-a456-426614174000';
const workflowId = '323e4567-e89b-12d3-a456-426614174000';
const workflowInstanceId = '423e4567-e89b-12d3-a456-426614174000';
const serverEventId = '523e4567-e89b-12d3-a456-426614174000';

const event: ActivityEvent = {
  event_id: eventId,
  event_code: 'EV-41JVPA',
  received_at: '2026-08-24T10:00:00Z',
  transport: 'Http',
  workflow_id: workflowId,
  trigger_name: 'Nightly import',
  state: 'Settled',
  result: 'Translated',
  rejection_reason: null,
  idempotency_key: 'nightly-42',
  payload_availability: 'Unavailable',
};

const signal: ActivitySignal = {
  signal_id: signalId,
  signal_code: 'SG-ZYX123',
  event_id: eventId,
  event_code: 'EV-41JVPA',
  minted_at: '2026-08-24T10:00:00Z',
  variant: 'Trigger',
  source_kind: 'ExternalEvent',
  state: 'Settled',
  result: 'Applied',
  expected_effect_count: 1,
  applied_effect_count: 1,
};

const eventDetail: ActivityEventDetail = {
  event,
  payload: null,
  signals: [
    {
      signal_id: signalId,
      signal_code: signal.signal_code,
      state: signal.state,
      result: signal.result,
    },
  ],
};

const signalDetail: ActivitySignalDetail = {
  signal,
  effects: [
    {
      workflow_id: workflowId,
      workflow_instance_id: workflowInstanceId,
      workflow_instance_code: 'WI-ABC123',
      server_event_id: serverEventId,
      server_event_code: 'SE-DEF456',
      observed_at: '2026-08-24T10:00:01Z',
    },
  ],
};

function queryResult<T>(data: T | undefined, error: Error | null = null): UseQueryResult<T, Error> {
  return { data, error, isLoading: false } as unknown as UseQueryResult<T, Error>;
}

function renderRoute(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route path="/activity/events" element={<ActivityPage />} />
        <Route path="/activity/events/:eventId" element={<ActivityPage />} />
        <Route path="/activity/signals" element={<ActivityPage />} />
        <Route path="/activity/signals/:signalId" element={<ActivityPage />} />
      </Routes>
    </MemoryRouter>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  sessionStorage.clear();
  vi.mocked(useActivityEvents).mockReturnValue(
    queryResult<ActivityEventsPage>({
      items: [event],
      matching_count: 1,
      next_cursor: null,
      history_started_at: '2026-08-24T09:00:00Z',
    }),
  );
  vi.mocked(useActivitySignals).mockReturnValue(
    queryResult<ActivitySignalsPage>({
      items: [signal],
      matching_count: 1,
      next_cursor: null,
      history_started_at: '2026-08-24T09:00:00Z',
    }),
  );
  vi.mocked(useActivityEvent).mockReturnValue(queryResult(eventDetail));
  vi.mocked(useActivitySignal).mockReturnValue(queryResult(signalDetail));
});

describe('ActivityPage', () => {
  it('renders External Events as the default sibling tab with typed identity', () => {
    renderRoute('/activity/events');
    expect(screen.getByRole('link', { name: 'External Events' })).toBeInTheDocument();
    expect(screen.getByText('Nightly import')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Reveal full Event UUID' })).toHaveTextContent(
      'EV-41JVPA',
    );
  });

  it('distinguishes processing Signals and preserves Event lineage', () => {
    vi.mocked(useActivitySignals).mockReturnValue(
      queryResult<ActivitySignalsPage>({
        items: [{ ...signal, state: 'Dispatching', result: null, applied_effect_count: 0 }],
        matching_count: 1,
        next_cursor: null,
        history_started_at: '2026-08-24T09:00:00Z',
      }),
    );
    renderRoute('/activity/signals');
    expect(screen.getByText('Dispatching')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Reveal full Signal UUID' })).toHaveTextContent(
      'SG-ZYX123',
    );
    expect(screen.getByRole('button', { name: 'Reveal full Event UUID' })).toHaveTextContent(
      'EV-41JVPA',
    );
  });

  it('stores the selected Activity tab for navigation back to Activity', () => {
    renderRoute('/activity/signals');
    expect(sessionStorage.getItem('tickr.activity.tab')).toBe('signals');
  });

  it('explains unavailable HTTP payload without rendering a reveal control', () => {
    renderRoute(`/activity/events/${eventId}`);
    expect(screen.getByText(/Unavailable after processing/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Reveal payload/ })).not.toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Open Signal detail' })).toHaveAttribute(
      'href',
      `/activity/signals/${signalId}`,
    );
  });

  it('links Signal effects to the Event, Workflow instance, and exact Server Event', () => {
    renderRoute(`/activity/signals/${signalId}`);
    const detail = within(screen.getByRole('dialog', { name: 'Signal detail' }));
    expect(detail.getByRole('link', { name: 'Open Event detail' })).toHaveAttribute(
      'href',
      `/activity/events/${eventId}`,
    );
    expect(detail.getByRole('link', { name: 'Open Workflow instance' })).toHaveAttribute(
      'href',
      `/workflows/${workflowId}/instances/${workflowInstanceId}`,
    );
    expect(detail.getByRole('link', { name: 'Open Server Event' })).toHaveAttribute(
      'href',
      `/events/${serverEventId}`,
    );
    for (const name of [
      'Reveal full Signal UUID',
      'Reveal full Event UUID',
      'Reveal full Workflow instance UUID',
      'Reveal full Server Event UUID',
    ]) {
      expect(detail.getByRole('button', { name }).closest('a')).toBeNull();
    }
  });

  it('moves focus into routed detail and closes it with Escape', () => {
    renderRoute(`/activity/events/${eventId}`);
    const detail = screen.getByRole('dialog', { name: 'External Event detail' });
    expect(detail).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Close detail' })).toHaveFocus();
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: 'External Event detail' })).not.toBeInTheDocument();
  });

  it('requests older cursor pages and offers a route back to newer rows', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult<ActivityEventsPage>({
        items: [event],
        matching_count: 201,
        next_cursor: 'older-cursor',
        history_started_at: '2026-08-24T09:00:00Z',
      }),
    );
    renderRoute('/activity/events');
    fireEvent.click(screen.getByRole('button', { name: 'Older' }));
    expect(useActivityEvents).toHaveBeenLastCalledWith('older-cursor', { enabled: true });
    expect(screen.getByRole('button', { name: 'Newer' })).toBeInTheDocument();
  });

  it('renders endpoint failure separately from an authoritative empty page', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult<ActivityEventsPage>(undefined, new Error('ledger offline')),
    );
    const { unmount } = renderRoute('/activity/events');
    expect(screen.getByText(/ledger offline/)).toBeInTheDocument();
    unmount();

    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult({
        items: [],
        matching_count: 0,
        next_cursor: null,
        history_started_at: '2026-08-24T09:00:00Z',
      }),
    );
    renderRoute('/activity/events');
    expect(screen.getByText('No External Events yet')).toBeInTheDocument();
  });

  it('distinguishes rejected Events from missing Signal lineage', () => {
    vi.mocked(useActivityEvent).mockReturnValue(
      queryResult({
        event: {
          ...event,
          state: 'Settled',
          result: 'Rejected',
          rejection_reason: 'WorkflowNotFound',
        },
        payload: null,
        signals: [],
      }),
    );
    renderRoute(`/activity/events/${eventId}`);
    const detail = within(screen.getByRole('dialog', { name: 'External Event detail' }));
    expect(detail.getByText('Rejected')).toBeInTheDocument();
    expect(detail.getByText('WorkflowNotFound')).toBeInTheDocument();
    expect(detail.getByText('No Signal relation is recorded.')).toBeInTheDocument();
  });

  it('renders missing Event and effect relations as processing evidence', () => {
    vi.mocked(useActivitySignal).mockReturnValue(
      queryResult({
        signal: {
          ...signal,
          event_id: null,
          event_code: null,
          state: 'Dispatching',
          result: null,
          expected_effect_count: null,
          applied_effect_count: 0,
        },
        effects: [],
      }),
    );
    renderRoute(`/activity/signals/${signalId}`);
    const detail = within(screen.getByRole('dialog', { name: 'Signal detail' }));
    expect(detail.getByText('Dispatching')).toBeInTheDocument();
    expect(detail.getByText('Event relation unavailable.')).toBeInTheDocument();
    expect(detail.getByText(/No effect relation is recorded yet/)).toBeInTheDocument();
  });

  it('discloses full UUIDs locally when display codes collide', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult({
        items: [
          event,
          {
            ...event,
            event_id: '623e4567-e89b-12d3-a456-426614174000',
            trigger_name: 'Second import',
          },
        ],
        matching_count: 2,
        next_cursor: null,
        history_started_at: '2026-08-24T09:00:00Z',
      }),
    );
    renderRoute('/activity/events');
    expect(screen.getAllByText(/Duplicate code/)).toHaveLength(2);
    expect(screen.getByText(new RegExp(eventId))).toBeInTheDocument();
    expect(
      screen.getByText(/623e4567-e89b-12d3-a456-426614174000/),
    ).toBeInTheDocument();
  });
});
