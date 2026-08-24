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
  ActivitySignalSourceKind,
  ActivitySignalVariant,
  ActivitySignalsPage,
  ActivityTransport,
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
const historyStartedAt = '2026-08-24T09:00:00Z';

function uuid(sequence: number) {
  return `${sequence.toString(16).padStart(8, '0')}-e89b-12d3-a456-426614174000`;
}

function eventFixture(
  transport: ActivityTransport = 'Http',
  sequence = 1,
  overrides: Partial<ActivityEvent> = {},
): ActivityEvent {
  return {
    event_id: sequence === 1 ? eventId : uuid(sequence),
    event_code: `EV-${transport.toUpperCase()}${sequence}`,
    received_at: `2026-08-24T10:${sequence.toString().padStart(2, '0')}:00Z`,
    transport,
    workflow_id: workflowId,
    trigger_name: `${transport} ingress`,
    state: 'Settled',
    result: 'Translated',
    rejection_reason: null,
    idempotency_key: `delivery-${sequence}`,
    payload_availability: 'Unavailable',
    ...overrides,
  };
}

function signalFixture(
  variant: ActivitySignalVariant = 'Trigger',
  source_kind: ActivitySignalSourceKind = 'ExternalEvent',
  sequence = 2,
  overrides: Partial<ActivitySignal> = {},
): ActivitySignal {
  const external = source_kind === 'ExternalEvent';
  return {
    signal_id: sequence === 2 ? signalId : uuid(sequence),
    signal_code: `SG-${variant.toUpperCase()}${sequence}`,
    event_id: external ? eventId : null,
    event_code: external ? 'EV-HTTP1' : null,
    minted_at: `2026-08-24T11:${sequence.toString().padStart(2, '0')}:00Z`,
    variant,
    source_kind,
    state: 'Settled',
    result: 'Applied',
    expected_effect_count: 1,
    applied_effect_count: 1,
    ...overrides,
  };
}

const event = eventFixture();
const signal = signalFixture();

const eventDetail: ActivityEventDetail = {
  event,
  payload: null,
  signals: [
    {
      signal_id: signalId,
      signal_code: signal.signal_code,
      state: signal.state,
      result: signal.result,
      variant: signal.variant,
      source_kind: signal.source_kind,
      expected_effect_count: signal.expected_effect_count,
      applied_effect_count: signal.applied_effect_count,
    },
  ],
};

const signalDetail: ActivitySignalDetail = {
  signal,
  effects: [
    {
      kind: 'Trigger',
      target_kind: 'Workflow',
      target: 'workflow:nightly-import',
      target_id: workflowId,
      authoritative_evidence_count: 1,
      workflow_id: workflowId,
      workflow_instance_id: workflowInstanceId,
      workflow_instance_code: 'WI-ABC123',
      edge_id: null,
      server_event_id: serverEventId,
      server_event_code: 'SE-DEF456',
      server_event_occurred_at: '2026-08-24T10:00:00Z',
      observed_at: '2026-08-24T10:00:01Z',
    },
  ],
};

function page<T>(items: T[], matching_count = items.length, next_cursor: string | null = null) {
  return { items, matching_count, next_cursor, history_started_at: historyStartedAt };
}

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
  vi.mocked(useActivityEvents).mockReturnValue(queryResult<ActivityEventsPage>(page([event])));
  vi.mocked(useActivitySignals).mockReturnValue(queryResult<ActivitySignalsPage>(page([signal])));
  vi.mocked(useActivityEvent).mockReturnValue(queryResult(eventDetail));
  vi.mocked(useActivitySignal).mockReturnValue(queryResult(signalDetail));
});

describe('ActivityPage source coverage', () => {
  it('renders every Event transport and reachable Event state/result', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult(
        page([
          eventFixture('Http', 1, { state: 'Received', result: null }),
          eventFixture('Nats', 3, { state: 'Translating', result: null }),
          eventFixture('Redis', 4),
          eventFixture('Http', 5, {
            state: 'Settled',
            result: 'Rejected',
            rejection_reason: 'InputValidation',
          }),
        ]),
      ),
    );

    renderRoute('/activity/events');
    for (const label of ['Http Event', 'Nats Event', 'Redis Event', 'Received', 'Translating', 'Translated', 'Rejected']) {
      expect(screen.getAllByText(label).length).toBeGreaterThan(0);
    }
  });

  it('renders the complete Trigger/Wakeup/Cancel/Resume and source matrix without invented results', () => {
    const matrix = [
      signalFixture('Trigger', 'ExternalEvent', 10),
      signalFixture('Wakeup', 'ExternalEvent', 11, { result: 'NoEffect', expected_effect_count: 0, applied_effect_count: 0 }),
      signalFixture('Cancel', 'ExternalEvent', 12),
      signalFixture('Trigger', 'ExternalEvent', 13, { state: 'Dispatching', result: null, applied_effect_count: 0 }),
      signalFixture('Wakeup', 'ExternalEvent', 14),
      signalFixture('Cancel', 'ExternalEvent', 15, { result: 'NoEffect', expected_effect_count: 0, applied_effect_count: 0 }),
      signalFixture('Wakeup', 'OperatorCommand', 16),
      signalFixture('Cancel', 'OperatorCommand', 17, { result: 'NoEffect', expected_effect_count: 0, applied_effect_count: 0 }),
      signalFixture('Trigger', 'OperatorCommand', 18),
      signalFixture('Resume', 'Internal', 19, { state: 'Dispatching', result: null, applied_effect_count: 0 }),
      signalFixture('Trigger', 'ExternalEvent', 20, { state: 'Minted', result: null, applied_effect_count: 0 }),
    ];
    vi.mocked(useActivitySignals).mockReturnValue(queryResult(page(matrix)));

    renderRoute('/activity/signals');
    for (const label of [
      'Trigger · ExternalEvent',
      'Wakeup · ExternalEvent',
      'Cancel · ExternalEvent',
      'Wakeup · OperatorCommand',
      'Cancel · OperatorCommand',
      'Trigger · OperatorCommand',
      'Resume · Internal',
      'Minted',
      'Dispatching',
      'Applied',
      'NoEffect',
    ]) {
      expect(screen.getAllByText(label).length).toBeGreaterThan(0);
    }
    expect(screen.getAllByText('Settled with zero effects.').length).toBeGreaterThan(0);
  });

  it('renders generated future result values without fabricating integration evidence', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult(page([
        eventFixture('Nats', 21, { result: 'Unmatched' }),
        eventFixture('Redis', 22, { result: 'PartiallyTranslated' }),
      ])),
    );
    const { unmount } = renderRoute('/activity/events');
    expect(screen.getAllByText('Unmatched').length).toBeGreaterThan(0);
    expect(screen.getAllByText('PartiallyTranslated').length).toBeGreaterThan(0);
    unmount();

    vi.mocked(useActivitySignals).mockReturnValue(
      queryResult(page([
        signalFixture('Wakeup', 'ExternalEvent', 23, { result: 'PartiallyApplied' }),
        signalFixture('Cancel', 'OperatorCommand', 24, { result: 'Failed' }),
      ])),
    );
    renderRoute('/activity/signals');
    expect(screen.getAllByText('PartiallyApplied').length).toBeGreaterThan(0);
    expect(screen.getAllByText('Failed').length).toBeGreaterThan(0);
  });

  it('marks and remembers the selected sibling tab', () => {
    renderRoute('/activity/signals');
    expect(screen.getByRole('link', { name: 'Signals' })).toHaveAttribute('aria-current', 'page');
    expect(sessionStorage.getItem('tickr.activity.tab')).toBe('signals');
  });
});

describe('ActivityPage filters and snapshots', () => {
  it('labels Find on page as local and searches only loaded names/codes', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult(page([eventFixture('Http', 1), eventFixture('Nats', 3, { trigger_name: 'Wake overnight jobs' })])),
    );
    renderRoute('/activity/events');

    const find = screen.getByRole('searchbox', { name: 'Find Events on this page (local)' });
    expect(screen.getByText(/local to the loaded 200 rows/)).toBeInTheDocument();
    fireEvent.change(find, { target: { value: 'overnight' } });
    expect(screen.getByText('Wake overnight jobs')).toBeInTheDocument();
    expect(screen.queryByText('Http ingress')).not.toBeInTheDocument();
    expect(useActivityEvents).toHaveBeenLastCalledWith({}, { enabled: true });

    fireEvent.change(find, { target: { value: 'not-loaded' } });
    expect(screen.getByText('No loaded rows match Find on this page')).toBeInTheDocument();
  });

  it('sends Event dimensions as typed pre-pagination filters and resets the cursor', () => {
    vi.mocked(useActivityEvents).mockReturnValue(queryResult(page([event], 201, 'older-event-page')));
    renderRoute('/activity/events');
    fireEvent.click(screen.getByRole('button', { name: 'Older' }));
    expect(useActivityEvents).toHaveBeenLastCalledWith(
      { cursor: 'older-event-page' },
      { enabled: true },
    );

    fireEvent.click(screen.getByText('More server filters'));
    fireEvent.click(screen.getByRole('checkbox', { name: 'Received' }));
    fireEvent.click(screen.getByRole('checkbox', { name: 'Nats' }));
    fireEvent.change(screen.getByLabelText('After'), { target: { value: '2026-08-24T08:30' } });
    expect(useActivityEvents).toHaveBeenLastCalledWith(
      expect.objectContaining({
        state: ['Received'],
        transport: ['Nats'],
        occurred_after: expect.stringMatching(/^2026-08-24T/),
      }),
      { enabled: true },
    );
    expect(screen.getByRole('button', { name: 'Newer' })).toBeDisabled();
  });

  it('sends Signal state/result/variant/source filters with OR values within dimensions', () => {
    renderRoute('/activity/signals');
    fireEvent.click(screen.getByText('More server filters'));
    for (const option of ['Dispatching', 'Settled', 'NoEffect', 'Wakeup', 'Cancel', 'OperatorCommand']) {
      fireEvent.click(screen.getByRole('checkbox', { name: option }));
    }
    expect(useActivitySignals).toHaveBeenLastCalledWith(
      {
        state: ['Dispatching', 'Settled'],
        result: ['NoEffect'],
        variant: ['Wakeup', 'Cancel'],
        source_kind: ['OperatorCommand'],
      },
      { enabled: true },
    );
  });

  it('previews causal stages and exposes failure and unsettled quick filters', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult(page([eventFixture('Http', 1, { state: 'Translating', result: null })])),
    );
    const { unmount } = renderRoute('/activity/events');
    expect(
      screen.getByLabelText('EV-HTTP1 received; translation Translating; Signal relation pending'),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Failures' }));
    expect(useActivityEvents).toHaveBeenLastCalledWith(
      { result: ['Rejected'] },
      { enabled: true },
    );
    fireEvent.click(screen.getByRole('button', { name: 'Unsettled' }));
    expect(useActivityEvents).toHaveBeenLastCalledWith(
      {
        result: ['Rejected'],
        state: ['Received', 'Translating'],
      },
      { enabled: true },
    );
    unmount();

    renderRoute('/activity/signals');
    expect(screen.getByLabelText('EV-HTTP1; SG-TRIGGER2; 1 / 1 applied')).toBeInTheDocument();
  });

  it('moves through stable older/newer snapshot cursors', () => {
    vi.mocked(useActivitySignals).mockReturnValue(queryResult(page([signal], 401, 'older-signal-page')));
    renderRoute('/activity/signals');
    fireEvent.click(screen.getByRole('button', { name: 'Older' }));
    expect(useActivitySignals).toHaveBeenLastCalledWith(
      { cursor: 'older-signal-page' },
      { enabled: true },
    );
    fireEvent.click(screen.getByRole('button', { name: 'Newer' }));
    expect(useActivitySignals).toHaveBeenLastCalledWith({}, { enabled: true });
    expect(screen.getByText(/401 records in this stable snapshot/)).toBeInTheDocument();
  });
});

describe('ActivityPage detail evidence', () => {
  it('renders Event→Signal identity, effect summary, and an honest unavailable payload state', () => {
    renderRoute(`/activity/events/${eventId}`);
    const detail = within(screen.getByRole('dialog', { name: 'External Event detail' }));
    expect(detail.getByText('Trigger · ExternalEvent')).toBeInTheDocument();
    expect(detail.getByText('1 of 1 effects applied.')).toBeInTheDocument();
    expect(detail.getByText(/Raw Http payload is unavailable at read time/)).toBeInTheDocument();
    expect(detail.queryByRole('button', { name: 'Reveal raw payload' })).not.toBeInTheDocument();
    expect(detail.getByRole('link', { name: 'Open Signal detail' })).toHaveAttribute('href', `/activity/signals/${signalId}`);
  });

  it('reveals retained payload only on request and exposes a keyboard copy action', () => {
    vi.mocked(useActivityEvent).mockReturnValue(
      queryResult({
        event: eventFixture('Nats', 1, { payload_availability: 'Available' }),
        payload: { token: 'retained-secret' },
        signals: [],
      }),
    );
    renderRoute(`/activity/events/${eventId}`);
    expect(screen.queryByText(/retained-secret/)).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Reveal raw payload' }));
    expect(screen.getByText(/retained-secret/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Copy raw payload' })).toBeInTheDocument();
  });

  it('links Signal evidence by UUID to Event, Workflow instance, and Server Event routes', () => {
    renderRoute(`/activity/signals/${signalId}`);
    const detail = within(screen.getByRole('dialog', { name: 'Signal detail' }));
    expect(detail.getByRole('link', { name: 'Open Event detail' })).toHaveAttribute('href', `/activity/events/${eventId}`);
    expect(detail.getByRole('link', { name: 'Open Workflow instance' })).toHaveAttribute(
      'href',
      `/workflows/${workflowId}/instances/${workflowInstanceId}`,
    );
    expect(detail.getByRole('link', { name: 'Open Server Event' })).toHaveAttribute('href', `/events/${serverEventId}`);
    expect(detail.getByText('Trigger', { selector: 'div' })).toBeInTheDocument();
    expect(detail.getByText('workflow:nightly-import')).toBeInTheDocument();
    for (const name of [
      'Reveal full Signal UUID',
      'Reveal full Event UUID',
      'Reveal full Workflow target UUID',
      'Reveal full Workflow instance UUID',
      'Reveal full Server Event UUID',
    ]) {
      expect(detail.getByRole('button', { name }).closest('a')).toBeNull();
    }
  });

  it('renders Edge/target facts and does not invent a Workflow-instance relation', () => {
    vi.mocked(useActivitySignal).mockReturnValue(
      queryResult({
        signal: signalFixture('Wakeup', 'ExternalEvent', 2),
        effects: [{
          kind: 'GateOutcome',
          target_kind: 'Edge',
          target: 'approval-to-deploy',
          target_id: '623e4567-e89b-12d3-a456-426614174000',
          authoritative_evidence_count: 1,
          workflow_id: workflowId,
          workflow_instance_id: null,
          workflow_instance_code: null,
          edge_id: '623e4567-e89b-12d3-a456-426614174000',
          server_event_id: serverEventId,
          server_event_code: 'SE-DEF456',
          server_event_occurred_at: '2026-08-24T10:00:00Z',
          observed_at: '2026-08-24T10:00:01Z',
        }],
      }),
    );
    renderRoute(`/activity/signals/${signalId}`);
    const detail = within(screen.getByRole('dialog', { name: 'Signal detail' }));
    expect(detail.getByText('Edge')).toBeInTheDocument();
    expect(detail.getByText('approval-to-deploy')).toBeInTheDocument();
    expect(detail.getByText('1', { selector: 'dd' })).toBeInTheDocument();
    expect(detail.queryByRole('link', { name: 'Open Workflow instance' })).not.toBeInTheDocument();
  });

  it('renders each typed effect kind only with facts its minting path can supply', () => {
    const cases = [
      { variant: 'Trigger', source: 'ExternalEvent', kind: 'Trigger', targetKind: 'Workflow', target: 'workflow:orders' },
      { variant: 'Wakeup', source: 'ExternalEvent', kind: 'GateOutcome', targetKind: 'Edge', target: 'gate:approval' },
      { variant: 'Cancel', source: 'OperatorCommand', kind: 'Cancel', targetKind: 'ByTag', target: 'tag:nightly' },
      { variant: 'Trigger', source: 'OperatorCommand', kind: 'ReplayTrigger', targetKind: 'ReplayRun', target: 'replay:run-42' },
      { variant: 'Resume', source: 'Internal', kind: 'ReplayResume', targetKind: 'WorkflowInstance', target: 'instance:release' },
    ] as const;

    for (const evidence of cases) {
      vi.mocked(useActivitySignal).mockReturnValue(
        queryResult({
          signal: signalFixture(evidence.variant, evidence.source, 2),
          effects: [{
            kind: evidence.kind,
            target: evidence.target,
            target_kind: evidence.targetKind,
            target_id: '723e4567-e89b-12d3-a456-426614174000',
            authoritative_evidence_count: 1,
            workflow_id: null,
            workflow_instance_id: null,
            workflow_instance_code: null,
            edge_id: null,
            server_event_id: null,
            server_event_code: null,
            server_event_occurred_at: null,
            observed_at: '2026-08-24T10:00:01Z',
          }],
        }),
      );
      const view = renderRoute(`/activity/signals/${signalId}`);
      const detail = within(screen.getByRole('dialog', { name: 'Signal detail' }));
      expect(detail.getAllByText(evidence.kind).length).toBeGreaterThan(0);
      expect(detail.getByText(evidence.target)).toBeInTheDocument();
      view.unmount();
    }
  });

  it('moves focus into routed details, keeps UUID controls separate from links, and closes with Escape', () => {
    renderRoute(`/activity/events/${eventId}`);
    expect(screen.getByRole('button', { name: 'Close detail' })).toHaveFocus();
    expect(screen.getByRole('button', { name: 'Reveal full Signal UUID' }).closest('a')).toBeNull();
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: 'External Event detail' })).not.toBeInTheDocument();
  });
});

describe('ActivityPage honest absence and error states', () => {
  it('distinguishes no records, no filter matches, local misses, and endpoint errors', () => {
    vi.mocked(useActivityEvents).mockReturnValue(queryResult(page([])));
    const first = renderRoute('/activity/events');
    expect(screen.getByText('No External Events recorded')).toBeInTheDocument();
    expect(screen.getByText(/earlier activity is not reconstructed/)).toBeInTheDocument();
    first.unmount();

    vi.mocked(useActivityEvents).mockReturnValue(queryResult(page([])));
    const second = renderRoute('/activity/events');
    fireEvent.click(screen.getByText('More server filters'));
    fireEvent.click(screen.getByRole('checkbox', { name: 'Rejected' }));
    expect(screen.getByText('No External Events match these filters')).toBeInTheDocument();
    expect(screen.getByText(/authoritative zero-match snapshot/)).toBeInTheDocument();
    second.unmount();

    vi.mocked(useActivityEvents).mockReturnValue(queryResult<ActivityEventsPage>(undefined, new Error('ledger offline')));
    renderRoute('/activity/events');
    expect(screen.getByText('ledger offline')).toBeInTheDocument();
  });

  it('distinguishes processing, rejected, and missing child Signal evidence', () => {
    vi.mocked(useActivityEvent).mockReturnValue(
      queryResult({ event: eventFixture('Redis', 1, { state: 'Translating', result: null }), payload: null, signals: [] }),
    );
    const processing = renderRoute(`/activity/events/${eventId}`);
    expect(screen.getByText(/Translation is still processing/)).toBeInTheDocument();
    processing.unmount();

    vi.mocked(useActivityEvent).mockReturnValue(
      queryResult({ event: eventFixture('Redis', 1, { result: 'Rejected', rejection_reason: 'WorkflowNotFound' }), payload: null, signals: [] }),
    );
    const rejected = renderRoute(`/activity/events/${eventId}`);
    expect(screen.getByText(/rejected before a Signal could be minted/)).toBeInTheDocument();
    rejected.unmount();

    vi.mocked(useActivityEvent).mockReturnValue(queryResult({ event, payload: null, signals: [] }));
    renderRoute(`/activity/events/${eventId}`);
    expect(screen.getByText(/child Signal relation is missing/)).toBeInTheDocument();
  });

  it('distinguishes parentless sources, missing ExternalEvent lineage, settled zero effect, and unsettled effects', () => {
    vi.mocked(useActivitySignal).mockReturnValue(
      queryResult({
        signal: signalFixture('Wakeup', 'OperatorCommand', 2, { result: 'NoEffect', expected_effect_count: 0, applied_effect_count: 0 }),
        effects: [],
      }),
    );
    const operator = renderRoute(`/activity/signals/${signalId}`);
    expect(screen.getByText(/No parent Event — minted by an operator command/)).toBeInTheDocument();
    expect(screen.getByText(/Settled with zero effects; no target was affected/)).toBeInTheDocument();
    operator.unmount();

    vi.mocked(useActivitySignal).mockReturnValue(
      queryResult({
        signal: signalFixture('Resume', 'Internal', 2, { state: 'Dispatching', result: null, expected_effect_count: 1, applied_effect_count: 0 }),
        effects: [],
      }),
    );
    const internal = renderRoute(`/activity/signals/${signalId}`);
    expect(screen.getByText(/No parent Event — minted by an internal release/)).toBeInTheDocument();
    expect(screen.getByText(/Application evidence has not settled/)).toBeInTheDocument();
    internal.unmount();

    vi.mocked(useActivitySignal).mockReturnValue(
      queryResult({
        signal: signalFixture('Trigger', 'ExternalEvent', 2, { event_id: null, event_code: null }),
        effects: [],
      }),
    );
    renderRoute(`/activity/signals/${signalId}`);
    expect(screen.getByText('External Event relation unavailable.')).toBeInTheDocument();
    expect(screen.getByText(/Expected effect relations are missing/)).toBeInTheDocument();
  });

  it('discloses authoritative UUIDs when display codes collide', () => {
    vi.mocked(useActivityEvents).mockReturnValue(
      queryResult(page([event, eventFixture('Nats', 30, { event_code: event.event_code })])),
    );
    renderRoute('/activity/events');
    expect(screen.getAllByText(/Duplicate code/)).toHaveLength(2);
    expect(screen.getByText(new RegExp(eventId))).toBeInTheDocument();
    expect(screen.getByText(new RegExp(uuid(30)))).toBeInTheDocument();
  });
});
