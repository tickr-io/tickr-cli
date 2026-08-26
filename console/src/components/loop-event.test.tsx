import { render, screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { Event, EventType } from '@/api/client';
import { EventRow } from './EventRow';
import {
  describeEvent,
  EVENT_CLASSIFICATION,
  eventToken,
  type EventLogToken,
} from '@/lib/events';

const WORKFLOW_INSTANCE_ID = 'aaaaaaaa-1111-2222-3333-444444444444';
const LOOP_ID = 'bbbbbbbb-1111-2222-3333-444444444444';
const ACTIVATION_ID = 'cccccccc-1111-2222-3333-444444444444';
type LoopFacts = Extract<Event['normalized']['facts'], { kind: `loop_${string}` }>;


type LoopCase = {
  eventType: EventType;
  facts: LoopFacts;
  action: string;
  token: EventLogToken;
};

const CASES: LoopCase[] = [
  {
    eventType: 'LoopActivated',
    facts: {
      kind: 'loop_activated',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 1,
      command: 'continue',
      cause: 'entry',
    },
    action: 'Loop activation started',
    token: 'info',
  },
  {
    eventType: 'LoopIterationAdvanced',
    facts: {
      kind: 'loop_iteration_advanced',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 2,
      command: 'continue',
      cause: 'member completed',
    },
    action: 'Loop iteration advanced',
    token: 'info',
  },
  {
    eventType: 'LoopEntryCoalesced',
    facts: {
      kind: 'loop_entry_coalesced',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 2,
      command: 'continue',
      cause: 'candidate already running',
    },
    action: 'Loop entry coalesced',
    token: 'info',
  },
  {
    eventType: 'LoopSucceeded',
    facts: {
      kind: 'loop_succeeded',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 2,
      command: 'done',
      cause: 'converged',
    },
    action: 'Loop succeeded',
    token: 'success',
  },
  {
    eventType: 'LoopFailed',
    facts: {
      kind: 'loop_failed',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 2,
      command: 'fail',
      cause: 'task failure',
    },
    action: 'Loop failed',
    token: 'destructive',
  },
  {
    eventType: 'LoopExhausted',
    facts: {
      kind: 'loop_exhausted',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 10,
      command: null,
      cause: 'iteration limit',
    },
    action: 'Loop exhausted',
    token: 'warning',
  },
  {
    eventType: 'LoopCancelled',
    facts: {
      kind: 'loop_cancelled',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 2,
      command: 'cancel',
      cause: 'User',
    },
    action: 'Loop cancelled',
    token: 'neutral',
  },
  {
    eventType: 'LoopControlIgnored',
    facts: {
      kind: 'loop_control_ignored',
      workflow_instance_id: WORKFLOW_INSTANCE_ID,
      activation_id: ACTIVATION_ID,
      parent_activation_id: null,
      iteration: 2,
      command: 'done',
      cause: 'first-terminal-wins',
    },
    action: 'Loop control ignored',
    token: 'neutral',
  },
];

function eventFor(testCase: LoopCase): Event {
  return {
    seq: 1,
    id: 'dddddddd-1111-2222-3333-444444444444',
    server_event_code: 'SE-LOOP01',
    ts: '2026-08-26T10:00:00Z',
    event_type: testCase.eventType,
    payload: {},
    normalized: {
      subject: {
        kind: 'Loop',
        id: LOOP_ID,
        code: 'LP-REVIEW',
        name: 'review',
        workflow_id: null,
        workflow_instance_id: WORKFLOW_INSTANCE_ID,
      },
      references: [],
      facts: testCase.facts,
    },
  };
}

describe.each(CASES)('$eventType Console projection', (testCase) => {
  it('classifies, summarizes, and renders its Loop facts', () => {
    const event = eventFor(testCase);
    const description = describeEvent(event);

    expect(EVENT_CLASSIFICATION[testCase.eventType].category).toBe('Loop');
    expect(description.action).toBe(testCase.action);
    expect(eventToken(testCase.eventType, testCase.facts)).toBe(testCase.token);

    render(<EventRow ev={event} nowMs={Date.parse(event.ts) + 5_000} isNew={false} />);
    const row = screen.getByTestId('event-row');
    expect(within(row).getByText(testCase.action)).toBeInTheDocument();
    expect(within(row).getByLabelText('Loop review')).toBeInTheDocument();
    expect(within(row).getByLabelText(`Activation ${ACTIVATION_ID}`)).toBeInTheDocument();
    expect(within(row).getByLabelText(`Iteration ${testCase.facts.iteration}`)).toBeInTheDocument();
    if (testCase.facts.command) {
      expect(within(row).getByLabelText(`Command ${testCase.facts.command}`)).toBeInTheDocument();
    }
    if (testCase.facts.cause) {
      expect(within(row).getByLabelText(`Cause ${testCase.facts.cause}`)).toBeInTheDocument();
    }
  });
});

describe('Loop cancellation reason parity', () => {
  it('keeps ordinary cancellation neutral and timeout cancellation destructive', () => {
    const cancelled = CASES.find(({ eventType }) => eventType === 'LoopCancelled');
    if (!cancelled) throw new Error('LoopCancelled fixture missing');
    expect(eventToken('LoopCancelled', cancelled.facts)).toBe('neutral');
    expect(
      eventToken('LoopCancelled', {
        ...cancelled.facts,
        kind: 'loop_cancelled',
        cause: 'Timeout',
      }),
    ).toBe('destructive');
  });
});
