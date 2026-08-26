import { describe, expect, it } from 'vitest';
import type { EventType } from '@/api/client';
import {
  EVENT_CATEGORY_OPTIONS,
  EVENT_CLASSIFICATION,
  TENANT_EVENT_TYPES,
} from './events';

const TENANT_VISIBLE = [
  'CreateWorkflowInstance',
  'CancelWorkflowInstance',
  'WorkflowSubmitted',
  'WorkflowActive',
  'WorkflowInactive',
  'WorkflowInstanceCreated',
  'WorkflowTriggered',
  'WorkflowCompleted',
  'WorkflowFailed',
  'WorkflowCancelled',
  'WorkflowInstancePatched',
  'TaskInstanceCreated',
  'TaskQueued',
  'TaskDelivered',
  'TaskAssigned',
  'TaskStarted',
  'TaskCompleted',
  'TaskFailed',
  'TaskParked',
  'TaskCancelled',
  'GateDispatched',
  'GateOutcome',
  'GateTimeoutFired',
  'LoopActivated',
  'LoopIterationAdvanced',
  'LoopEntryCoalesced',
  'LoopSucceeded',
  'LoopFailed',
  'LoopExhausted',
  'LoopCancelled',
  'LoopControlIgnored',
] satisfies readonly EventType[];

describe('server and Console Event vocabulary parity', () => {
  it('matches the generated server Tenant Event enum exactly', () => {
    expect([...TENANT_EVENT_TYPES].sort()).toEqual([...TENANT_VISIBLE].sort());
    expect(Object.keys(EVENT_CLASSIFICATION).sort()).toEqual([...TENANT_VISIBLE].sort());
    expect('TickReceived' in EVENT_CLASSIFICATION).toBe(false);
    expect('TaskUpdate' in EVENT_CLASSIFICATION).toBe(false);
  });

  it('offers the Loop server category as a complete-history filter', () => {
    expect(EVENT_CATEGORY_OPTIONS).toEqual(['Workflow', 'Task', 'Gate', 'Loop']);
  });

  it('repairs existing workflow cancellation and patch classifications', () => {
    expect(EVENT_CLASSIFICATION.WorkflowCancelled).toMatchObject({
      category: 'Workflow',
      token: 'neutral',
      action: 'workflow cancelled',
    });
    expect(EVENT_CLASSIFICATION.WorkflowInstancePatched).toMatchObject({
      category: 'Workflow',
      token: 'workflow-lifecycle',
      action: 'workflow instance patched',
    });
  });
});
