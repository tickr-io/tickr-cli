import { describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import type { Event } from '@/api/client';
import { EventInspector } from './EventInspector';

const workflowId = '11111111-1111-1111-1111-111111111111';
const instanceId = '22222222-2222-2222-2222-222222222222';
const taskId = '33333333-3333-3333-3333-333333333333';
const taskInstanceId = '44444444-4444-4444-4444-444444444444';
const executorId = '55555555-5555-5555-5555-555555555555';

function fixture(over: Partial<Event> = {}): Event {
  return {
    seq: 91,
    id: '99999999-9999-9999-9999-999999999999',
    server_event_code: 'SE-ABC123',
    ts: '2026-08-23T14:03:27Z',
    event_type: 'TaskCompleted',
    payload: {
      TaskCompleted: {
        routing_variables: {
          very_large_value: { nested: Array.from({ length: 100 }, (_, index) => ({ index })) },
        },
      },
    },
    normalized: {
      subject: {
        kind: 'TaskInstance',
        id: taskInstanceId,
        code: 'TI-ABC123',
        name: null,
        workflow_id: workflowId,
        workflow_instance_id: instanceId,
      },
      references: [
        {
          kind: 'Workflow',
          id: workflowId,
          code: null,
          name: 'Order processing',
          workflow_id: null,
          workflow_instance_id: null,
        },
        {
          kind: 'WorkflowInstance',
          id: instanceId,
          code: 'WI-DEF456',
          name: 'Nightly orders',
          workflow_id: workflowId,
          workflow_instance_id: null,
        },
        {
          kind: 'Task',
          id: taskId,
          code: '1A2B',
          name: 'Extract orders',
          workflow_id: workflowId,
          workflow_instance_id: instanceId,
        },
        {
          kind: 'Executor',
          id: executorId,
          code: null,
          name: null,
          workflow_id: null,
          workflow_instance_id: null,
        },
      ],
      facts: {
        kind: 'task_completed',
        task_instance_id: taskInstanceId,
        workflow_instance_id: instanceId,
        task_id: taskId,
        executor_id: executorId,
        routing_variable_names: ['alpha', 'very_large_value'],
        self_patch_id: null,
        self_patch_stall_ttl_seconds: null,
      },
    },
    ...over,
  };
}

function renderInspector(event: Event, onOpenChange = vi.fn()) {
  return render(
    <MemoryRouter>
      <EventInspector event={event} onOpenChange={onOpenChange} />
    </MemoryRouter>,
  );
}

describe('EventInspector', () => {
  it('orders facts before collapsed unchanged raw evidence and remains honest when decoration is incomplete', () => {
    renderInspector(fixture());
    expect(screen.getByRole('heading', { name: 'task completed' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'What changed' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Subject hierarchy' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Event facts' })).toBeInTheDocument();
    expect(screen.getByText(/No human name was retained/)).toBeInTheDocument();
    expect(screen.queryByText(/unknown task/i)).not.toBeInTheDocument();

    const disclosure = screen.getByText('Raw payload · unchanged evidence');
    expect(disclosure.closest('details')).not.toHaveAttribute('open');
    fireEvent.click(disclosure);
    expect(disclosure.closest('details')).toHaveAttribute('open');
    expect(screen.getAllByText(/very_large_value/).length).toBeGreaterThan(0);
    expect(screen.getByText(/"index": 99/)).toBeInTheDocument();
  });

  it('provides deep links and explicit full-UUID copy controls', () => {
    renderInspector(fixture());
    const related = screen.getByRole('heading', { name: 'Related identities' }).parentElement!;
    expect(within(related).getByRole('link', { name: /Open Workflow Order processing/ })).toHaveAttribute(
      'href',
      `/workflows/${workflowId}`,
    );
    expect(
      within(related).getByRole('link', { name: /Open Workflow instance Nightly orders/ }),
    ).toHaveAttribute('href', `/workflows/${workflowId}/instances/${instanceId}`);
    expect(screen.getAllByRole('button', { name: /Copy full .* UUID/ }).length).toBeGreaterThan(4);
  });

  it('enters focus, dismisses by keyboard, and reports a neutral unknown Event without losing raw payload', async () => {
    const onOpenChange = vi.fn();
    const user = userEvent.setup();
    const unknown = fixture({
      event_type: 'SomeFutureEvent',
      payload: { SomeFutureEvent: { retained: true } },
      normalized: {
        subject: null,
        references: [],
        facts: { kind: 'unknown', raw_event_type: 'SomeFutureEvent' },
      },
    });
    renderInspector(unknown, onOpenChange);
    expect(screen.getByRole('heading', { name: 'event recorded' })).toBeInTheDocument();
    expect(screen.getByText('No primary subject was proven by this Event type.')).toBeInTheDocument();
    expect(screen.getByText('No related identity was proven.')).toBeInTheDocument();
    expect(screen.getByRole('dialog')).toContainElement(document.activeElement as HTMLElement);
    await user.keyboard('{Escape}');
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });
});
