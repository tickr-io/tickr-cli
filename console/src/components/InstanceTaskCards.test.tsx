import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import type { InstanceSnapshot, SnapshotTaskDef, SnapshotTaskInstance } from '@/api/client';
import { InstanceTaskCards } from './InstanceTaskCards';

function task(id: string, name: string): SnapshotTaskDef {
  return {
    id,
    name,
    task_type: 'RegularTask',
    max_attempts: 3,
    timeout_secs: null,
    nix_expression_path: `/nix/${name}`,
    inputs: [],
    outputs: [],
    secrets: [],
    routing_vars: [],
    emits: [],
  };
}

function attempt(taskId: string, number: number, state: string): SnapshotTaskInstance {
  return {
    id: `${taskId}-attempt-${number}`,
    task_instance_code: `TI-${number}`,
    task_id: taskId,
    name: taskId,
    task_type: 'RegularTask',
    state,
    executor_id: null,
    attempt: number,
    started_at: null,
    completed_at: null,
    transitions: [],
  };
}

const snapshot: InstanceSnapshot = {
  id: 'instance',
  workflow_instance_code: 'WI-TEST01',
  workflow_id: 'workflow',
  workflow_name: 'adversarial-order',
  workflow_version: 1,
  name: 'run',
  state: 'InProgress',
  storage: 'live',
  tags: {},
  task_count: 3,
  completed_tasks: 1,
  tasks: [task('task-z', 'zeta'), task('task-a', 'alpha'), task('task-m', 'middle')],
  task_instances: [
    attempt('task-m', 0, 'Scheduled'),
    attempt('task-z', 1, 'Running'),
    attempt('task-a', 0, 'Completed'),
    attempt('task-z', 0, 'Failed'),
  ],
  graph: { start: 'start', end: 'end', nodes: [], edges: [] },
  routing_variables: {},
  transitions: [],
};

describe('InstanceTaskCards', () => {
  it('keeps authored task order while grouping retries beneath one task position', () => {
    const { container } = render(
      <MemoryRouter>
        <InstanceTaskCards
          snapshot={snapshot}
          workflowId="workflow"
          instanceId="instance"
          onLogs={vi.fn()}
        />
      </MemoryRouter>,
    );

    expect(
      [...container.querySelectorAll('.taskdef-name')].map((node) => node.textContent),
    ).toEqual(['zeta', 'alpha', 'middle']);
    expect(container.querySelectorAll('.taskdef')).toHaveLength(3);
    expect(container.querySelectorAll('.taskdef')[0]).toHaveTextContent('2 / 3 attempts');
    expect(container.querySelectorAll('.taskdef')[0]).toHaveTextContent('In progress');
  });

  it('renders Parked from the current Task-instance scalar state', () => {
    const parkedSnapshot = {
      ...snapshot,
      tasks: [task('task-loop', 'loop member')],
      task_instances: [attempt('task-loop', 0, 'Parked')],
    };

    const { container } = render(
      <MemoryRouter>
        <InstanceTaskCards
          snapshot={parkedSnapshot}
          workflowId="workflow"
          instanceId="instance"
          onLogs={vi.fn()}
        />
      </MemoryRouter>,
    );

    expect(container.querySelector('.taskdef')).toHaveTextContent('Parked');
  });
});
