import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import type { CtxEntry, InstanceContext, InstanceSnapshot } from '@/api/client';
import { useInstanceContext } from '@/api/hooks';
import { InstanceContextTab } from './InstanceContextTab';

vi.mock('@/api/hooks', () => ({
  useInstanceContext: vi.fn(),
}));

const CREATED_AT = '2026-08-23T12:34:56.789Z';
const snapshot = {
  storage: 'archive',
  completed_at: '2026-08-23T13:00:00Z',
} as InstanceSnapshot;

function entry(name: string, kind: string, value: unknown, overrides: Partial<CtxEntry> = {}): CtxEntry {
  return {
    name,
    kind,
    value,
    secret: false,
    present: true,
    producer: 'task · BUILD',
    created_at: CREATED_AT,
    ...overrides,
  };
}

const evidence: InstanceContext = {
  storage: 'archive',
  run: {
    availability: 'available',
    complete: true,
    entries: [
      entry('message', 'string', 'settlement ready'),
      entry('attempts', 'int', 42),
      entry('ratio', 'float', 3.5),
      entry('approved', 'bool', true),
      entry('api-token', 'string', undefined, { secret: true }),
      entry('optional-capture', 'string', undefined, { present: false }),
      entry('json-null', 'json', null),
      entry('payload', 'json', { alpha: 1, beta: [1, 2] }),
    ],
  },
  trigger: {
    availability: 'available',
    complete: true,
    entries: [],
  },
  gates: [
    {
      signal_id: '11111111-1111-1111-1111-111111111111',
      signal_code: 'SG-TEST01',
      availability: 'not_retained',
      complete: false,
      entries: [],
    },
  ],
};

function mockContext(data: InstanceContext = evidence) {
  vi.mocked(useInstanceContext).mockReturnValue({
    data,
    error: null,
    refetch: vi.fn(),
  } as never);
}

function LocationSearch() {
  return <output data-testid="location-search">{useLocation().search}</output>;
}

beforeEach(() => {
  vi.clearAllMocks();
  mockContext();
});

describe('InstanceContextTab', () => {
  it('renders every envelope kind with metadata, counts, storage, and honest availability', () => {
    const { container } = render(
      <InstanceContextTab snapshot={snapshot} instanceId="instance-1" active />,
    );

    const run = container.querySelector<HTMLElement>('[data-context-scope="run"]');
    const trigger = container.querySelector<HTMLElement>('[data-context-scope="trigger"]');
    const gate = container.querySelector<HTMLElement>(
      '[data-context-scope="gate:11111111-1111-1111-1111-111111111111"]',
    );
    expect(run).not.toBeNull();
    expect(trigger).not.toBeNull();
    expect(gate).not.toBeNull();

    expect(within(run!).getByText('8 entries')).toBeInTheDocument();
    expect(within(run!).getByText('Available')).toBeInTheDocument();
    expect(within(run!).getByText('Archive storage')).toBeInTheDocument();
    expect(within(run!).getAllByText('String')).toHaveLength(3);
    expect(within(run!).getByText('Integer')).toBeInTheDocument();
    expect(within(run!).getByText('Float')).toBeInTheDocument();
    expect(within(run!).getByText('Boolean')).toBeInTheDocument();
    expect(within(run!).getByText('42')).toBeInTheDocument();
    expect(within(run!).getByText('3.5')).toBeInTheDocument();
    expect(within(run!).getByText('true')).toBeInTheDocument();
    expect(within(run!).getByText('No match')).toBeInTheDocument();
    expect(within(run!).getByText('(secret masked)')).toBeInTheDocument();
    expect(within(run!).getByRole('button', { name: 'Expand JSON json-null' })).toHaveTextContent(
      'null · 4 bytes',
    );
    expect(within(run!).getByRole('button', { name: 'Expand JSON payload' })).toHaveTextContent(
      /2 keys · \d+ bytes/,
    );
    expect(within(run!).getAllByText('task · BUILD')).toHaveLength(8);
    expect(within(run!).getAllByLabelText(`Created at ${CREATED_AT}`)).toHaveLength(8);
    expect(within(run!).queryByRole('button', { name: 'Copy api-token value' })).not.toBeInTheDocument();

    expect(within(trigger!).getByText('0 entries')).toBeInTheDocument();
    expect(within(trigger!).getByText('Available scope contains no values.')).toBeInTheDocument();
    expect(within(gate!).getByText('Not retained')).toBeInTheDocument();
    expect(
      within(gate!).getByText('This scope was not retained for this Workflow instance.'),
    ).toBeInTheDocument();
    expect(screen.getByText('8 entries loaded')).toBeInTheDocument();
  });

  it('expands and copies long strings and JSON independently', async () => {
    const user = userEvent.setup();
    const first = 'alpha '.repeat(40);
    const second = 'beta '.repeat(45);
    const json = { nested: { accepted: true }, values: [1, 2, 3] };
    mockContext({
      storage: 'live',
      run: {
        availability: 'available',
        complete: true,
        entries: [
          entry('first-long', 'string', first),
          entry('second-long', 'string', second),
          entry('large-json', 'json', json),
        ],
      },
      trigger: { availability: 'available', complete: true, entries: [] },
      gates: [],
    });

    render(<InstanceContextTab snapshot={snapshot} instanceId="instance-1" active />);

    const firstExpand = screen.getByRole('button', { name: 'Expand string first-long' });
    const secondExpand = screen.getByRole('button', { name: 'Expand string second-long' });
    const jsonExpand = screen.getByRole('button', { name: 'Expand JSON large-json' });
    expect(firstExpand).toHaveAttribute('aria-expanded', 'false');
    expect(secondExpand).toHaveAttribute('aria-expanded', 'false');
    expect(jsonExpand).toHaveAttribute('aria-expanded', 'false');

    await user.click(firstExpand);
    expect(firstExpand).toHaveAttribute('aria-expanded', 'true');
    expect(secondExpand).toHaveAttribute('aria-expanded', 'false');
    expect(jsonExpand).toHaveAttribute('aria-expanded', 'false');

    await user.click(jsonExpand);
    expect(firstExpand).toHaveAttribute('aria-expanded', 'true');
    expect(secondExpand).toHaveAttribute('aria-expanded', 'false');
    expect(jsonExpand).toHaveAttribute('aria-expanded', 'true');

    await user.click(screen.getByRole('button', { name: 'Copy first-long value' }));
    await expect(navigator.clipboard.readText()).resolves.toBe(first);
    await user.click(screen.getByRole('button', { name: 'Copy large-json JSON value' }));
    await expect(navigator.clipboard.readText()).resolves.toBe(JSON.stringify(json));
  });

  it('filters loaded keys locally without changing URL state', async () => {
    const user = userEvent.setup();
    mockContext({
      storage: 'archive',
      run: {
        availability: 'available',
        complete: true,
        entries: [entry('alpha-key', 'string', 'a'), entry('beta-key', 'string', 'b')],
      },
      trigger: { availability: 'available', complete: true, entries: [] },
      gates: [],
    });

    render(
      <MemoryRouter initialEntries={['/instance?tab=context&scope=run']}>
        <LocationSearch />
        <InstanceContextTab
          snapshot={snapshot}
          instanceId="instance-1"
          active
          focusScope="run"
        />
      </MemoryRouter>,
    );

    await user.type(screen.getByRole('searchbox', { name: 'Filter Context keys' }), 'alpha');
    expect(screen.getByText('alpha-key')).toBeInTheDocument();
    expect(screen.queryByText('beta-key')).not.toBeInTheDocument();
    expect(screen.getByText('1 shown')).toBeInTheDocument();
    expect(screen.getByTestId('location-search')).toHaveTextContent('?tab=context&scope=run');
  });

  it('focuses a valid URL-selected group and reports an invalid one without fallback', async () => {
    const { container, rerender } = render(
      <InstanceContextTab
        snapshot={snapshot}
        instanceId="instance-1"
        active
        focusScope="trigger"
      />,
    );
    const trigger = container.querySelector('[data-context-scope="trigger"]');
    await waitFor(() => expect(trigger).toHaveFocus());
    expect(trigger).toHaveAttribute('data-selected', 'true');

    rerender(
      <InstanceContextTab
        snapshot={snapshot}
        instanceId="instance-1"
        active
        focusScope="gate:missing"
      />,
    );
    expect(screen.getByText('Context group unavailable')).toBeInTheDocument();
    expect(screen.getByText(/gate:missing/)).toBeInTheDocument();
    expect(container.querySelector('[data-selected="true"]')).toBeNull();
  });
});
