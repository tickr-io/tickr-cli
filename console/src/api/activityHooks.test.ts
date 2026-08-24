import { afterEach, describe, expect, it, vi } from 'vitest';

const mockUseQuery = vi.hoisted(() => vi.fn());
const mockGet = vi.hoisted(() => vi.fn());

vi.mock('@tanstack/react-query', () => ({
  useQuery: mockUseQuery,
  useMutation: vi.fn(),
  useQueryClient: vi.fn(),
}));
vi.mock('./client', () => ({
  api: { GET: mockGet },
  unwrap: async (request: Promise<{ data: unknown }>) => (await request).data,
}));

import { useActivityEvent, useActivityEvents, useActivitySignal } from './hooks';
import type { ActivityEventQuery } from './client';

interface CapturedQuery {
  queryKey: readonly unknown[];
  queryFn: () => Promise<unknown>;
  refetchInterval: false | number | (() => false | number) | ((query: unknown) => false | number);
}

function latestQuery(): CapturedQuery {
  const call = mockUseQuery.mock.calls.at(-1);
  if (!call) throw new Error('Expected useQuery to be called');
  return call[0] as CapturedQuery;
}

afterEach(() => {
  mockUseQuery.mockClear();
  mockGet.mockReset();
  Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'visible' });
});

describe('Activity query polling', () => {
  it('polls only a visible live-head list', () => {
    useActivityEvents();
    const liveHead = latestQuery();
    expect(typeof liveHead.refetchInterval).toBe('function');
    expect((liveHead.refetchInterval as () => false | number)()).toBe(5_000);

    Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'hidden' });
    expect((liveHead.refetchInterval as () => false | number)()).toBe(false);

    useActivityEvents({ cursor: 'older-snapshot' });
    expect(latestQuery().refetchInterval).toBe(false);
  });

  it('binds every generated filter to the live-head query and request', async () => {
    const filters: ActivityEventQuery = {
      occurred_after: '2026-08-24T08:00:00Z',
      occurred_before: '2026-08-24T12:00:00Z',
      state: ['Received', 'Translating'],
      result: ['Translated', 'Rejected'],
      transport: ['Nats', 'Redis'],
    };
    mockGet.mockResolvedValue({ data: { items: [] } });

    useActivityEvents(filters);
    const captured = latestQuery();
    expect(captured.queryKey).toEqual(['activityEvents', filters]);
    await captured.queryFn();
    expect(mockGet).toHaveBeenCalledWith('/api/activity/events', {
      params: { query: filters },
    });
  });

  it('keeps unsettled UUID details visibility-aware and stops settled detail polling', () => {
    useActivityEvent('123e4567-e89b-12d3-a456-426614174000');
    const eventInterval = latestQuery().refetchInterval as (query: unknown) => false | number;
    expect(eventInterval({ state: { data: { event: { state: 'Translating' } } } })).toBe(5_000);
    expect(eventInterval({ state: { data: { event: { state: 'Settled' } } } })).toBe(false);

    useActivitySignal('223e4567-e89b-12d3-a456-426614174000');
    const signalInterval = latestQuery().refetchInterval as (query: unknown) => false | number;
    Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'hidden' });
    expect(signalInterval({ state: { data: { signal: { state: 'Dispatching' } } } })).toBe(false);
    expect(signalInterval({ state: { data: { signal: { state: 'Settled' } } } })).toBe(false);
  });
});
