import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  useMutation,
  useInfiniteQuery,
  useQuery,
  useQueryClient,
  type UseQueryOptions,
  type UseMutationResult,
  type UseQueryResult,
} from '@tanstack/react-query';
import { api, unwrap } from './client';
import type {
  Event as ApiEvent,
  EventHistoryQuery,
  EventPage,
  Workflow,
  WorkflowDetail,
  WorkflowStatusResponse,
  WorkflowInstance,
  InstanceSnapshot,
  LoopHistoryPage,
  InstanceContext,
  TaskInstance,
  ClockResponse,
  CalendarResponse,
  UpcomingInstance,
  TaskLogs,
  PatchSource,
  ReplayResult,
  ReplayRow,
  TenantInfo,
  ActivityEventsPage,
  ActivitySignalsPage,
  ActivityEventDetail,
  ActivitySignalDetail,
  ActivityEventQuery,
  ActivitySignalQuery,
} from './client';
import { instanceSnapshotPollInterval } from '@/lib/instancePolling';
import { normalizeWorkflowDetail } from './workflowDefinition';
import { displayOrdered } from '@/lib/events';
import {
  reduceHealth,
  initialHealthState,
  type HealthDisplay,
  type HealthReading,
  type HealthResponse,
  type HealthState,
} from '@/lib/health';

type Opts<T> = Omit<UseQueryOptions<T, Error, T, readonly unknown[]>, 'queryKey' | 'queryFn'>;

const visiblePoll = () =>
  typeof document === 'undefined' || document.visibilityState === 'visible' ? 5_000 : false;

export function useActivityEvents(
  query: ActivityEventQuery = {},
  opts?: Opts<ActivityEventsPage>,
) {
  return useQuery({
    queryKey: ['activityEvents', query],
    queryFn: () =>
      unwrap(
        api.GET('/api/activity/events', {
          params: { query },
        }),
      ),
    refetchInterval: query.cursor ? false : visiblePoll,
    ...opts,
  });
}

export function useActivitySignals(
  query: ActivitySignalQuery = {},
  opts?: Opts<ActivitySignalsPage>,
) {
  return useQuery({
    queryKey: ['activitySignals', query],
    queryFn: () =>
      unwrap(
        api.GET('/api/activity/signals', {
          params: { query },
        }),
      ),
    refetchInterval: query.cursor ? false : visiblePoll,
    ...opts,
  });
}

export function useActivityEvent(
  eventId: string | undefined,
  opts?: Opts<ActivityEventDetail>,
) {
  return useQuery({
    queryKey: ['activityEvent', eventId],
    queryFn: () =>
      unwrap(
        api.GET('/api/activity/events/{event_id}', {
          params: { path: { event_id: eventId! } },
        }),
      ),
    enabled: !!eventId,
    refetchInterval: (query) =>
      query.state.data?.event.state === 'Settled' ? false : visiblePoll(),
    ...opts,
  });
}

export function useActivitySignal(
  signalId: string | undefined,
  opts?: Opts<ActivitySignalDetail>,
) {
  return useQuery({
    queryKey: ['activitySignal', signalId],
    queryFn: () =>
      unwrap(
        api.GET('/api/activity/signals/{signal_id}', {
          params: { path: { signal_id: signalId! } },
        }),
      ),
    enabled: !!signalId,
    refetchInterval: (query) =>
      query.state.data?.signal.state === 'Settled' ? false : visiblePoll(),
    ...opts,
  });
}

export function useServerEvent(
  serverEventId: string | undefined,
  opts?: Opts<ApiEvent>,
) {
  return useQuery({
    queryKey: ['serverEvent', serverEventId],
    queryFn: () =>
      unwrap(
        api.GET('/api/events/{server_event_id}', {
          params: { path: { server_event_id: serverEventId! } },
        }),
      ),
    enabled: !!serverEventId,
    ...opts,
  });
}

export type WorkflowsQueryResult = UseQueryResult<Workflow[], Error>;

export function useWorkflows(opts?: Opts<Workflow[]>): WorkflowsQueryResult {
  return useQuery({
    queryKey: ['workflows'],
    queryFn: () => unwrap(api.GET('/api/workflows', {})),
    ...opts,
  });
}

export interface SetWorkflowStatusVariables {
  workflowId: string;
  target: 'Active' | 'Inactive';
}

export type SetWorkflowStatusMutation = UseMutationResult<
  WorkflowStatusResponse,
  Error,
  SetWorkflowStatusVariables
>;

export function useSetWorkflowStatus(): SetWorkflowStatusMutation {
  const queryClient = useQueryClient();
  return useMutation<WorkflowStatusResponse, Error, SetWorkflowStatusVariables>({
    mutationFn: ({ workflowId, target }) => {
      const params = { params: { path: { workflow_id: workflowId } } };
      return target === 'Active'
        ? unwrap(api.POST('/api/workflows/{workflow_id}/activate', params))
        : unwrap(api.POST('/api/workflows/{workflow_id}/deactivate', params));
    },
    onSuccess: (_result, { workflowId }) => {
      void queryClient.invalidateQueries({ queryKey: ['workflows'] });
      void queryClient.invalidateQueries({ queryKey: ['workflowDetail', workflowId] });
    },
  });
}

/** The tenant this API component serves — slug, derived UUID, and the count of
 * workflow definitions registered under it. Read-only; single-tenant per process. */
export function useTenant(opts?: Opts<TenantInfo>) {
  return useQuery({
    queryKey: ['tenant'],
    queryFn: () => unwrap(api.GET('/api/tenant', {})),
    ...opts,
  });
}

/**
 * The Workflow detail page payload for one (workflow_id, version). When
 * `version` is undefined the server resolves the Default version; passing an
 * explicit version re-scopes the per-version header cells and tabs. The version
 * is part of the query key so a picker move refetches cleanly.
 */
export function useWorkflowDetail(
  workflowId: string | undefined,
  version?: number,
  opts?: Opts<WorkflowDetail>,
) {
  return useQuery({
    queryKey: ['workflowDetail', workflowId, version ?? null],
    queryFn: async () =>
      normalizeWorkflowDetail(
        await unwrap(
          api.GET('/api/workflows/{workflow_id}', {
            params: {
              path: { workflow_id: workflowId! },
              query: version != null ? { version: String(version) } : {},
            },
          }),
        ),
      ),
    enabled: !!workflowId,
    ...opts,
  });
}

export function useWorkflowInstances(
  workflowId: string | undefined,
  args: { date?: string; tz?: string } = {},
  opts?: Opts<WorkflowInstance[]>,
) {
  const { date, tz } = args;
  return useQuery({
    queryKey: ['workflowInstances', workflowId, date ?? null, tz ?? null],
    queryFn: () =>
      unwrap(
        api.GET('/api/workflows/{id}/instances', {
          params: {
            path: { id: workflowId! },
            query: date ? { date, tz } : {},
          },
        }),
      ),
    enabled: !!workflowId,
    ...opts,
  });
}

/**
 * The Run calendar's per-day counts for `year`, bucketed in the client's IANA
 * `tz`. The response carries `live_data_available` so the UI can tell "no
 * scheduled/in-progress runs" apart from "live source degraded".
 */
export function useWorkflowCalendar(
  workflowId: string | undefined,
  year: number,
  tz: string,
  opts?: Opts<CalendarResponse>,
) {
  return useQuery({
    queryKey: ['workflowCalendar', workflowId, year, tz],
    queryFn: () =>
      unwrap(
        api.GET('/api/workflows/{id}/calendar', {
          params: { path: { id: workflowId! }, query: { year, tz } },
        }),
      ),
    enabled: !!workflowId,
    ...opts,
  });
}


/**
 * The instance snapshot — the one polled query behind the whole instance
 * detail page (DC-0015): enriched instance + minted task instances + tasks
 * definition map + hypergraph with gate states + routing variables.
 * Polls at 5s while the instance is live; polling stops at terminal state
 * so finished instances generate no load.
 */
export function useInstanceSnapshot(instanceId: string | undefined, opts?: Opts<InstanceSnapshot>) {
  return useQuery({
    queryKey: ['workflowInstance', instanceId],
    queryFn: () =>
      unwrap(api.GET('/api/workflows/instances/{id}', { params: { path: { id: instanceId! } } })),
    enabled: !!instanceId,
    refetchInterval: (query) => instanceSnapshotPollInterval(query.state.data?.state),
    ...opts,
  });
}

/** Cursor pages extend the bounded Loop facts carried by the polled snapshot.
 * The first page intentionally overlaps the snapshot; callers merge by record
 * identity and keep the live snapshot copy. */
export function useInstanceLoopHistory(instanceId: string | undefined, enabled: boolean) {
  return useInfiniteQuery({
    queryKey: ['loopHistory', instanceId],
    queryFn: ({ pageParam }) =>
      unwrap(
        api.GET('/api/workflows/instances/{id}/loops/history', {
          params: {
            path: { id: instanceId! },
            query: {
              limit: 50,
              ...(pageParam ? { cursor: pageParam } : {}),
            },
          },
        }),
      ) as Promise<LoopHistoryPage>,
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) => lastPage.next_cursor ?? undefined,
    enabled: !!instanceId && enabled,
  });
}

/**
 * The Context tab's payload — fetched on tab focus (pass `enabled`), and
 * re-polled on the page cadence only while the instance is live. The query
 * key is separate from the snapshot's so tab switches never refetch the
 * snapshot itself.
 */
export function useInstanceContext(
  instanceId: string | undefined,
  args: { enabled: boolean; live: boolean },
  opts?: Opts<InstanceContext>,
) {
  return useQuery({
    queryKey: ['instanceContext', instanceId],
    queryFn: () =>
      unwrap(
        api.GET('/api/workflows/instances/{id}/context', {
          params: { path: { id: instanceId! } },
        }),
      ),
    enabled: !!instanceId && args.enabled,
    refetchInterval: args.live ? 5_000 : false,
    ...opts,
  });
}

/**
 * One Patch's retained authored source — verbatim bytes submitted by its
 * author (Nickel for an external Patch, JSON for a self-Patch), fetched by the
 * stable `patch_key` carried by `AppliedPatchView`.
 */
export function usePatchSource(patchKey: string | undefined, opts?: Opts<PatchSource>) {
  return useQuery({
    queryKey: ['patchSource', patchKey],
    queryFn: () =>
      unwrap(
        api.GET('/api/patches/{patch_key}/source', {
          params: { path: { patch_key: patchKey! } },
        }),
      ),
    enabled: !!patchKey,
    staleTime: Infinity,
    ...opts,
  });
}

export function useTaskInstances(instanceId: string | undefined, opts?: Opts<TaskInstance[]>) {
  return useQuery({
    queryKey: ['taskInstances', instanceId],
    queryFn: () =>
      unwrap(api.GET('/api/workflows/instances/{id}/tasks', { params: { path: { id: instanceId! } } })),
    enabled: !!instanceId,
    ...opts,
  });
}

/**
 * Task-level cancel: `POST /workflows/instances/{id}/tasks/{task_id}/cancel`.
 * The cancel succeeds at the state level immediately (a forced attempt-failure
 * that respawns or grounds `Cancelled` per the retry budget), so on success we
 * invalidate the instance snapshot and task list to repaint the task's badge.
 */
export function useCancelTask(instanceId: string | undefined) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (taskId: string) =>
      unwrap(
        api.POST('/api/workflows/instances/{id}/tasks/{task_id}/cancel', {
          params: { path: { id: instanceId!, task_id: taskId } },
          body: {},
        }),
      ),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['workflowInstance', instanceId] });
      void qc.invalidateQueries({ queryKey: ['taskInstances', instanceId] });
    },
  });
}

/**
 * Workflow-level cancel: `POST /workflows/instances/{id}/cancel` (`node_id`
 * omitted). One atomic pass grounds the whole non-grounded frontier and drives
 * the run to the distinct terminal `Cancelled` outcome. It succeeds at the
 * state level immediately, so on success we invalidate the instance snapshot to
 * repaint the run's badge (and the task list, whose cards flip to `Cancelled`).
 */
export function useCancelRun(instanceId: string | undefined) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () =>
      unwrap(
        api.POST('/api/workflows/instances/{id}/cancel', {
          params: { path: { id: instanceId! } },
          body: {},
        }),
      ),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['workflowInstance', instanceId] });
      void qc.invalidateQueries({ queryKey: ['taskInstances', instanceId] });
    },
  });
}

/** The shadow-lever body a replay may carry. The one-click Resume button sends
 * only `resume_from`; the richer fields are for the API-driven paths. */
export interface ReplayRequestBody {
  resume_from?: string[];
  name?: string;
  inputs?: Record<string, unknown>;
  idempotency_key?: string;
}

/**
 * Replay a terminal run from its archive: `POST /workflows/instances/{id}/replay`.
 * The one-click Resume path passes `resume_from: [nodeId]` for the failed
 * HyperNode the operator is standing on. Returns the `replay_instance_id` (the
 * new run's page) and any `doomed` HyperNodes left blocked. On success we
 * invalidate the source run's replay list so its reverse link refreshes.
 */
export function useReplayRun(instanceId: string | undefined) {
  const qc = useQueryClient();
  return useMutation<ReplayResult, Error, ReplayRequestBody | undefined>({
    mutationFn: (body) =>
      unwrap(
        api.POST('/api/workflows/instances/{id}/replay', {
          params: { path: { id: instanceId! } },
          body: body ?? {},
        }),
      ),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['instanceReplays', instanceId] });
    },
  });
}

/**
 * The reverse link — the replays spawned from a source run
 * (`GET /workflows/instances/{id}/replays`), newest first. Served from the
 * indexed pipeline row, so this is cheap; fetched once per page (no polling).
 */
export function useInstanceReplays(instanceId: string | undefined, opts?: Opts<ReplayRow[]>) {
  return useQuery({
    queryKey: ['instanceReplays', instanceId],
    queryFn: () =>
      unwrap(api.GET('/api/workflows/instances/{id}/replays', { params: { path: { id: instanceId! } } })),
    enabled: !!instanceId,
    ...opts,
  });
}

export function useTaskLogs(
  workflowId: string | undefined,
  instanceId: string | undefined,
  taskId: string | undefined,
  opts?: Opts<TaskLogs>,
) {
  return useQuery({
    queryKey: ['taskLogs', workflowId, instanceId, taskId],
    queryFn: () =>
      unwrap(
        api.GET('/api/workflows/{workflow_id}/instances/{workflow_instance_id}/tasks/{task_instance_id}/logs', {
          params: {
            path: {
              workflow_id: workflowId!,
              workflow_instance_id: instanceId!,
              task_instance_id: taskId!,
            },
          },
        }),
      ) as Promise<TaskLogs>,
    enabled: !!workflowId && !!instanceId && !!taskId,
    ...opts,
  });
}

/** Health page poll cadence. Individually-cheap per-request checks, and the
 * 2-read debounce means a real flip lands within ~2 cadences. */
const HEALTH_POLL_MS = 10_000;

/** What the Health page consumes: the debounced per-row display, the last
 * successful `checked_at`, whether the last read reached the endpoint, first-load
 * flag, and a `recheck` that re-hits the endpoint. */
export interface HealthTail {
  display: HealthDisplay | null;
  checkedAt: string | null;
  reachable: boolean;
  isLoading: boolean;
  recheck: () => void;
}

/**
 * Poll `GET /api/health` and fold each reading through the UI-owned cascade +
 * 2-consecutive-read debounce (`reduceHealth`). Not a `useQuery`: the display is
 * an accumulation over successive readings (each read may only *hold* a row),
 * which react-query's replace-on-refetch model fights — the same reason the
 * event tail hand-rolls its poll.
 *
 * The endpoint is hand-rolled in the `api` crate (not in the generated OpenAPI
 * types), so it is fetched directly rather than through the typed client. A
 * failed fetch is the API-unreachable signal that drives the cascade.
 */
export function useHealth(pollMs = HEALTH_POLL_MS): HealthTail {
  const [state, setState] = useState<HealthState>(initialHealthState);
  const [checkedAt, setCheckedAt] = useState<string | null>(null);
  const [reachable, setReachable] = useState(true);
  const [isLoading, setIsLoading] = useState(true);

  const poll = useCallback(async () => {
    let reading: HealthReading;
    try {
      const res = await fetch('/api/health', { headers: { accept: 'application/json' } });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const response = (await res.json()) as HealthResponse;
      reading = { ok: true, response };
      setCheckedAt(response.checked_at);
      setReachable(true);
    } catch {
      // The endpoint did not answer — that IS the API-down signal (DC-0013), so
      // the cascade reports every row unhealthy on a sustained outage.
      reading = { ok: false };
      setReachable(false);
    }
    setIsLoading(false);
    setState((s) => reduceHealth(s, reading));
  }, []);

  // First load runs immediately so the page is useful before the first tick.
  useEffect(() => {
    void poll();
  }, [poll]);

  useEffect(() => {
    const id = setInterval(() => void poll(), pollMs);
    return () => clearInterval(id);
  }, [poll, pollMs]);

  return { display: state.display, checkedAt, reachable, isLoading, recheck: () => void poll() };
}

interface DashboardClockArgs {
  startSeconds?: number;
  endSeconds?: number;
  /** Pause polling for historical / future windows. Default true. */
  live?: boolean;
}

/**
 * The day-clock's instance list for the selected calendar day (live ∪ archive,
 * merged server-side). Keyed on the day boundaries so a date-picker change
 * invalidates cleanly; polls at 30s only when the selected day is today.
 */
export function useDashboardClock(args: DashboardClockArgs = {}, opts?: Opts<ClockResponse>) {
  const { startSeconds, endSeconds, live = true } = args;
  return useQuery({
    queryKey: ['dashboardClock', startSeconds, endSeconds, live],
    queryFn: () =>
      unwrap(
        api.GET('/api/dashboard/clock', {
          params: {
            query: {
              start_time: startSeconds,
              end_time: endSeconds,
            },
          },
        }),
      ),
    refetchInterval: live ? 30_000 : false,
    ...opts,
  });
}

/**
 * The "Up next" strip — the next `limit` scheduled instances, refreshed on a
 * 30s poll (the dashboard's freshness budget). The lead chip's per-second
 * countdown is a pure client tick against `next_run_at`, not a poll.
 */
export function useUpcoming(limit = 20, opts?: Opts<UpcomingInstance[]>) {
  return useQuery({
    queryKey: ['upcoming', limit],
    queryFn: () => unwrap(api.GET('/api/dashboard/upcoming', { params: { query: { limit } } })),
    refetchInterval: 30_000,
    ...opts,
  });
}

/** Fixed snapshot page plus navigation used by every Event surface. */
export interface EventTail {
  events: ApiEvent[];
  newSeqs: Set<number>;
  isLoading: boolean;
  isFetching: boolean;
  error: Error | null;
  matchingCount: number;
  snapshotHighWater: number;
  pageStart: number;
  olderCursor: string | null;
  newerCursor: string | null;
  atLiveHead: boolean;
  loadOlder: () => void;
  loadNewer: () => void;
  returnToLive: () => void;
}

export const EVENT_BUFFER_CAP = 200;
const EVENT_POLL_MS = 5_000;

type EventPageFetcher = (query: EventHistoryQuery) => Promise<EventPage>;

/** Repeated filter values are sets. Keep their client reset key insensitive to
 * selection order while still binding every generated query field. */
function eventFilterKey(filters: EventHistoryQuery): string {
  return JSON.stringify(
    Object.entries(filters)
      .filter(([, value]) => value !== undefined && value !== null && value !== '')
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([key, value]) => [key, Array.isArray(value) ? [...value].sort() : value]),
  );
}

function useEventPages(
  fetchPage: EventPageFetcher,
  filters: EventHistoryQuery,
  active: boolean,
): EventTail {
  const [page, setPage] = useState<EventPage | null>(null);
  const pageRef = useRef<EventPage | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [pageIndex, setPageIndex] = useState(0);
  const [newSeqs, setNewSeqs] = useState<Set<number>>(() => new Set());
  const [isLoading, setIsLoading] = useState(true);
  const [isFetching, setIsFetching] = useState(false);
  const [error, setError] = useState<Error | null>(null);
  const requestRef = useRef(0);
  const activeRef = useRef(active);
  activeRef.current = active;
  const filterKey = eventFilterKey(filters);

  const load = useCallback(
    async (
      nextCursor: string | null,
      nextPageIndex: number,
      markArrivals: boolean,
    ) => {
      const request = ++requestRef.current;
      const previous = pageRef.current;
      setIsFetching(true);
      if (previous === null) setIsLoading(true);
      try {
        const next = await fetchPage({
          ...filters,
          ...(nextCursor ? { cursor: nextCursor } : {}),
        });
        if (request !== requestRef.current || (markArrivals && !activeRef.current)) return;
        setError(null);
        if (markArrivals && previous) {
          setNewSeqs(
            new Set(
              next.items
                .filter((event) => event.seq > previous.snapshot_high_water)
                .map((event) => event.seq),
            ),
          );
        } else {
          setNewSeqs(new Set());
        }
        pageRef.current = next;
        setPage(next);
        setCursor(nextCursor);
        setPageIndex(nextPageIndex);
      } catch (cause) {
        if (request !== requestRef.current || (markArrivals && !activeRef.current)) return;
        setError(cause instanceof Error ? cause : new Error(String(cause)));
      } finally {
        if (request === requestRef.current) {
          setIsLoading(false);
          setIsFetching(false);
        }
      }
    },
    // The canonical key is the reset boundary; the generated query object is
    // intentionally captured only when its logical values change.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [fetchPage, filterKey],
  );

  useEffect(() => {
    requestRef.current += 1;
    pageRef.current = null;
    setPage(null);
    setCursor(null);
    setPageIndex(0);
    setNewSeqs(new Set());
    setError(null);
    setIsLoading(true);
    void load(null, 0, false);
    return () => {
      requestRef.current += 1;
    };
  }, [fetchPage, filterKey, load]);

  useEffect(() => {
    if (!active || cursor !== null || !page?.at_live_head) return undefined;
    const id = setInterval(() => void load(null, 0, true), EVENT_POLL_MS);
    return () => clearInterval(id);
  }, [active, cursor, load, page?.at_live_head]);

  return {
    events: useMemo(() => displayOrdered(page?.items ?? []), [page?.items]),
    newSeqs,
    isLoading,
    isFetching,
    error,
    matchingCount: page?.matching_count ?? 0,
    snapshotHighWater: page?.snapshot_high_water ?? 0,
    pageStart: page && page.items.length > 0 ? pageIndex * EVENT_BUFFER_CAP + 1 : 0,
    olderCursor: page?.older_cursor ?? null,
    newerCursor: page?.newer_cursor ?? null,
    atLiveHead: (page?.at_live_head ?? false) && cursor === null,
    loadOlder: () => {
      if (page?.older_cursor && !isFetching) {
        void load(page.older_cursor, pageIndex + 1, false);
      }
    },
    loadNewer: () => {
      if (page?.newer_cursor && !isFetching) {
        void load(page.newer_cursor, Math.max(0, pageIndex - 1), false);
      }
    },
    returnToLive: () => {
      if (!isFetching) void load(null, 0, false);
    },
  };
}

/** Snapshot history and live-head polling for the global Event log. */
export function useEventTail(
  active: boolean,
  filters: EventHistoryQuery = {},
): EventTail {
  const fetchPage = useCallback<EventPageFetcher>(
    (query) => unwrap(api.GET('/api/events', { params: { query } })),
    [],
  );
  return useEventPages(fetchPage, filters, active);
}

/** The same paged contract scoped by the Workflow-instance route. */
export function useInstanceEventTail(
  id: string | undefined,
  active: boolean,
  filters: EventHistoryQuery = {},
): EventTail {
  const fetchPage = useCallback<EventPageFetcher>(
    (query) => {
      if (!id) {
        return Promise.resolve({
          items: [],
          matching_count: 0,
          snapshot_high_water: 0,
          older_cursor: null,
          newer_cursor: null,
          at_live_head: true,
        });
      }
      return unwrap(
        api.GET('/api/workflows/instances/{id}/events', {
          params: { path: { id }, query },
        }),
      );
    },
    [id],
  );
  return useEventPages(fetchPage, filters, active);
}

/** The same paged contract scoped by the Task-instance route. */
export function useTaskEventTail(
  id: string | undefined,
  taskId: string | undefined,
  active: boolean,
  filters: EventHistoryQuery = {},
): EventTail {
  const fetchPage = useCallback<EventPageFetcher>(
    (query) => {
      if (!id || !taskId) {
        return Promise.resolve({
          items: [],
          matching_count: 0,
          snapshot_high_water: 0,
          older_cursor: null,
          newer_cursor: null,
          at_live_head: true,
        });
      }
      return unwrap(
        api.GET(
          '/api/workflows/instances/{workflow_instance_id}/tasks/{task_instance_id}/events',
          {
            params: {
              path: { workflow_instance_id: id, task_instance_id: taskId },
              query,
            },
          },
        ),
      );
    },
    [id, taskId],
  );
  return useEventPages(fetchPage, filters, active);
}
