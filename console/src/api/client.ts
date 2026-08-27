import createClient from 'openapi-fetch';
import type { paths, components } from './types.gen';

export const api = createClient<paths>({
  baseUrl: '',
});

export type Workflow = components['schemas']['Workflow'];
export type WorkflowDetail = components['schemas']['WorkflowDetail'];
export type WorkflowStatusResponse = components['schemas']['WorkflowStatusResponse'];
export type AvailableVersion = components['schemas']['AvailableVersion'];
export type Trigger = components['schemas']['Trigger'];
export type WorkflowInstance = components['schemas']['WorkflowInstance'];
export type InstanceSnapshot = components['schemas']['InstanceSnapshot'];
export type LoopHistory = components['schemas']['LoopHistory'];
export type LoopHistoryPage = components['schemas']['LoopHistoryPage'];
export type LoopActivationSummary = components['schemas']['LoopActivationSummaryDoc'];
export type LoopTurnRecord = components['schemas']['LoopTurnRecordDoc'];
export type IgnoredLoopExecutionEvent =
  components['schemas']['IgnoredLoopExecutionEventDoc'];
export type AppliedPatchView = components['schemas']['AppliedPatchView'];
export type PatchOpView = components['schemas']['PatchOpView'];
export type PatchSource = components['schemas']['PatchSource'];
export type SnapshotTaskDef = components['schemas']['SnapshotTaskDef'];
export type SnapshotTaskInstance = components['schemas']['SnapshotTaskInstance'];
export type SnapshotGraph = components['schemas']['SnapshotGraph'];
export type GateView = components['schemas']['GateView'];
export type InstanceContext = components['schemas']['InstanceContext'];
export type CtxEntry = components['schemas']['CtxEntry'];
export type RoutingValueView = components['schemas']['RoutingValueView'];
export type TaskInstance = components['schemas']['TaskInstance'];
export type ClockResponse = components['schemas']['ClockResponse'];
export type ClockInstance = components['schemas']['ClockInstance'];
export type CalendarResponse = components['schemas']['CalendarResponse'];
export type DayCounts = components['schemas']['DayCounts'];
export type UpcomingInstance = components['schemas']['UpcomingInstance'];
export type TaskLogs = components['schemas']['TaskLogs'];
export type TaskLogPage = components['schemas']['TaskLogBatchResponse'];
export type Event = components['schemas']['Event'];
export type EventPage = components['schemas']['EventPage'];
export type EventCategory = components['schemas']['EventCategory'];
export type EventType = components['schemas']['EventType'];
export type EventAttention = components['schemas']['EventAttention'];
export type EventHistoryQuery =
  NonNullable<paths['/api/events']['get']['parameters']['query']>;
export type TriggerProvenanceView = components['schemas']['TriggerProvenanceView'];
export type IdentityRef = components['schemas']['IdentityRef'];
export type ReplayResult =
  | components['schemas']['ReplayAcceptedResponse']
  | components['schemas']['ReplayDeduplicatedResponse'];
export type ReplayRow = components['schemas']['ReplayRow'];
export type TenantInfo = components['schemas']['TenantInfo'];
export type ActivityEvent = components['schemas']['ActivityEventResponse'];
export type ActivitySignal = components['schemas']['ActivitySignalResponse'];
export type ActivityEventsPage = components['schemas']['ActivityEventsPageResponse'];
export type ActivitySignalsPage = components['schemas']['ActivitySignalsPageResponse'];
export type ActivityEventDetail = components['schemas']['ActivityEventDetailResponse'];
export type ActivitySignalDetail = components['schemas']['ActivitySignalDetailResponse'];
export type ActivityEventState = components['schemas']['ActivityEventState'];
export type ActivityEventResult = components['schemas']['ActivityEventResult'];
export type ActivityTransport = components['schemas']['ActivityTransport'];
export type ActivitySignalState = components['schemas']['ActivitySignalState'];
export type ActivitySignalResult = components['schemas']['ActivitySignalResult'];
export type ActivitySignalVariant = components['schemas']['ActivitySignalVariant'];
export type ActivitySignalSourceKind = components['schemas']['ActivitySignalSourceKind'];
export type ActivityEventQuery = NonNullable<
  paths['/api/activity/events']['get']['parameters']['query']
>;
export type ActivitySignalQuery = NonNullable<
  paths['/api/activity/signals']['get']['parameters']['query']
>;

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
    this.name = 'ApiError';
  }
}

function responseErrorMessage(error: unknown, response: Response): string {
  if (typeof error === 'string') return error;
  if (typeof error === 'object' && error !== null) {
    const payload = error as { error?: unknown; message?: unknown };
    if (typeof payload.message === 'string') return payload.message;
    if (typeof payload.error === 'string') return payload.error;
  }
  return `HTTP ${response.status} ${response.statusText}`;
}

export async function unwrap<T>(p: Promise<{ data?: T; error?: unknown; response: Response }>): Promise<T> {
  const { data, error, response } = await p;
  if (error !== undefined || !response.ok) {
    const msg = responseErrorMessage(error, response);
    throw new ApiError(response.status, msg);
  }
  return data as T;
}
