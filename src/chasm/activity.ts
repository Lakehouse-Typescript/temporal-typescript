import type { ChasmExecutionKey, ChasmExecutionListEntry, ChasmExecutionRecord } from '../domain.js';
import { createHash } from 'node:crypto';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { MatchingTaskSnapshot } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import {
  chasmActivityTaskId,
  type ChasmActivityTaskRef,
} from '../matching/chasm-activity-task.js';
import { matchingTaskFairnessWeight } from '../matching/matching-task-store.js';
import { temporal } from '../temporal-proto.js';
import { maximumGoDurationMs } from '../temporal-duration.js';
import {
  ChasmConcurrentUpdateError,
  ChasmExecutionClosedError,
  ChasmExecutionNotFoundError,
  type ChasmEngine,
  type ChasmStartResult,
} from './engine.js';
import type {
  ChasmComponentResult,
  ChasmLibraryDefinition,
  ChasmScheduledTask,
  ChasmTaskContext,
  ChasmTaskDefinition,
  ChasmTransitionContext,
} from './registry.js';

export const TEMPORAL_ACTIVITY_CHASM_LIBRARY = 'activity';
export const TEMPORAL_ACTIVITY_CHASM_COMPONENT = 'activity';
export const TEMPORAL_ACTIVITY_CHASM_ARCHETYPE = 'activity.activity';
export const TEMPORAL_ACTIVITY_CHASM_DISPATCH_TASK = 'dispatch';
export const TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK = 'timeout';
export const TEMPORAL_ACTIVITY_WORKFLOW_ID_PREFIX = '__temporal_activity__/';

export function temporalActivityWorkflowId(activityId: string): string {
  return `${TEMPORAL_ACTIVITY_WORKFLOW_ID_PREFIX}${Buffer.from(activityId).toString('base64url')}`;
}

export function activityIdFromTemporalActivityWorkflowId(workflowId: string): string | undefined {
  if (!workflowId.startsWith(TEMPORAL_ACTIVITY_WORKFLOW_ID_PREFIX)) return undefined;
  try {
    const activityId = Buffer.from(workflowId.slice(TEMPORAL_ACTIVITY_WORKFLOW_ID_PREFIX.length), 'base64url').toString('utf8');
    return activityId && temporalActivityWorkflowId(activityId) === workflowId ? activityId : undefined;
  } catch {
    return undefined;
  }
}

export type ChasmActivityStatus =
  | 'scheduled'
  | 'started'
  | 'cancel-requested'
  | 'pause-requested'
  | 'reset-requested'
  | 'paused'
  | 'completed'
  | 'failed'
  | 'canceled'
  | 'terminated'
  | 'timed-out';

export type ChasmActivityRequestKind = 'reset' | 'update-options';

interface CompletedActivityRequest {
  type: ChasmActivityRequestKind;
  requestId: string;
}

export interface ChasmActivityState {
  namespaceId: string;
  activityId: string;
  runId: string;
  activityType: string;
  taskQueue: string;
  request: Record<string, unknown>;
  originalActivityOptions?: Record<string, unknown>;
  /** Legacy, untyped request IDs retained for activities created before request types were tracked. */
  completedRequestIds?: string[];
  completedRequests?: CompletedActivityRequest[];
  lastCancelRequestId?: string;
  lastPauseRequestId?: string;
  lastTerminateRequestId?: string;
  lastUnpauseRequestId?: string;
  status: ChasmActivityStatus;
  scheduledAt: number;
  currentAttemptScheduledTime: number;
  attempt: number;
  matchingTaskGeneration: number;
  scheduleToCloseTime?: number;
  scheduleToStartTimeoutMs?: number;
  startToCloseTimeoutMs?: number;
  heartbeatTimeoutMs?: number;
  startDelayMs: number;
  startedAt?: number;
  startedByRequestId?: string;
  startToCloseDeadline?: number;
  heartbeatDeadline?: number;
  /**
   * Deadline of the single armed heartbeat timer of the current attempt. It may be earlier than
   * heartbeatDeadline: when it fires it re-arms at the latest deadline instead of timing out.
   */
  heartbeatTimerDeadline?: number;
  identity?: string;
  workerVersion?: Record<string, unknown>;
  workerTaskToken?: string;
  heartbeatDetails?: unknown;
  heartbeatCount: number;
  lastHeartbeatTime?: number;
  lastWorkerIdentity?: string;
  lastStartedTime?: number;
  lastAttemptCompleteTime?: number;
  resetRequestId?: string;
  resetShouldClearHeartbeat?: boolean;
  resetShouldPause?: boolean;
  resetRestoreOriginalOptions?: boolean;
  resetJitterOffsetMs?: number;
  lastFailure?: Record<string, unknown>;
  result?: unknown;
  cancelReason?: string;
  cancellationDetails?: unknown;
  startedByPrincipal?: { type: string; nameAtWriteTime: string };
  closedByPrincipal?: { type: string; nameAtWriteTime: string };
  lastWorkerPrincipal?: { type: string; nameAtWriteTime: string } | null;
  firstDispatchAt?: number;
  dispatchingTaskId?: string;
  dispatchedTaskId?: string;
}

export type ChasmActivityTaskContext = ChasmTaskContext<ChasmActivityState>;

type ActivityDispatchHandler = (context: ChasmActivityTaskContext) => Promise<void>;

type ActivityTimeoutKind = 'schedule-to-close' | 'schedule-to-start' | 'start-to-close' | 'heartbeat';
const activityTimeoutKinds = new Set<ActivityTimeoutKind>([
  'schedule-to-close', 'schedule-to-start', 'start-to-close', 'heartbeat',
]);
const activityStatuses = new Set<ChasmActivityStatus>([
  'scheduled', 'started', 'cancel-requested', 'pause-requested', 'reset-requested', 'paused',
  'completed', 'failed', 'canceled', 'terminated', 'timed-out',
]);

export type ChasmActivityEvent =
  | {
      type: 'started';
      now: number;
      requestId?: string;
      identity?: string;
      workerVersion?: Record<string, unknown>;
      workerTaskToken?: string;
      principal?: { type: string; nameAtWriteTime: string };
    }
  | { type: 'heartbeat'; now: number; details?: unknown; identity?: string; principal?: { type: string; nameAtWriteTime: string } }
  | { type: 'completed'; now: number; result?: unknown; principal?: { type: string; nameAtWriteTime: string } }
  | { type: 'failed'; now: number; failure: Record<string, unknown>; retryAt?: number; principal?: { type: string; nameAtWriteTime: string } }
  | { type: 'cancel-requested'; now: number; reason?: string; requestId?: string }
  | { type: 'canceled'; now: number; details?: unknown; requestId?: string; principal?: { type: string; nameAtWriteTime: string } }
  | { type: 'pause-requested'; now: number; requestId?: string }
  | { type: 'paused'; now: number }
  | { type: 'unpaused'; now: number; jitterOffsetMs?: number; requestId?: string }
  | {
      type: 'reset';
      now: number;
      requestId?: string;
      resetHeartbeat: boolean;
      keepPaused: boolean;
      restoreOriginalOptions: boolean;
      jitterOffsetMs: number;
    }
  | { type: 'dispatching'; now: number; taskId: string }
  | { type: 'dispatched'; now: number; taskId: string }
  | { type: 'options-updated'; now: number; request: Record<string, unknown>; requestId?: string }
  | { type: 'terminated'; now: number; reason?: string; requestId?: string; principal?: { type: string; nameAtWriteTime: string } };

const activityOptionFields = [
  'taskQueue', 'scheduleToCloseTimeout', 'scheduleToStartTimeout', 'startToCloseTimeout',
  'heartbeatTimeout', 'retryPolicy', 'priority', 'startDelay',
] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

export function hasCompletedActivityRequest(
  state: ChasmActivityState,
  type: ChasmActivityRequestKind,
  requestId: string | undefined,
): boolean {
  return Boolean(requestId && (state.completedRequests?.some(request =>
    request.type === type && request.requestId === requestId) || state.completedRequestIds?.includes(requestId)));
}

function recordCompletedActivityRequest(
  state: ChasmActivityState,
  type: ChasmActivityRequestKind,
  requestId: string | undefined,
): CompletedActivityRequest[] | undefined {
  if (!requestId || state.completedRequests?.some(request =>
    request.type === type && request.requestId === requestId)) return state.completedRequests;
  return [...(state.completedRequests ?? []), { type, requestId }].slice(-1_000);
}

function durationMilliseconds(value: unknown): number {
  if (!isRecord(value)) return 0;
  const seconds = Number(value.seconds ?? 0);
  const nanos = Number(value.nanos ?? 0);
  const milliseconds = seconds * 1_000 + nanos / 1_000_000;
  return Number.isFinite(milliseconds) && milliseconds > 0 ? milliseconds : 0;
}

function retryDelayOverrideMilliseconds(value: unknown): number | undefined {
  if (!isRecord(value)) return undefined;
  const seconds = Number(value.seconds ?? 0);
  const nanos = Number(value.nanos ?? 0);
  const milliseconds = seconds * 1_000 + nanos / 1_000_000;
  return Number.isFinite(milliseconds) ? milliseconds : undefined;
}

function assertIdentity(state: ChasmActivityState, context: ChasmTransitionContext): void {
  if (state.namespaceId !== context.namespaceId || state.activityId !== context.businessId || state.runId !== context.runId) {
    throw new Error('CHASM Activity state identity does not match its execution key');
  }
}

function taskData(value: Record<string, unknown>): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}

function readTaskData(data: Uint8Array | undefined): Record<string, unknown> {
  if (!data) return {};
  const parsed: unknown = JSON.parse(new TextDecoder().decode(data));
  if (!isRecord(parsed)) throw new Error('CHASM Activity task data must be an object');
  return parsed;
}

function timeoutDeadline(state: ChasmActivityState, kind: ActivityTimeoutKind): number | undefined {
  if (kind === 'schedule-to-close') return state.scheduleToCloseTime;
  if (kind === 'schedule-to-start') {
    return state.scheduleToStartTimeoutMs === undefined
      ? undefined
      : state.currentAttemptScheduledTime + state.scheduleToStartTimeoutMs;
  }
  if (kind === 'start-to-close') return state.startToCloseDeadline;
  return state.heartbeatDeadline;
}

function activityDispatchTask(state: ChasmActivityState): ChasmScheduledTask | undefined {
  if (state.status !== 'scheduled') return undefined;
  const taskId = chasmActivityTaskId({
    namespaceId: state.namespaceId,
    activityId: state.activityId,
    runId: state.runId,
    attempt: state.attempt,
    generation: state.matchingTaskGeneration,
  });
  if (state.dispatchedTaskId === taskId || state.dispatchingTaskId === taskId) return undefined;
  return {
    type: TEMPORAL_ACTIVITY_CHASM_DISPATCH_TASK,
    data: taskData({ attempt: state.attempt, taskId }),
    scheduledTime: state.currentAttemptScheduledTime,
  };
}

function activityTimeoutTask(state: ChasmActivityState, kind: ActivityTimeoutKind): ChasmScheduledTask | undefined {
  if (['completed', 'failed', 'canceled', 'terminated', 'timed-out'].includes(state.status)) return undefined;
  if ((kind === 'schedule-to-start' && state.status !== 'scheduled') ||
    ((kind === 'start-to-close' || kind === 'heartbeat') &&
      state.status !== 'started' && state.status !== 'cancel-requested' && state.status !== 'pause-requested' &&
      state.status !== 'reset-requested')) {
    return undefined;
  }
  const deadline = timeoutDeadline(state, kind);
  if (deadline === undefined || deadline <= 0) return undefined;
  return {
    type: TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK,
    data: taskData({ attempt: state.attempt, deadline, kind }),
    scheduledTime: deadline,
  };
}

function heartbeatTimerDeadlineOf(task: ChasmScheduledTask): number | undefined {
  if (task.type !== TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK) return undefined;
  const data = readTaskData(task.data);
  return data.kind === 'heartbeat' ? Number(data.deadline) : undefined;
}

/**
 * Records which heartbeat timer is armed so heartbeats can reuse it instead of scheduling a new timer task
 * each time. A timer only survives while the same attempt is still running with a heartbeat timeout.
 */
function withHeartbeatTimer(
  previous: ChasmActivityState,
  result: ChasmComponentResult<ChasmActivityState>,
): ChasmComponentResult<ChasmActivityState> {
  const next = result.state;
  const scheduled = (result.tasks ?? []).map(heartbeatTimerDeadlineOf).filter(deadline => deadline !== undefined);
  const timer = scheduled.length > 0
    ? scheduled[scheduled.length - 1]
    : next.heartbeatDeadline !== undefined && next.attempt === previous.attempt && next.startedAt === previous.startedAt
      ? previous.heartbeatTimerDeadline : undefined;
  if (timer === next.heartbeatTimerDeadline) return result;
  const { heartbeatTimerDeadline: _heartbeatTimerDeadline, ...withoutTimer } = next;
  return { ...result, state: timer === undefined ? withoutTimer : { ...withoutTimer, heartbeatTimerDeadline: timer } };
}

function scheduledTasks(state: ChasmActivityState): ChasmScheduledTask[] {
  return [
    activityDispatchTask(state),
    activityTimeoutTask(state, 'schedule-to-close'),
    activityTimeoutTask(state, 'schedule-to-start'),
    activityTimeoutTask(state, 'start-to-close'),
    activityTimeoutTask(state, 'heartbeat'),
  ].filter((task): task is ChasmScheduledTask => task !== undefined);
}

function nextAttemptTasks(state: ChasmActivityState): ChasmScheduledTask[] {
  return [activityDispatchTask(state), activityTimeoutTask(state, 'schedule-to-start')]
    .filter((task): task is ChasmScheduledTask => task !== undefined);
}

function tasksAfterAttemptReset(previous: ChasmActivityState, next: ChasmActivityState): ChasmScheduledTask[] {
  const tasks = next.status === 'scheduled' ? nextAttemptTasks(next) : [];
  if (timeoutDeadline(previous, 'schedule-to-close') !== timeoutDeadline(next, 'schedule-to-close')) {
    const task = activityTimeoutTask(next, 'schedule-to-close');
    if (task) tasks.push(task);
  }
  return tasks;
}

export function chasmActivityMatchingTaskSnapshot(
  state: ChasmActivityState,
  historyShardCount: number,
  snapshotState: MatchingTaskSnapshot['state'] = 'queued',
  revision = 1,
): MatchingTaskSnapshot {
  const priority = isRecord(state.request.priority) ? state.request.priority : {};
  const taskId = chasmActivityTaskId({
    namespaceId: state.namespaceId,
    activityId: state.activityId,
    runId: state.runId,
    attempt: state.attempt,
    generation: state.matchingTaskGeneration,
  });
  const taskQueue = state.taskQueue;
  const workflowId = temporalActivityWorkflowId(state.activityId);
  const taskIdNumber = createHash('sha256').update(taskId).digest().readBigUInt64BE(0) & 0x7fff_ffff_ffff_ffffn;
  return {
    id: taskId,
    temporalTaskId: (taskIdNumber || 1n).toString(),
    ...(snapshotState === 'queued'
      ? { historyShardId: workflowHistoryShardId(state.namespaceId, workflowId, historyShardCount) }
      : {}),
    namespaceId: state.namespaceId,
    pollNamespaceId: state.namespaceId,
    workflowId,
    runId: state.runId,
    kind: 'activity',
    taskQueue,
    scheduledEventId: 2,
    availableAt: Math.floor(state.currentAttemptScheduledTime),
    attempt: 0,
    createdAt: Math.floor(state.lastAttemptCompleteTime ?? state.scheduledAt),
    priorityKey: Number(priority.priorityKey ?? 0) || 3,
    fairnessKey: typeof priority.fairnessKey === 'string' ? priority.fairnessKey : '',
    fairnessWeight: matchingTaskFairnessWeight(Number(priority.fairnessWeight ?? 0) || 1),
    state: snapshotState,
    revision,
    versioningRevisionNumber: 0,
  };
}

function lifecycleState(status: ChasmActivityStatus): 'running' | 'paused' | 'completed' | 'failed' {
  if (status === 'paused') return 'paused';
  if (status === 'failed' || status === 'timed-out') return 'failed';
  if (status === 'completed' || status === 'canceled' || status === 'terminated') return 'completed';
  return 'running';
}

function retryDelay(state: ChasmActivityState, failure?: Record<string, unknown>): number {
  const retryPolicy = state.request.retryPolicy;
  if (!isRecord(retryPolicy)) return 0;
  const retryFailure = failure ?? state.lastFailure;
  const applicationFailure = isRecord(retryFailure?.applicationFailureInfo)
    ? retryFailure.applicationFailureInfo : undefined;
  const initial = durationMilliseconds(retryPolicy.initialInterval) || 1_000;
  const maximum = durationMilliseconds(retryPolicy.maximumInterval) || initial * 100;
  const coefficient = Math.max(1, Number(retryPolicy.backoffCoefficient ?? 2));
  const interval = initial * coefficient ** Math.max(0, state.attempt - 1);
  if (applicationFailure && isRecord(applicationFailure.nextRetryDelay)) {
    const override = retryDelayOverrideMilliseconds(applicationFailure.nextRetryDelay);
    return override === undefined ? maximum : Math.max(-maximumGoDurationMs, Math.min(override, maximumGoDurationMs));
  }
  return Number.isFinite(interval) ? Math.min(interval, maximum) : maximum;
}

function activityRetryDecision(
  state: ChasmActivityState,
  failure: Record<string, unknown>,
  now: number,
): { retryAt?: number; scheduleToCloseExpired?: boolean } {
  const policy = state.request.retryPolicy;
  if (!isRecord(policy)) return {};
  const nonRetryableTypes = Array.isArray(policy.nonRetryableErrorTypes) ? policy.nonRetryableErrorTypes : [];
  if (failure.terminatedFailureInfo != null || failure.canceledFailureInfo != null) return {};

  const timeoutFailureInfo = isRecord(failure.timeoutFailureInfo) ? failure.timeoutFailureInfo : undefined;
  if (timeoutFailureInfo) {
    const timeoutType = Number(timeoutFailureInfo.timeoutType);
    const failureType = timeoutType === temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE
      ? 'TemporalTimeout:StartToClose'
      : timeoutType === temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_HEARTBEAT
        ? 'TemporalTimeout:Heartbeat'
        : undefined;
    if (failureType === undefined || nonRetryableTypes.includes(failureType)) return {};
  }

  const serverFailureInfo = isRecord(failure.serverFailureInfo) ? failure.serverFailureInfo : undefined;
  if (serverFailureInfo?.nonRetryable === true) return {};

  const applicationFailure = isRecord(failure.applicationFailureInfo) ? failure.applicationFailureInfo : undefined;
  const failureType = String(applicationFailure?.type ?? '');
  if (applicationFailure?.nonRetryable === true || applicationFailure && nonRetryableTypes.includes(failureType)) return {};
  const maximumAttempts = Number(policy.maximumAttempts ?? 0);
  if (maximumAttempts > 0 && state.attempt >= maximumAttempts) return {};
  if (applicationFailure && retryDelayOverrideMilliseconds(applicationFailure.nextRetryDelay) === 0) return {};
  const delay = retryDelay(state, failure);
  if (!Number.isFinite(delay)) return {};
  const retryAt = now + delay;
  if (state.scheduleToCloseTime !== undefined && retryAt > state.scheduleToCloseTime) {
    return { scheduleToCloseExpired: true };
  }
  return { retryAt };
}

function canRetry(state: ChasmActivityState, failure: Record<string, unknown>, now: number): number | undefined {
  return activityRetryDecision(state, failure, now).retryAt;
}

function retryState(
  state: ChasmActivityState,
  failure: Record<string, unknown>,
  retryAt: number,
  completedAt: number,
): ChasmActivityState {
  const {
    startedAt: _startedAt,
    startToCloseDeadline: _startToCloseDeadline,
    heartbeatDeadline: _heartbeatDeadline,
    heartbeatTimerDeadline: _heartbeatTimerDeadline,
    workerTaskToken: _workerTaskToken,
    resetRequestId: _resetRequestId,
    resetShouldClearHeartbeat: _resetShouldClearHeartbeat,
    resetShouldPause: _resetShouldPause,
    resetRestoreOriginalOptions: _resetRestoreOriginalOptions,
    resetJitterOffsetMs: _resetJitterOffsetMs,
    ...retained
  } = state;
  return {
    ...retained,
    status: state.status === 'pause-requested' ? 'paused' : 'scheduled',
    attempt: state.attempt + 1,
    currentAttemptScheduledTime: retryAt,
    lastFailure: failure,
    lastAttemptCompleteTime: completedAt,
  };
}

function resetToFirstAttempt(
  state: ChasmActivityState,
  now: number,
  keepPaused: boolean,
  resetHeartbeat: boolean,
  restoreOriginalOptions: boolean,
  jitterOffsetMs: number,
  requestId?: string,
): ChasmActivityState {
  const {
    startedAt: _startedAt,
    startedByRequestId: _startedByRequestId,
    startToCloseDeadline: _startToCloseDeadline,
    heartbeatDeadline: _heartbeatDeadline,
    heartbeatTimerDeadline: _heartbeatTimerDeadline,
    workerTaskToken: _workerTaskToken,
    dispatchingTaskId: _dispatchingTaskId,
    dispatchedTaskId: _dispatchedTaskId,
    scheduleToCloseTime: _scheduleToCloseTime,
    scheduleToStartTimeoutMs: _scheduleToStartTimeoutMs,
    startToCloseTimeoutMs: _startToCloseTimeoutMs,
    heartbeatTimeoutMs: _heartbeatTimeoutMs,
    heartbeatDetails: existingHeartbeatDetails,
    lastHeartbeatTime: existingLastHeartbeatTime,
    resetRequestId: _resetRequestId,
    resetShouldClearHeartbeat: _resetShouldClearHeartbeat,
    resetShouldPause: _resetShouldPause,
    resetRestoreOriginalOptions: _resetRestoreOriginalOptions,
    resetJitterOffsetMs: _resetJitterOffsetMs,
    ...retained
  } = state;
  let request = state.request;
  let taskQueue = state.taskQueue;
  let startDelayMs = state.startDelayMs;
  let scheduleToCloseTime = state.scheduleToCloseTime;
  let scheduleToStartTimeoutMs = state.scheduleToStartTimeoutMs;
  let startToCloseTimeoutMs = state.startToCloseTimeoutMs;
  let heartbeatTimeoutMs = state.heartbeatTimeoutMs;
  if (restoreOriginalOptions) {
    request = { ...state.request };
    const original = state.originalActivityOptions ?? {};
    for (const field of activityOptionFields) {
      if (Object.hasOwn(original, field)) request[field] = original[field];
      else delete request[field];
    }
    taskQueue = isRecord(request.taskQueue) ? String(request.taskQueue.name ?? '') : state.taskQueue;
    startDelayMs = durationMilliseconds(request.startDelay);
    const scheduleToCloseTimeoutMs = durationMilliseconds(request.scheduleToCloseTimeout);
    scheduleToStartTimeoutMs = request.scheduleToStartTimeout === undefined
      ? scheduleToCloseTimeoutMs : durationMilliseconds(request.scheduleToStartTimeout);
    startToCloseTimeoutMs = durationMilliseconds(request.startToCloseTimeout);
    heartbeatTimeoutMs = durationMilliseconds(request.heartbeatTimeout);
    scheduleToCloseTime = scheduleToCloseTimeoutMs > 0
      ? state.scheduledAt + startDelayMs + scheduleToCloseTimeoutMs : undefined;
  }
  const completedRequests = recordCompletedActivityRequest(state, 'reset', requestId);
  return {
    ...retained,
    request,
    taskQueue,
    startDelayMs,
    status: keepPaused ? 'paused' : 'scheduled',
    attempt: 1,
    matchingTaskGeneration: state.matchingTaskGeneration + 1,
    currentAttemptScheduledTime: now + Math.max(0, jitterOffsetMs),
    ...(scheduleToCloseTime === undefined ? {} : { scheduleToCloseTime }),
    ...(scheduleToStartTimeoutMs === undefined ? {} : { scheduleToStartTimeoutMs }),
    ...(startToCloseTimeoutMs === undefined ? {} : { startToCloseTimeoutMs }),
    ...(heartbeatTimeoutMs === undefined ? {} : { heartbeatTimeoutMs }),
    ...(resetHeartbeat ? {} : {
      ...(existingHeartbeatDetails === undefined ? {} : { heartbeatDetails: existingHeartbeatDetails }),
      ...(existingLastHeartbeatTime === undefined ? {} : { lastHeartbeatTime: existingLastHeartbeatTime }),
    }),
    ...(completedRequests === undefined ? {} : { completedRequests }),
  };
}

function applyTimeout(state: ChasmActivityState, kind: ActivityTimeoutKind, now: number): ChasmComponentResult<ChasmActivityState> {
  const timeoutTypes: Record<ActivityTimeoutKind, number> = {
    'schedule-to-close': temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
    'schedule-to-start': temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START,
    'start-to-close': temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
    heartbeat: temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_HEARTBEAT,
  };
  const timeoutNames: Record<ActivityTimeoutKind, string> = {
    'schedule-to-close': 'ScheduleToClose',
    'schedule-to-start': 'ScheduleToStart',
    'start-to-close': 'StartToClose',
    heartbeat: 'Heartbeat',
  };
  const failure = {
    message: `activity ${timeoutNames[kind]} timeout`,
    timeoutFailureInfo: {
      timeoutType: timeoutTypes[kind],
      ...((kind === 'heartbeat' || kind === 'start-to-close') && state.heartbeatDetails !== undefined
        ? { lastHeartbeatDetails: state.heartbeatDetails } : {}),
    },
    ...(state.lastFailure === undefined ? {} : { cause: state.lastFailure }),
  };
  const resetRequestedAttemptTimedOut = state.status === 'reset-requested' &&
    (kind === 'start-to-close' || kind === 'heartbeat');
  const retryDecision = kind === 'schedule-to-start' || kind === 'schedule-to-close'
    || state.status === 'cancel-requested' || resetRequestedAttemptTimedOut
    ? {}
    : activityRetryDecision({ ...state, lastFailure: failure }, failure, now);
  const retryAt = retryDecision.retryAt;
  if (resetRequestedAttemptTimedOut || retryAt !== undefined) {
    const next = resetRequestedAttemptTimedOut
      ? resetToFirstAttempt(
        state,
        now,
        Boolean(state.resetShouldPause),
        Boolean(state.resetShouldClearHeartbeat),
        Boolean(state.resetRestoreOriginalOptions),
        state.resetJitterOffsetMs ?? 0,
        state.resetRequestId,
      )
      : retryState(state, failure, retryAt!, now);
    if (resetRequestedAttemptTimedOut) {
      next.lastFailure = failure;
      next.lastAttemptCompleteTime = now;
    }
    return {
      state: next,
      lifecycleState: lifecycleState(next.status),
      tasks: resetRequestedAttemptTimedOut ? tasksAfterAttemptReset(state, next) : nextAttemptTasks(next),
    };
  }
  const status = kind === 'schedule-to-start' || kind === 'schedule-to-close' || kind === 'start-to-close' || kind === 'heartbeat'
    ? 'timed-out' : 'failed';
  const terminalFailure = retryDecision.scheduleToCloseExpired
    ? {
      ...failure,
      message: 'Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying',
      timeoutFailureInfo: {
        ...failure.timeoutFailureInfo,
        timeoutType: temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
      },
    }
    : failure;
  return { state: { ...state, status, lastFailure: terminalFailure, lastAttemptCompleteTime: now }, lifecycleState: 'failed' };
}

function transitionActivity(
  state: ChasmActivityState,
  event: ChasmActivityEvent,
  context: ChasmTransitionContext,
): ChasmComponentResult<ChasmActivityState> {
  assertIdentity(state, context);
  if ((event.type === 'cancel-requested' || event.type === 'canceled') &&
    event.requestId && state.lastCancelRequestId === event.requestId) return { state, tasks: [] };
  if (event.type === 'terminated' && event.requestId && state.lastTerminateRequestId === event.requestId) {
    return { state, tasks: [] };
  }
  if (state.status === 'completed' || state.status === 'failed' || state.status === 'canceled' ||
    state.status === 'terminated' || state.status === 'timed-out') {
    if (event.type === 'dispatching' || event.type === 'dispatched') {
      return { state, tasks: scheduledTasks(state) };
    }
    throw new Error(`CHASM Activity ${state.activityId} is ${state.status}`);
  }

  let next: ChasmActivityState;
  switch (event.type) {
    case 'started':
      if (state.status !== 'scheduled') throw new Error(`CHASM Activity ${state.activityId} is not scheduled`);
      next = {
        ...state,
        status: 'started',
        startedAt: event.now,
        ...(event.requestId ? { startedByRequestId: event.requestId } : {}),
        ...(state.startToCloseTimeoutMs === undefined
          ? {} : { startToCloseDeadline: event.now + state.startToCloseTimeoutMs }),
        ...(state.heartbeatTimeoutMs === undefined
          ? {} : { heartbeatDeadline: event.now + state.heartbeatTimeoutMs }),
        lastStartedTime: event.now,
        identity: event.identity ?? '',
        lastWorkerIdentity: event.identity ?? '',
        ...(event.workerVersion === undefined ? {} : { workerVersion: event.workerVersion }),
        ...(event.workerTaskToken === undefined ? {} : { workerTaskToken: event.workerTaskToken }),
        ...(state.startedByPrincipal || !event.principal ? {} : { startedByPrincipal: event.principal }),
        lastWorkerPrincipal: event.principal ?? null,
      };
      return {
        state: next,
        tasks: [
          activityTimeoutTask(next, 'start-to-close'),
          activityTimeoutTask(next, 'heartbeat'),
        ].filter((task): task is ChasmScheduledTask => task !== undefined),
      };
    case 'heartbeat':
      if (state.status !== 'started' && state.status !== 'cancel-requested' && state.status !== 'pause-requested' &&
        state.status !== 'reset-requested') {
        throw new Error(`CHASM Activity ${state.activityId} is not started`);
      }
      next = {
        ...state,
        ...(event.details === undefined ? {} : { heartbeatDetails: event.details }),
        heartbeatCount: state.heartbeatCount + 1,
        lastHeartbeatTime: event.now,
        ...(state.heartbeatTimeoutMs === undefined
          ? {} : { heartbeatDeadline: event.now + state.heartbeatTimeoutMs }),
        identity: event.identity ?? state.identity ?? '',
        lastWorkerIdentity: event.identity ?? state.lastWorkerIdentity ?? '',
        lastWorkerPrincipal: event.principal ?? null,
      };
      // The armed timer re-arms itself at the latest deadline when it fires, so a heartbeat only needs a new
      // timer task when none is armed or the armed one would fire after the new deadline.
      if (state.heartbeatTimerDeadline !== undefined && next.heartbeatDeadline !== undefined &&
        state.heartbeatTimerDeadline <= next.heartbeatDeadline) {
        return { state: next, tasks: [] };
      }
      return {
        state: next,
        tasks: [activityTimeoutTask(next, 'heartbeat')]
          .filter((task): task is ChasmScheduledTask => task !== undefined),
      };
    case 'completed':
      if (state.status !== 'scheduled' && state.status !== 'paused' && state.status !== 'started' &&
        state.status !== 'cancel-requested' && state.status !== 'pause-requested' &&
        state.status !== 'reset-requested') {
        throw new Error(`CHASM Activity ${state.activityId} cannot complete from ${state.status}`);
      }
      next = { ...state, status: 'completed', ...(event.result === undefined ? {} : { result: event.result }),
        ...(state.status === 'scheduled' || state.status === 'paused' ? { startedAt: event.now } : {}),
        ...(event.principal ? { closedByPrincipal: event.principal } : {}),
        lastWorkerPrincipal: event.principal ?? null, lastAttemptCompleteTime: event.now };
      break;
    case 'failed': {
      if (state.status !== 'started' && state.status !== 'cancel-requested' && state.status !== 'pause-requested' &&
        state.status !== 'reset-requested') {
        throw new Error(`CHASM Activity ${state.activityId} cannot fail from ${state.status}`);
      }
      const resetRequested = state.status === 'reset-requested';
      const retryAt = state.status === 'cancel-requested' || resetRequested
        ? undefined : event.retryAt ?? canRetry(state, event.failure, event.now);
      if (resetRequested || retryAt !== undefined) {
        next = resetRequested
          ? resetToFirstAttempt(
            state,
            event.now,
            Boolean(state.resetShouldPause),
            Boolean(state.resetShouldClearHeartbeat),
            Boolean(state.resetRestoreOriginalOptions),
            state.resetJitterOffsetMs ?? 0,
            state.resetRequestId,
          )
          : retryState(state, event.failure, retryAt!, event.now);
        if (resetRequested) {
          next.lastFailure = event.failure;
          next.lastAttemptCompleteTime = event.now;
        }
        next.lastWorkerPrincipal = event.principal ?? null;
        return {
          state: next,
          lifecycleState: lifecycleState(next.status),
          tasks: resetRequested ? tasksAfterAttemptReset(state, next) : nextAttemptTasks(next),
        };
      }
      next = { ...state, status: 'failed', lastFailure: event.failure,
        lastAttemptCompleteTime: event.now, ...(event.principal ? { closedByPrincipal: event.principal } : {}),
        lastWorkerPrincipal: event.principal ?? null };
      break;
    }
    case 'cancel-requested': {
      if (state.status === 'cancel-requested') {
        next = { ...state, ...(event.requestId ? { lastCancelRequestId: event.requestId } : {}) };
        break;
      }
      if (state.status !== 'scheduled' && state.status !== 'started' && state.status !== 'pause-requested' &&
        state.status !== 'reset-requested') {
        throw new Error(`CHASM Activity ${state.activityId} cannot request cancellation from ${state.status}`);
      }
      const {
        resetRequestId: _resetRequestId,
        resetShouldClearHeartbeat: _resetShouldClearHeartbeat,
        resetShouldPause: _resetShouldPause,
        resetRestoreOriginalOptions: _resetRestoreOriginalOptions,
        resetJitterOffsetMs: _resetJitterOffsetMs,
        ...stateWithoutResetRequest
      } = state;
      next = {
        ...stateWithoutResetRequest,
        status: 'cancel-requested',
        ...(event.requestId ? { lastCancelRequestId: event.requestId } : {}),
        ...(event.reason === undefined ? {} : { cancelReason: event.reason }),
      };
      break;
    }
    case 'canceled':
      if (state.status !== 'cancel-requested' && state.status !== 'scheduled' &&
        state.status !== 'started' && state.status !== 'pause-requested' && state.status !== 'reset-requested' &&
        state.status !== 'paused') {
        throw new Error(`CHASM Activity ${state.activityId} cannot cancel from ${state.status}`);
      }
      if (state.status === 'reset-requested') {
        next = resetToFirstAttempt(
          state,
          event.now,
          Boolean(state.resetShouldPause),
          Boolean(state.resetShouldClearHeartbeat),
          Boolean(state.resetRestoreOriginalOptions),
          state.resetJitterOffsetMs ?? 0,
          state.resetRequestId,
        );
        next.lastAttemptCompleteTime = event.now;
        next.lastWorkerPrincipal = event.principal ?? null;
        return {
          state: next,
          lifecycleState: lifecycleState(next.status),
          tasks: tasksAfterAttemptReset(state, next),
        };
      }
      next = { ...state, status: 'canceled', ...(event.details === undefined ? {} : { cancellationDetails: event.details }),
        ...(event.requestId ? { lastCancelRequestId: event.requestId } : {}),
        ...(event.principal ? { closedByPrincipal: event.principal } : {}),
        lastWorkerPrincipal: event.principal ?? null, lastAttemptCompleteTime: event.now };
      break;
    case 'pause-requested':
      if (event.requestId && state.lastPauseRequestId === event.requestId) {
        if (state.status === 'pause-requested' && state.startedAt === undefined) {
          next = { ...state, status: 'paused' };
          break;
        }
        return { state, tasks: [] };
      }
      if (state.status !== 'scheduled' && state.status !== 'started' &&
        state.status !== 'pause-requested' && state.status !== 'paused') {
        throw new Error(`CHASM Activity ${state.activityId} cannot request pause from ${state.status}`);
      }
      next = {
        ...state,
        ...(event.requestId ? { lastPauseRequestId: event.requestId } : {}),
        status: state.startedAt !== undefined &&
          (state.status === 'started' || state.status === 'pause-requested') ? 'pause-requested' : 'paused',
      };
      break;
    case 'paused':
      if (state.status !== 'pause-requested') throw new Error(`CHASM Activity ${state.activityId} has no pending pause`);
      next = { ...state, status: 'paused' };
      break;
    case 'unpaused': {
      if (event.requestId && state.lastUnpauseRequestId === event.requestId) return { state, tasks: [] };
      const lastUnpauseRequestId = event.requestId ? { lastUnpauseRequestId: event.requestId } : {};
      if (state.status !== 'paused' && state.status !== 'pause-requested') {
        next = { ...state, ...lastUnpauseRequestId };
        break;
      }
      next = {
        ...state,
        ...lastUnpauseRequestId,
        status: state.startedAt !== undefined ? 'started' : 'scheduled',
        ...(state.startedAt === undefined
          ? { matchingTaskGeneration: state.matchingTaskGeneration + 1 } : {}),
        ...(state.startedAt === undefined
          ? { currentAttemptScheduledTime: event.now + Math.max(0, event.jitterOffsetMs ?? 0) } : {}),
      };
      const tasks = state.startedAt === undefined
        ? nextAttemptTasks(next)
        : state.status === 'paused' ? [
          activityTimeoutTask(next, 'start-to-close'),
          activityTimeoutTask(next, 'heartbeat'),
        ].filter((task): task is ChasmScheduledTask => task !== undefined) : [];
      return { state: next, lifecycleState: lifecycleState(next.status), tasks };
    }
    case 'reset': {
      if (hasCompletedActivityRequest(state, 'reset', event.requestId)) return { state, tasks: [] };
      if (state.status === 'cancel-requested' || state.status === 'reset-requested') {
        throw new Error(`CHASM Activity ${state.activityId} cannot reset from ${state.status}`);
      }
      const activeAttempt = state.status === 'started' || state.status === 'pause-requested';
      const wasInBackoff = state.status === 'scheduled' || state.status === 'paused'
        ? state.attempt > 1 || state.lastFailure !== undefined
        : false;
      if (activeAttempt) {
        if (state.attempt <= 1 && state.lastFailure === undefined) {
          const completedRequests = recordCompletedActivityRequest(state, 'reset', event.requestId);
          return { state: completedRequests ? { ...state, completedRequests } : state, tasks: [] };
        }
        const completedRequests = recordCompletedActivityRequest(state, 'reset', event.requestId);
        next = {
          ...state,
          ...(completedRequests === undefined ? {} : { completedRequests }),
          status: 'reset-requested',
          ...(event.requestId ? { resetRequestId: event.requestId } : {}),
          resetShouldClearHeartbeat: event.resetHeartbeat,
          resetShouldPause: state.status === 'pause-requested' && event.keepPaused,
          resetRestoreOriginalOptions: event.restoreOriginalOptions,
          resetJitterOffsetMs: 0,
        };
        return { state: next, lifecycleState: 'running', tasks: [] };
      }
      if (state.status !== 'scheduled' && state.status !== 'paused') {
        throw new Error(`CHASM Activity ${state.activityId} cannot reset from ${state.status}`);
      }
      if (state.status === 'scheduled' && !wasInBackoff) {
        const completedRequests = recordCompletedActivityRequest(state, 'reset', event.requestId);
        return { state: completedRequests ? { ...state, completedRequests } : state, tasks: [] };
      }
      next = resetToFirstAttempt(
        state,
        event.now,
        event.keepPaused && state.status === 'paused',
        event.resetHeartbeat,
        event.restoreOriginalOptions,
        wasInBackoff ? event.jitterOffsetMs : 0,
        event.requestId,
      );
      return {
        state: next,
        lifecycleState: lifecycleState(next.status),
        tasks: tasksAfterAttemptReset(state, next),
      };
    }
    case 'dispatching':
    case 'dispatched': {
      const currentTaskId = chasmActivityTaskId({
        namespaceId: state.namespaceId,
        activityId: state.activityId,
        runId: state.runId,
        attempt: state.attempt,
        generation: state.matchingTaskGeneration,
      });
      if (event.taskId !== currentTaskId) return { state, tasks: [] };
      if (event.type === 'dispatched' && state.dispatchedTaskId === event.taskId) {
        return { state, tasks: [] };
      }
      const { dispatchingTaskId: _dispatchingTaskId, ...stateWithoutDispatchingTask } = state;
      next = {
        ...stateWithoutDispatchingTask,
        ...(state.firstDispatchAt === undefined ? { firstDispatchAt: event.now } : {}),
        ...(event.type === 'dispatching'
          ? { dispatchingTaskId: event.taskId }
          : { dispatchedTaskId: event.taskId }),
      };
      break;
    }
    case 'options-updated': {
      if (!isRecord(event.request)) throw new Error('CHASM Activity option update request must be an object');
      if (hasCompletedActivityRequest(state, 'update-options', event.requestId)) {
        return { state, tasks: [] };
      }
      const request = event.request;
      const scheduleToCloseTimeoutMs = durationMilliseconds(request.scheduleToCloseTimeout);
      const scheduleToStartTimeoutMs = request.scheduleToStartTimeout === undefined
        ? scheduleToCloseTimeoutMs : durationMilliseconds(request.scheduleToStartTimeout);
      const startToCloseTimeoutMs = durationMilliseconds(request.startToCloseTimeout);
      const heartbeatTimeoutMs = durationMilliseconds(request.heartbeatTimeout);
      const startDelayMs = durationMilliseconds(request.startDelay);
      if (state.firstDispatchAt !== undefined && startDelayMs !== state.startDelayMs) {
        throw new Error('CHASM Activity start delay cannot change after first dispatch');
      }
      const taskQueue = isRecord(request.taskQueue) ? String(request.taskQueue.name ?? '') : '';
      if (!taskQueue) throw new Error('CHASM Activity option update has no task queue');
      const completedRequests = recordCompletedActivityRequest(state, 'update-options', event.requestId);
      const {
        scheduleToCloseTime: _scheduleToCloseTime,
        scheduleToStartTimeoutMs: _scheduleToStartTimeoutMs,
        startToCloseTimeoutMs: _startToCloseTimeoutMs,
        heartbeatTimeoutMs: _heartbeatTimeoutMs,
        startToCloseDeadline: _startToCloseDeadline,
        heartbeatDeadline: _heartbeatDeadline,
        ...stateWithoutTimeouts
      } = state;
      const isInitialSchedule = state.attempt === 1 && state.startedAt === undefined &&
        state.lastFailure === undefined && state.firstDispatchAt === undefined;
      const startDelayForDeadlines = isInitialSchedule ? startDelayMs : state.startDelayMs;
      next = {
        ...stateWithoutTimeouts,
        request,
        taskQueue,
        startDelayMs: isInitialSchedule ? startDelayMs : state.startDelayMs,
        matchingTaskGeneration: state.status === 'scheduled'
          ? state.matchingTaskGeneration + 1 : state.matchingTaskGeneration,
        ...(completedRequests === undefined ? {} : { completedRequests }),
        ...(scheduleToCloseTimeoutMs > 0
          ? { scheduleToCloseTime: state.scheduledAt + startDelayForDeadlines + scheduleToCloseTimeoutMs }
          : {}),
        ...(scheduleToStartTimeoutMs > 0 ? { scheduleToStartTimeoutMs } : {}),
        ...(startToCloseTimeoutMs > 0 ? { startToCloseTimeoutMs } : {}),
        ...(heartbeatTimeoutMs > 0 ? { heartbeatTimeoutMs } : {}),
        ...(isInitialSchedule ? { currentAttemptScheduledTime: state.scheduledAt + startDelayMs } : {}),
        ...(state.startedAt !== undefined && startToCloseTimeoutMs > 0
          ? { startToCloseDeadline: state.startedAt + startToCloseTimeoutMs }
          : {}),
        ...(state.startedAt !== undefined && heartbeatTimeoutMs > 0
          ? { heartbeatDeadline: (state.lastHeartbeatTime ?? state.startedAt) + heartbeatTimeoutMs }
          : {}),
      };
      const tasks: ChasmScheduledTask[] = [];
      const dispatch = activityDispatchTask(next);
      if (dispatch) tasks.push(dispatch);
      for (const kind of activityTimeoutKinds) {
        if (timeoutDeadline(state, kind) === timeoutDeadline(next, kind)) continue;
        const task = activityTimeoutTask(next, kind);
        if (task) tasks.push(task);
      }
      return { state: next, lifecycleState: lifecycleState(next.status), tasks };
    }
    case 'terminated':
      next = { ...state, status: 'terminated', ...(event.reason === undefined ? {} : { cancelReason: event.reason }),
        ...(event.requestId ? { lastTerminateRequestId: event.requestId } : {}),
        ...(event.principal ? { closedByPrincipal: event.principal } : {}), lastAttemptCompleteTime: event.now };
      break;
  }
  return { state: next, lifecycleState: lifecycleState(next.status), tasks: [] };
}

function encodeValue(value: unknown): unknown {
  if (value instanceof Uint8Array) return { tag: 'bytes', value: Buffer.from(value).toString('base64') };
  if (Array.isArray(value)) return { tag: 'array', value: value.map(encodeValue) };
  if (isRecord(value)) {
    return { tag: 'object', value: Object.fromEntries(Object.entries(value).map(([key, item]) => [key, encodeValue(item)])) };
  }
  return value;
}

function decodeValue(value: unknown): unknown {
  if (!isRecord(value) || typeof value.tag !== 'string') return value;
  if (value.tag === 'bytes' && typeof value.value === 'string') return new Uint8Array(Buffer.from(value.value, 'base64'));
  if (value.tag === 'array' && Array.isArray(value.value)) return value.value.map(decodeValue);
  if (value.tag === 'object' && isRecord(value.value)) {
    return Object.fromEntries(Object.entries(value.value).map(([key, item]) => [key, decodeValue(item)]));
  }
  return value;
}

function validateState(value: unknown, key?: ChasmExecutionKey): ChasmActivityState {
  if (!isRecord(value) || typeof value.namespaceId !== 'string' || typeof value.activityId !== 'string' ||
    typeof value.runId !== 'string' || typeof value.activityType !== 'string' || typeof value.taskQueue !== 'string' ||
    !isRecord(value.request) || !Number.isSafeInteger(value.attempt) || Number(value.attempt) < 1 ||
    !Number.isFinite(value.scheduledAt) || !Number.isFinite(value.currentAttemptScheduledTime) ||
    !Number.isSafeInteger(value.heartbeatCount) || Number(value.heartbeatCount) < 0 ||
    typeof value.status !== 'string' || !activityStatuses.has(value.status as ChasmActivityStatus)) {
    throw new Error('CHASM Activity state is malformed');
  }
  if ((value.firstDispatchAt !== undefined && !Number.isFinite(value.firstDispatchAt)) ||
    (value.dispatchingTaskId !== undefined && typeof value.dispatchingTaskId !== 'string') ||
    (value.dispatchedTaskId !== undefined && typeof value.dispatchedTaskId !== 'string') ||
    (value.resetRequestId !== undefined && typeof value.resetRequestId !== 'string') ||
    (value.lastCancelRequestId !== undefined && typeof value.lastCancelRequestId !== 'string') ||
    (value.lastPauseRequestId !== undefined && typeof value.lastPauseRequestId !== 'string') ||
    (value.lastTerminateRequestId !== undefined && typeof value.lastTerminateRequestId !== 'string') ||
    (value.lastUnpauseRequestId !== undefined && typeof value.lastUnpauseRequestId !== 'string') ||
    (value.resetShouldClearHeartbeat !== undefined && typeof value.resetShouldClearHeartbeat !== 'boolean') ||
    (value.resetShouldPause !== undefined && typeof value.resetShouldPause !== 'boolean') ||
    (value.resetRestoreOriginalOptions !== undefined && typeof value.resetRestoreOriginalOptions !== 'boolean') ||
    (value.resetJitterOffsetMs !== undefined && (!Number.isFinite(value.resetJitterOffsetMs) ||
      Number(value.resetJitterOffsetMs) < 0)) ||
    (value.heartbeatTimerDeadline !== undefined && !Number.isFinite(value.heartbeatTimerDeadline)) ||
    (value.completedRequestIds !== undefined && (!Array.isArray(value.completedRequestIds) ||
      value.completedRequestIds.some(requestId => typeof requestId !== 'string'))) ||
    (value.completedRequests !== undefined && (!Array.isArray(value.completedRequests) ||
      value.completedRequests.some(request => !isRecord(request) ||
        (request.type !== 'reset' && request.type !== 'update-options') || typeof request.requestId !== 'string'))) ||
    (value.originalActivityOptions !== undefined && !isRecord(value.originalActivityOptions))) {
    throw new Error('CHASM Activity state metadata is malformed');
  }
  if (key && (value.namespaceId !== key.namespaceId || value.activityId !== key.businessId || value.runId !== key.runId)) {
    throw new Error('CHASM Activity state identity does not match its execution key');
  }
  return value as unknown as ChasmActivityState;
}

function activityRequestAlreadyRecorded(state: ChasmActivityState, event: ChasmActivityEvent): boolean {
  switch (event.type) {
    case 'started':
      return Boolean(event.requestId && state.startedByRequestId === event.requestId &&
        state.workerTaskToken === event.workerTaskToken);
    case 'cancel-requested':
    case 'canceled':
      return Boolean(event.requestId && state.lastCancelRequestId === event.requestId);
    case 'pause-requested':
      return Boolean(event.requestId && state.lastPauseRequestId === event.requestId);
    case 'terminated':
      return Boolean(event.requestId && state.lastTerminateRequestId === event.requestId);
    case 'unpaused':
      return Boolean(event.requestId && state.lastUnpauseRequestId === event.requestId);
    case 'reset':
      return hasCompletedActivityRequest(state, 'reset', event.requestId);
    case 'options-updated':
      return hasCompletedActivityRequest(state, 'update-options', event.requestId);
    default:
      return false;
  }
}

export function createTemporalActivityChasmLibrary(): {
  definition: ChasmLibraryDefinition;
  setDispatchHandler(handler: ActivityDispatchHandler): void;
} {
  let dispatchHandler: ActivityDispatchHandler | undefined;

  const dispatchTask: ChasmTaskDefinition = {
    name: TEMPORAL_ACTIVITY_CHASM_DISPATCH_TASK,
    kind: 'side-effect',
    validate(context) {
      const state = context.state as ChasmActivityState;
      const data = readTaskData(context.task.data);
      return state.status === 'scheduled' && Number(data.attempt) === state.attempt &&
        data.taskId !== state.dispatchedTaskId && data.taskId === chasmActivityTaskId({
          namespaceId: state.namespaceId,
          activityId: state.activityId,
          runId: state.runId,
          attempt: state.attempt,
          generation: state.matchingTaskGeneration,
        });
    },
    async executeSideEffect(context) {
      if (!dispatchHandler) throw new Error('CHASM Activity dispatch handler has not been configured');
      await dispatchHandler(context as ChasmActivityTaskContext);
    },
  };

  const timeoutTask: ChasmTaskDefinition = {
    name: TEMPORAL_ACTIVITY_CHASM_TIMEOUT_TASK,
    kind: 'pure',
    validate(context) {
      const state = context.state as ChasmActivityState;
      const data = readTaskData(context.task.data);
      if (typeof data.kind !== 'string' || !activityTimeoutKinds.has(data.kind as ActivityTimeoutKind)) return false;
      const kind = data.kind as ActivityTimeoutKind;
      const armedDeadline = kind === 'heartbeat'
        ? state.heartbeatDeadline === undefined ? undefined : state.heartbeatTimerDeadline ?? state.heartbeatDeadline
        : timeoutDeadline(state, kind);
      return (kind === 'schedule-to-close' || Number(data.attempt) === state.attempt) &&
        armedDeadline === Number(data.deadline) &&
        !['completed', 'failed', 'canceled', 'terminated', 'timed-out'].includes(state.status) &&
        (kind === 'schedule-to-close' || kind === 'schedule-to-start' && state.status === 'scheduled' ||
          (kind === 'start-to-close' || kind === 'heartbeat') &&
            (state.status === 'started' || state.status === 'cancel-requested' ||
              state.status === 'pause-requested' || state.status === 'reset-requested'));
    },
    executePure(context) {
      const data = readTaskData(context.task.data);
      const state = context.state as ChasmActivityState;
      if (data.kind === 'heartbeat' && state.heartbeatDeadline !== undefined && state.heartbeatDeadline > context.now) {
        // Heartbeats arrived after this timer was armed: wait for the latest deadline with this one timer.
        const timer = activityTimeoutTask(state, 'heartbeat');
        return {
          state: { ...state, heartbeatTimerDeadline: state.heartbeatDeadline },
          tasks: timer ? [timer] : [],
        };
      }
      return applyTimeout(state, data.kind as ActivityTimeoutKind, context.now);
    },
  };

  return {
    definition: {
      name: TEMPORAL_ACTIVITY_CHASM_LIBRARY,
      components: [{
        name: TEMPORAL_ACTIVITY_CHASM_COMPONENT,
        initialize(input: Record<string, unknown>, context) {
          const activityId = String(input.activityId ?? '');
          const activityType = isRecord(input.activityType) ? String(input.activityType.name ?? '') : '';
          const taskQueue = isRecord(input.taskQueue) ? String(input.taskQueue.name ?? '') : '';
          const request = isRecord(input.request) ? input.request : {};
          const requestTaskQueue = isRecord(request.taskQueue) ? String(request.taskQueue.name ?? '') : taskQueue;
          if (!activityId || !activityType || !requestTaskQueue || activityId !== context.businessId) {
            throw new Error('CHASM Activity start input has invalid identity, activity type, or task queue');
          }
          const now = Number(input.now ?? context.now);
          const startDelayMs = durationMilliseconds(request.startDelay);
          const scheduleToCloseTimeoutMs = durationMilliseconds(request.scheduleToCloseTimeout);
          const scheduleToStartTimeoutMs = request.scheduleToStartTimeout === undefined
            ? scheduleToCloseTimeoutMs : durationMilliseconds(request.scheduleToStartTimeout);
          const startToCloseTimeoutMs = durationMilliseconds(request.startToCloseTimeout);
          const heartbeatTimeoutMs = durationMilliseconds(request.heartbeatTimeout);
          if (scheduleToCloseTimeoutMs <= 0 && startToCloseTimeoutMs <= 0) {
            throw new Error('CHASM Activity requires a schedule-to-close or start-to-close timeout');
          }
          const scheduledAt = now + startDelayMs;
          const state: ChasmActivityState = {
            namespaceId: context.namespaceId,
            activityId,
            runId: context.runId,
            activityType,
            taskQueue: requestTaskQueue,
            request,
            originalActivityOptions: Object.fromEntries(activityOptionFields.flatMap(field =>
              Object.hasOwn(request, field) ? [[field, request[field]]] : [])),
            completedRequests: [],
            status: 'scheduled',
            scheduledAt: now,
            currentAttemptScheduledTime: scheduledAt,
            attempt: 1,
            matchingTaskGeneration: 1,
            ...(scheduleToCloseTimeoutMs > 0
              ? { scheduleToCloseTime: scheduledAt + scheduleToCloseTimeoutMs } : {}),
            ...(scheduleToStartTimeoutMs > 0 ? { scheduleToStartTimeoutMs } : {}),
            ...(startToCloseTimeoutMs > 0 ? { startToCloseTimeoutMs } : {}),
            ...(heartbeatTimeoutMs > 0 ? { heartbeatTimeoutMs } : {}),
            startDelayMs,
            heartbeatCount: 0,
            ...(isRecord(input.startedByPrincipal) && typeof input.startedByPrincipal.type === 'string' &&
              typeof input.startedByPrincipal.nameAtWriteTime === 'string'
              ? { startedByPrincipal: input.startedByPrincipal as NonNullable<ChasmActivityState['startedByPrincipal']> }
              : {}),
          };
          return { state, tasks: scheduledTasks(state) };
        },
        transition(state: ChasmActivityState, event: ChasmActivityEvent, context) {
          return withHeartbeatTimer(state, transitionActivity(state, event, context));
        },
        refreshTasks(state: ChasmActivityState, context) {
          assertIdentity(state, context);
          return withHeartbeatTimer(state, { state, tasks: scheduledTasks(state) });
        },
        terminate(state: ChasmActivityState, request, context) {
          assertIdentity(state, context);
          const next = { ...state, status: 'terminated' as const, cancelReason: request.reason };
          return { state: next, lifecycleState: 'completed' as const };
        },
        serializeState(state: ChasmActivityState) {
          return {
            data: new TextEncoder().encode(JSON.stringify(encodeValue(state))),
            encoding: 'temporal.activity/v1',
          };
        },
        deserializeState(data, encoding, key) {
          if (encoding !== 'temporal.activity/v1') throw new Error(`Unsupported CHASM Activity state encoding ${encoding}`);
          if (!key) throw new Error('CHASM Activity deserialization requires its execution key');
          return validateState(decodeValue(JSON.parse(new TextDecoder().decode(data))), key);
        },
        visibility: {
          searchAttributeTypes: {
            ActivityId: temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
            ActivityType: temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
          },
          getSearchAttributes(state: ChasmActivityState) {
            return { ActivityId: state.activityId, ActivityType: state.activityType };
          },
        },
      }],
      tasks: [dispatchTask, timeoutTask],
    },
    setDispatchHandler(handler) {
      dispatchHandler = handler;
    },
  };
}

export interface StartChasmActivityInput {
  namespaceId: string;
  activityId: string;
  requestId: string;
  request: Record<string, unknown>;
  startedByPrincipal?: { type: string; nameAtWriteTime: string };
  now?: number;
}

export class TemporalActivityChasmCoordinator {
  private readonly archetypeId: number;

  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly engine: ChasmEngine,
    registry: import('./registry.js').ChasmRegistry,
  ) {
    const component = registry.componentByName(TEMPORAL_ACTIVITY_CHASM_ARCHETYPE);
    if (!component) throw new Error(`CHASM component ${TEMPORAL_ACTIVITY_CHASM_ARCHETYPE} is not registered`);
    this.archetypeId = component.archetypeId;
  }

  async start(input: StartChasmActivityInput): Promise<ChasmStartResult> {
    return this.engine.startExecution({
      namespaceId: input.namespaceId,
      businessId: input.activityId,
      archetype: this.archetypeId,
      requestId: input.requestId,
      input: {
        activityId: input.activityId,
        activityType: input.request.activityType,
        taskQueue: input.request.taskQueue,
        request: input.request,
        ...(input.startedByPrincipal ? { startedByPrincipal: input.startedByPrincipal } : {}),
        ...(input.now === undefined ? {} : { now: input.now }),
      },
      ...(input.now === undefined ? {} : { now: input.now }),
    });
  }

  async current(namespaceId: string, activityId: string): Promise<ChasmExecutionRecord | undefined> {
    return this.store.getCurrentChasmExecution(namespaceId, activityId, this.archetypeId);
  }

  async lookup(
    namespaceId: string,
    activityId: string,
    runId?: string,
    knownExecution?: ChasmExecutionRecord,
  ): Promise<{ execution: ChasmExecutionRecord; state: ChasmActivityState } | undefined> {
    const key = this.executionKey({
      namespaceId,
      activityId,
      runId: runId ?? (await this.current(namespaceId, activityId))?.runId ?? '',
    });
    if (!key.runId) return undefined;
    const execution = knownExecution ?? await this.store.getChasmExecution(key);
    if (!execution) return undefined;
    if (execution.namespaceId !== key.namespaceId || execution.businessId !== key.businessId ||
      execution.runId !== key.runId || execution.archetypeId !== key.archetypeId) {
      throw new TypeError('CHASM Activity execution does not match the requested identity');
    }
    try {
      return {
        execution,
        state: await this.engine.readComponentFromExecution<ChasmActivityState>(execution),
      };
    } catch (error) {
      if (knownExecution && error instanceof ChasmExecutionNotFoundError) return undefined;
      throw error;
    }
  }

  async list(namespaceId: string, pageSize: number, offset: number): Promise<ChasmExecutionListEntry[]> {
    return this.engine.listExecutions({
      namespaceId,
      archetype: this.archetypeId,
      pageSize,
      offset,
    });
  }

  async visit(
    namespaceId: string,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    await this.engine.visitExecutions({ namespaceId, archetype: this.archetypeId }, visitor);
  }

  async hasAny(namespaceId: string): Promise<boolean> {
    return this.engine.hasExecutions({ namespaceId, archetype: this.archetypeId });
  }

  async count(namespaceId: string): Promise<number> {
    return this.engine.countExecutions({ namespaceId, archetype: this.archetypeId });
  }

  executionKey(ref: Pick<ChasmActivityTaskRef, 'namespaceId' | 'activityId' | 'runId'>): ChasmExecutionKey {
    return {
      namespaceId: ref.namespaceId,
      businessId: ref.activityId,
      runId: ref.runId,
      archetypeId: this.archetypeId,
    };
  }

  async taskState(ref: ChasmActivityTaskRef): Promise<ChasmActivityState | undefined> {
    const key = this.executionKey(ref);
    if (!await this.store.getChasmExecution(key)) return undefined;
    return this.engine.readComponent<ChasmActivityState>(key);
  }

  async state(key: ChasmExecutionKey): Promise<ChasmActivityState> {
    return this.engine.readComponent<ChasmActivityState>(key);
  }

  async transition(key: ChasmExecutionKey, event: ChasmActivityEvent): Promise<ChasmExecutionRecord> {
    for (let attempt = 0; attempt < 32; attempt += 1) {
      try {
        return await this.engine.updateComponent({ key, event, now: event.now });
      } catch (error) {
        if (error instanceof ChasmConcurrentUpdateError) continue;
        if (error instanceof ChasmExecutionClosedError) {
          const committedDuplicate = await this.committedDuplicate(key, event);
          if (committedDuplicate) return committedDuplicate;
        }
        throw error;
      }
    }
    const committedDuplicate = await this.committedDuplicate(key, event);
    if (committedDuplicate) return committedDuplicate;
    throw new ChasmConcurrentUpdateError(key);
  }

  private async committedDuplicate(
    key: ChasmExecutionKey,
    event: ChasmActivityEvent,
  ): Promise<ChasmExecutionRecord | undefined> {
    const execution = await this.store.getChasmExecution(key);
    if (!execution) return undefined;
    const state = await this.engine.readComponent<ChasmActivityState>(key);
    return activityRequestAlreadyRecorded(state, event) ? execution : undefined;
  }

  async delete(key: ChasmExecutionKey, reason: string): Promise<{ accepted: boolean; scheduled: boolean }> {
    return this.engine.deleteExecution({ key, request: { reason } });
  }

  async waitForState(
    key: ChasmExecutionKey,
    predicate: (state: ChasmActivityState, execution: ChasmExecutionRecord) => boolean,
    options: { timeoutMs?: number; pollIntervalMs?: number; signal?: AbortSignal } = {},
  ): Promise<{ execution: ChasmExecutionRecord; state: ChasmActivityState } | undefined> {
    return this.engine.pollComponent(key, predicate, options);
  }
}
