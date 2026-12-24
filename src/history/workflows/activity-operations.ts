/**
 * Operator activity APIs: pause, unpause, reset and update options, for workflow activities and standalone
 * activities (including CHASM-backed ones), and the timeout tasks those changes reschedule.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: each change re-reads history and commits with the workflow's expected next event ID.
 */
import type { InternalRequestIdField } from '../../transport/internal-request-fields.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import { matchingTaskFairnessWeight } from '../../matching/matching-task-store.js';
import type {
  ActivityPauseRecord,
  ActivityExecutionPrincipalRecord,
  ActivityExecutionStateRecord,
  ChasmExecutionRecord,
  NewTask,
  WorkflowKey,
  WorkflowRecord,
} from '../../domain.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
} from '../events.js';
import { type ApiRequest, RpcError, validateIdentifierLength } from '../../transport/grpc.js';
import {
  decodeMessage,
  encodeMessage,
  historyEventType,
  isOpenWorkflow,
  required,
  timestampMilliseconds,
} from '../workflow-service-helpers.js';
import {
  activityIdFromTemporalActivityWorkflowId,
  hasCompletedActivityRequest,
  type ChasmActivityState,
} from '../../chasm/activity.js';
import {
  mergeTaskPriority,
  normalizeProtoDuration,
  RetryState,
  standaloneActivityWorkflowType,
  validateTaskPriority,
  WorkflowActivityHistoryIndex,
  workflowPriorityFromHistory,
  activityScheduledAt,
} from './workflow-service-support.js';
import type { EffectiveActivityOptions } from './activity-state.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

const activityOptionUpdateReadConcurrency = 16;
const maximumActivityJitterSeconds = 315_576_000_000;
const activityOptionDurationFields = [
  'scheduleToCloseTimeout', 'scheduleToStartTimeout', 'startToCloseTimeout', 'heartbeatTimeout', 'startDelay',
] as const;

function activityJitterMilliseconds(value: { seconds?: unknown; nanos?: number | null } | null | undefined): number {
  if (value == null) return 0;
  const seconds = Number(value.seconds ?? 0);
  const nanos = Number(value.nanos ?? 0);
  if (!Number.isSafeInteger(seconds) || Math.abs(seconds) > maximumActivityJitterSeconds ||
    !Number.isInteger(nanos) || Math.abs(nanos) >= 1_000_000_000 ||
    seconds > 0 && nanos < 0 || seconds < 0 && nanos > 0) {
    throw new RpcError(status.INVALID_ARGUMENT, 'jitter must be a valid non-negative duration');
  }
  const milliseconds = seconds * 1_000 + nanos / 1_000_000;
  if (!Number.isFinite(milliseconds) || milliseconds < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, 'jitter must be a valid non-negative duration');
  }
  return milliseconds;
}

/** The ActivityOptions fields an update may change. */
const activityOptionFields = [
  'taskQueue', 'scheduleToCloseTimeout', 'scheduleToStartTimeout', 'startToCloseTimeout',
  'heartbeatTimeout', 'retryPolicy', 'priority', 'startDelay',
] as const;

/** Every update mask path into those fields. */
const activityOptionPaths: ReadonlySet<string> = new Set([
  ...activityOptionFields,
  ...['name', 'kind', 'normalName'].map(field => `taskQueue.${field}`),
  ...['initialInterval', 'backoffCoefficient', 'maximumInterval', 'maximumAttempts', 'nonRetryableErrorTypes']
    .map(field => `retryPolicy.${field}`),
  ...['priorityKey', 'fairnessKey', 'fairnessWeight'].map(field => `priority.${field}`),
  ...[...activityOptionDurationFields, 'retryPolicy.initialInterval', 'retryPolicy.maximumInterval']
    .flatMap(field => [`${field}.seconds`, `${field}.nanos`]),
]);

/**
 * The field names an update mask path walks, as the decoded message spells them. The whole path is checked, not only
 * its first field: the callers assign and delete through it, and a name such as `constructor` would lead out of the
 * options into JavaScript's shared built-in objects.
 */
function activityOptionPathSegments(rawPath: unknown): string[] {
  const path = String(rawPath).replaceAll(/_([a-z])/g, (_, letter: string) => letter.toUpperCase());
  if (!activityOptionPaths.has(path)) {
    throw new RpcError(status.INVALID_ARGUMENT, `Unsupported activity option field ${String(rawPath)}`);
  }
  return path.split('.');
}

function normalizeActivityOptionDurations(options: Record<string, unknown>): void {
  for (const field of activityOptionDurationFields) {
    const value = options[field];
    if (value == null) continue;
    options[field] = normalizeProtoDuration(value, field);
  }
}

async function mapLimit<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T) => Promise<R>,
): Promise<R[]> {
  const results: R[] = [];
  for (let offset = 0; offset < values.length; offset += concurrency) {
    results.push(...await Promise.all(values.slice(offset, offset + concurrency).map(operation)));
  }
  return results;
}

/** Members of TemporalWorkflowService that ActivityOperations uses; see WorkflowServiceHost. */
export type ActivityOperationsHost = Pick<WorkflowServiceHost,
  | 'activityAttemptIsRunning' | 'activityAttemptIsRunningAsync' | 'activityCancelRequested'
  | 'activityChasmCoordinator' | 'activityOptionsForAsync' | 'activityPauseRequested' | 'activityRetryDelay'
  | 'activityRetryPolicyWithDefaults' | 'activityRetryStateAfter' | 'activityTimeoutTasksAsync' | 'asyncStore'
  | 'getStandaloneActivityAsync' | 'isChasmActivityClosed' | 'key' | 'latestActivityStart'
  | 'latestStandaloneActivitySchedule' | 'originalActivityOptionsFor' | 'pendingActivitiesAsync'
  | 'preferredChasmActivityExecution' | 'resolveExecutionAsync' | 'scheduledActivityExecutionState'
  | 'standaloneActivityWorkflowId'
>;

/** A pending activity reset (reset-pending request data), as resetActivityExecution and resetActivity store it. */
interface StoredActivityReset {
  identity?: string;
  keepPaused?: boolean;
  jitterMs?: number;
  wasInBackoff?: boolean;
  restoreOriginalOptions?: boolean;
  resetHeartbeat?: boolean;
  requestId?: string;
}

export interface WorkflowActivityResetPlan {
  tasks: NewTask[];
  activityExecutionStateUpdate: ActivityExecutionStateRecord;
  activityPauseUpdate?: ActivityPauseRecord;
  clearActivityHeartbeatScheduledEventId?: number;
  clearScheduledActivityOptionsScheduledEventId?: number;
  queuedActivityTaskUpdate?: {
    scheduledEventId: number;
    taskQueue: string;
    availableAt: number;
    attempt: number;
  };
}

/** Decodes stored reset data; data that does not parse is a reset without options, which uses the defaults. */
function storedActivityReset(resetData: Uint8Array): StoredActivityReset {
  try {
    // Trust boundary: this server wrote the data as JSON.stringify of a StoredActivityReset.
    const parsed: unknown = JSON.parse(Buffer.from(resetData).toString('utf8'));
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as StoredActivityReset
      : {};
  } catch {
    return {};
  }
}

function activityTaskPriority(
  priority: EffectiveActivityOptions['priority'],
  history: Uint8Array[],
): { priorityKey: number; fairnessKey: string; fairnessWeight: number } {
  const merged = mergeTaskPriority(workflowPriorityFromHistory(history), priority);
  return {
    priorityKey: Number(merged?.priorityKey ?? 0) || 3,
    fairnessKey: String(merged?.fairnessKey ?? ''),
    fairnessWeight: matchingTaskFairnessWeight(Number(merged?.fairnessWeight ?? 0) || 1),
  };
}

export class ActivityOperations {
  constructor(private readonly host: ActivityOperationsHost) {}

  async pauseActivityExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IPauseActivityExecutionRequest>): Promise<unknown> {
    const workflowId = String(request.workflowId ?? '');
    const activityId = String(request.activityId ?? '');
    if (workflowId && (!activityId || workflowId !== this.host.standaloneActivityWorkflowId(activityId))) {
      const { record } = await this.host.resolveExecutionAsync({
        namespace: request.namespace,
        execution: { workflowId, runId: String(request.runId ?? '') },
      });
      return this.pauseWorkflowActivities(record, {
        activityId: required(request.activityId, 'activityId'),
        identity: String(request.identity ?? ''),
        reason: String(request.reason ?? ''),
        requestId: String(request.requestId ?? ''),
      });
    }
    const chasmActivity = await this.host.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      const { execution, state } = chasmActivity;
      const requestId = String(request.requestId ?? '');
      const key = this.host.activityChasmCoordinator!.executionKey({
        namespaceId: execution.namespaceId, activityId: state.activityId, runId: execution.runId,
      });
      if (requestId && state.lastPauseRequestId === requestId) {
        if (state.status === 'pause-requested' && state.startedAt === undefined) {
          await this.host.activityChasmCoordinator!.transition(key, {
            type: 'pause-requested', now: Date.now(), requestId,
          });
        }
        return {};
      }
      if (this.host.isChasmActivityClosed(execution, state)) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
      }
      if (state.status === 'paused' || state.status === 'pause-requested') {
        if (requestId || state.status === 'pause-requested' && state.startedAt === undefined) {
          await this.host.activityChasmCoordinator!.transition(key, {
            type: 'pause-requested', now: Date.now(), ...(requestId ? { requestId } : {}),
          });
        }
        return {};
      }
      await this.host.activityChasmCoordinator!.transition(key, {
        type: 'pause-requested', now: Date.now(), ...(requestId ? { requestId } : {}),
      });
      return {};
    }
    const { record: resolvedRecord } = await this.host.getStandaloneActivityAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Activity execution was deleted');
      const history = await this.host.asyncStore.listHistory(key);
      if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'pause', requestId)) return {};
      if (record.status === 'paused' || this.host.activityPauseRequested(history)) {
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'pause', requestId);
        return {};
      }
      if (record.status !== 'running') throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
      const { scheduledEventId } = this.host.latestStandaloneActivitySchedule(history);
      const statusAfterPause = await this.host.activityAttemptIsRunningAsync(history, key, scheduledEventId)
        ? undefined : 'paused';
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
        'workflowExecutionPausedEventAttributes', {
          identity: request.identity ?? '',
          reason: request.reason ?? '',
          requestId,
        });
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        [event],
        [],
        statusAfterPause,
        requestId ? { requestType: 'pause', requestId } : undefined,
      );
      if (result === 'retry') continue;
      return {};
    }
    throw new RpcError(status.ABORTED, 'Activity changed while pause was being recorded');
  }

  async unpauseActivityExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IUnpauseActivityExecutionRequest>): Promise<unknown> {
    const workflowId = String(request.workflowId ?? '');
    const activityId = String(request.activityId ?? '');
    if (workflowId && (!activityId || workflowId !== this.host.standaloneActivityWorkflowId(activityId))) {
      const { record } = await this.host.resolveExecutionAsync({
        namespace: request.namespace,
        execution: { workflowId, runId: String(request.runId ?? '') },
      });
      return this.unpauseWorkflowActivities(record, {
        activityId: required(request.activityId, 'activityId'),
        identity: String(request.identity ?? ''),
        requestId: String(request.requestId ?? ''),
        jitter: request.jitter ?? undefined,
        resetAttempts: false,
        resetHeartbeat: false,
      });
    }
    const chasmActivity = await this.host.preferredChasmActivityExecution(request);
    if (chasmActivity) {
      const { execution, state } = chasmActivity;
      const requestId = String(request.requestId ?? '');
      if (requestId && state.lastUnpauseRequestId === requestId) return {};
      if (this.host.isChasmActivityClosed(execution, state)) {
        throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
      }
      const jitterMs = activityJitterMilliseconds(request.jitter);
      if (!requestId && state.status !== 'paused' && state.status !== 'pause-requested') return {};
      const now = Date.now();
      const jitterOffsetMs = jitterMs > 0 ? Math.floor(Math.random() * jitterMs) : 0;
      const key = this.host.activityChasmCoordinator!.executionKey({
        namespaceId: execution.namespaceId, activityId: state.activityId, runId: execution.runId,
      });
      await this.host.activityChasmCoordinator!.transition(key, {
        type: 'unpaused', now, jitterOffsetMs,
        ...(requestId ? { requestId } : {}),
      });
      return {};
    }
    const { record: resolvedRecord } = await this.host.getStandaloneActivityAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Activity execution was deleted');
      const history = await this.host.asyncStore.listHistory(key);
      if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'unpause', requestId)) return {};
      const jitterMs = activityJitterMilliseconds(request.jitter);
      if (!isOpenWorkflow(record.status)) throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
      const { scheduledEventId } = this.host.latestStandaloneActivitySchedule(history);
      const paused = record.status === 'paused' || this.host.activityPauseRequested(history);
      const attemptRunning = await this.host.activityAttemptIsRunningAsync(history, key, scheduledEventId);
      const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
      const needsEvent = paused || jitterMs > 0;
      const events = needsEvent ? [historyEvent(record.nextEventId,
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED, 'workflowExecutionUnpausedEventAttributes', {
          identity: request.identity ?? '',
          reason: request.reason ?? '',
          requestId,
        })] : [];
      let mutation: {
        activityExecutionStateUpdate?: ActivityExecutionStateRecord;
        queuedActivityTaskUpdate?: { scheduledEventId: number; availableAt: number };
      } | undefined;
      if (jitterMs > 0 && scheduledEventId && !attemptRunning) {
        const availableAt = Date.now() + Math.floor(Math.random() * jitterMs);
        mutation = {
          queuedActivityTaskUpdate: { scheduledEventId, availableAt },
          ...(executionState?.state === 'scheduled' ? {
            activityExecutionStateUpdate: {
              ...executionState,
              currentAttemptScheduledTime: availableAt,
              nextAttemptScheduleTime: availableAt,
            },
          } : {}),
        };
      }
      if (!needsEvent && !requestId) return {};
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        events,
        [],
        needsEvent ? 'running' : undefined,
        requestId ? { requestType: 'unpause', requestId } : undefined,
        undefined,
        mutation,
      );
      if (result === 'retry') continue;
      return {};
    }
    throw new RpcError(status.ABORTED, 'Activity changed while unpause was being recorded');
  }

  async pauseActivity(request: ApiRequest<Temporal.api.workflowservice.v1.IPauseActivityRequest>): Promise<unknown> {
    const { record } = await this.host.resolveExecutionAsync({ namespace: request.namespace, execution: request.execution });
    return this.pauseWorkflowActivities(record, {
      ...(request.id !== undefined ? { activityId: String(request.id) } : {}),
      ...(request.type !== undefined ? { activityType: String(request.type) } : {}),
      identity: String(request.identity ?? ''),
      reason: String(request.reason ?? ''),
      requestId: String(request.requestId ?? ''),
    });
  }

  async unpauseActivity(request: ApiRequest<Temporal.api.workflowservice.v1.IUnpauseActivityRequest> & InternalRequestIdField): Promise<unknown> {
    const { record } = await this.host.resolveExecutionAsync({ namespace: request.namespace, execution: request.execution });
    return this.unpauseWorkflowActivities(record, {
      ...(request.id !== undefined ? { activityId: String(request.id) } : {}),
      ...(request.type !== undefined ? { activityType: String(request.type) } : {}),
      all: Boolean(request.unpauseAll),
      identity: String(request.identity ?? ''),
      requestId: String(request.requestId ?? ''),
      jitter: request.jitter ?? undefined,
      resetAttempts: Boolean(request.resetAttempts),
      resetHeartbeat: Boolean(request.resetHeartbeat),
    });
  }

  private async pauseWorkflowActivities(record: WorkflowRecord, request: {
    activityId?: string;
    activityType?: string;
    identity: string;
    reason: string;
    requestId: string;
  }): Promise<unknown> {
    const key = this.host.key(record);
    if (request.requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'pause', request.requestId)) return {};
    const history = await this.host.asyncStore.listHistory(key);
    if (!isOpenWorkflow(record.status)) {
      if (request.requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, request, 'pause-activity', request.requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'pause', request.requestId);
        return {};
      }
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is closed');
    }
    const targets = await this.selectPendingActivities(record, history, request);
    if (!targets.length) {
      if (request.requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, request, 'pause-activity', request.requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'pause', request.requestId);
        return {};
      }
      throw new RpcError(status.NOT_FOUND, 'No pending activity matched the pause request');
    }
    const now = Date.now();
    for (const target of targets) {
      const targetRequestId = request.requestId
        ? JSON.stringify([request.requestId, target.scheduledEventId])
        : undefined;
      if (targetRequestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'pause-activity', targetRequestId)) {
        continue;
      }
      if ((await this.host.asyncStore.getActivityPause(key, target.scheduledEventId))?.paused) {
        if (targetRequestId) {
          await this.host.asyncStore.recordActivityExecutionRequest(key, 'pause-activity', targetRequestId);
        }
        continue;
      }
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        [],
        [],
        undefined,
        targetRequestId ? { requestType: 'pause-activity', requestId: targetRequestId } : undefined,
        undefined,
        {
          activityPauseUpdate: {
            ...key,
            scheduledEventId: target.scheduledEventId,
            paused: true,
            resetAttempts: false,
            pausedAt: now,
            identity: request.identity,
            reason: request.reason,
            updatedAt: now,
          },
        },
      );
      if (result === 'retry') {
        throw new RpcError(status.ABORTED, 'Activity changed while pause was being recorded');
      }
    }
    if (request.requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'pause', request.requestId);
    return {};
  }

  private async unpauseWorkflowActivities(record: WorkflowRecord, request: {
    activityId?: string;
    activityType?: string;
    all?: boolean;
    identity: string;
    requestId: string;
    jitter?: { seconds?: unknown; nanos?: number | null } | undefined;
    resetAttempts: boolean;
    resetHeartbeat: boolean;
  }): Promise<unknown> {
    const key = this.host.key(record);
    if (request.requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'unpause', request.requestId)) return {};
    const history = await this.host.asyncStore.listHistory(key);
    if (!isOpenWorkflow(record.status)) {
      if (request.requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, request, 'unpause-activity', request.requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'unpause', request.requestId);
        return {};
      }
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is closed');
    }
    const targets = await this.selectPendingActivities(record, history, request);
    if (!targets.length && !request.all) {
      if (request.requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, request, 'unpause-activity', request.requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'unpause', request.requestId);
        return {};
      }
      throw new RpcError(status.NOT_FOUND, 'No pending activity matched the unpause request');
    }
    const now = Date.now();
    const jitterMs = activityJitterMilliseconds(request.jitter);
    for (const target of targets) {
      const targetRequestId = request.requestId
        ? JSON.stringify([request.requestId, target.scheduledEventId])
        : undefined;
      if (targetRequestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'unpause-activity', targetRequestId)) {
        continue;
      }
      const current = await this.host.asyncStore.getActivityPause(key, target.scheduledEventId);
      const wasPaused = Boolean(current?.paused);
      const executionState = await this.host.asyncStore.getActivityExecutionState(key, target.scheduledEventId);
      const attemptRunning = executionState
        ? executionState.state === 'started'
        : await this.host.activityAttemptIsRunningAsync(history, key, target.scheduledEventId);
      const activityPauseUpdate = wasPaused || request.resetAttempts ? {
        ...key,
        scheduledEventId: target.scheduledEventId,
        paused: false,
        resetAttempts: request.resetAttempts || Boolean(current?.resetAttempts),
        pausedAt: current?.pausedAt ?? 0,
        identity: request.identity,
        reason: '',
        updatedAt: now,
      } : undefined;
      const nextScheduleTime = now + (jitterMs > 0 ? Math.floor(Math.random() * jitterMs) : 0);
      const updateQueuedTask = !attemptRunning && (wasPaused || request.resetAttempts || jitterMs > 0);
      const queuedActivityTaskUpdate = updateQueuedTask ? {
        scheduledEventId: target.scheduledEventId,
        availableAt: nextScheduleTime,
        ...(request.resetAttempts ? { attempt: 0 } : {}),
      } : undefined;
      const activityExecutionStateUpdate = updateQueuedTask && executionState?.state === 'scheduled'
        ? request.resetAttempts
          ? this.host.scheduledActivityExecutionState(record, target.scheduledEventId, 1, nextScheduleTime, executionState)
          : { ...executionState, currentAttemptScheduledTime: nextScheduleTime, nextAttemptScheduleTime: nextScheduleTime }
        : undefined;
      const replaceTimeouts = wasPaused || request.resetAttempts || (jitterMs > 0 && !attemptRunning);
      let timeoutTasks: NewTask[] = [];
      if (replaceTimeouts) {
        const timeoutNow = attemptRunning ? now : nextScheduleTime;
        timeoutTasks = await this.host.activityTimeoutTasksAsync(
          record, history, target.scheduledEventId, target.scheduled, timeoutNow,
          { pause: activityPauseUpdate ?? current, executionState: activityExecutionStateUpdate ?? executionState },
        );
      }
      const mutation = {
        ...(activityPauseUpdate ? { activityPauseUpdate } : {}),
        ...(queuedActivityTaskUpdate ? { queuedActivityTaskUpdate } : {}),
        ...(activityExecutionStateUpdate ? { activityExecutionStateUpdate } : {}),
        ...(request.resetHeartbeat ? { clearActivityHeartbeatScheduledEventId: target.scheduledEventId } : {}),
        ...(replaceTimeouts ? { replaceActivityTimeoutsForScheduledEventId: target.scheduledEventId } : {}),
      };
      if (!Object.keys(mutation).length) {
        if (targetRequestId) {
          await this.host.asyncStore.recordActivityExecutionRequest(key, 'unpause-activity', targetRequestId);
        }
        continue;
      }
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        [],
        timeoutTasks,
        undefined,
        targetRequestId ? { requestType: 'unpause-activity', requestId: targetRequestId } : undefined,
        undefined,
        mutation,
      );
      if (result === 'retry') throw new RpcError(status.ABORTED, 'Activity changed while unpause was being recorded');
    }
    if (request.requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'unpause', request.requestId);
    return {};
  }

  private async selectPendingActivities(
    record: WorkflowRecord,
    history: Uint8Array[],
    selector: { activityId?: string; activityType?: string; all?: boolean },
  ): Promise<Array<{ scheduledEventId: number; scheduled: Temporal.api.history.v1.IActivityTaskScheduledEventAttributes }>> {
    const hasId = Boolean(selector.activityId);
    const hasType = Boolean(selector.activityType);
    if (Number(hasId) + Number(hasType) + Number(Boolean(selector.all)) !== 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Provide exactly one activity ID, activity type, or matchAll');
    }
    return (await this.host.pendingActivitiesAsync(history, this.host.key(record))).flatMap(activity => {
      const scheduledEventId = Number(activity.scheduledEventId ?? 0);
      const event = history.find(data => historyEventId(data) === scheduledEventId);
      const scheduled = event ? eventAttributes(event, 'activityTaskScheduledEventAttributes') : undefined;
      if (!scheduled) return [];
      const typeName = String((activity.activityType as Record<string, unknown> | undefined)?.name ?? '');
      if (selector.activityId && activity.activityId !== selector.activityId) return [];
      if (selector.activityType && typeName !== selector.activityType) return [];
      return [{ scheduledEventId, scheduled }];
    });
  }

  private async hasPreviouslyAppliedActivityTarget(
    key: WorkflowKey,
    history: Uint8Array[],
    selector: { activityId?: string; activityType?: string; all?: boolean },
    requestType: 'pause-activity' | 'unpause-activity' | 'reset-target' | 'update-options-activity',
    requestId: string,
  ): Promise<boolean> {
    const targetRequestIds: string[] = [];
    for (const data of history) {
      if (historyEventType(data) !== EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) continue;
      const scheduledEventId = historyEventId(data);
      const scheduled = eventAttributes(data, 'activityTaskScheduledEventAttributes');
      if (!scheduled) continue;
      if (selector.activityId && String(scheduled.activityId ?? '') !== selector.activityId) continue;
      const typeName = String((scheduled.activityType as Record<string, unknown> | undefined)?.name ?? '');
      if (selector.activityType && typeName !== selector.activityType) continue;
      targetRequestIds.push(JSON.stringify([requestId, scheduledEventId]));
    }
    for (let offset = 0; offset < targetRequestIds.length; offset += activityOptionUpdateReadConcurrency) {
      const found = await Promise.all(targetRequestIds.slice(offset, offset + activityOptionUpdateReadConcurrency).map(
        targetRequestId => this.host.asyncStore.hasActivityExecutionRequest(key, requestType, targetRequestId),
      ));
      if (found.some(Boolean)) return true;
    }
    return false;
  }

  async resetActivityExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IResetActivityExecutionRequest>): Promise<unknown> {
    const workflowId = String(request.workflowId ?? '');
    const activityId = String(request.activityId ?? '') || activityIdFromTemporalActivityWorkflowId(workflowId) || '';
    if (this.host.activityChasmCoordinator && activityId &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const native = await this.host.preferredChasmActivityExecution({ ...request, activityId });
      if (native) return this.resetChasmActivityExecution(request, native);
    }
    if (workflowId) {
      return this.resetActivity({
        namespace: request.namespace,
        execution: { workflowId, runId: String(request.runId ?? '') },
        id: request.activityId,
        identity: request.identity,
        requestId: request.requestId,
        resetHeartbeat: request.resetHeartbeat,
        keepPaused: request.keepPaused,
        jitter: request.jitter,
        restoreOriginalOptions: request.restoreOriginalOptions,
      });
    }
    const { record, history } = await this.host.getStandaloneActivityAsync(request);
    const key = this.host.key(record);
    const requestId = String(request.requestId ?? '');
    if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'reset', requestId)) return {};
    const jitterMs = activityJitterMilliseconds(request.jitter);
    const { scheduledEventId, scheduled } = this.host.latestStandaloneActivitySchedule(history);
    if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution has no scheduled event to reset');
    if (record.status === 'completed') throw new RpcError(status.FAILED_PRECONDITION, 'A completed activity execution cannot be reset');
    if (this.host.activityCancelRequested(history, scheduledEventId)) {
      throw new RpcError(status.FAILED_PRECONDITION, 'An activity execution with a pending cancellation cannot be reset');
    }
    const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
    const latestStarted = executionState ? undefined : this.host.latestActivityStart(history, scheduledEventId);
    const attempt = executionState?.attempt ?? (latestStarted
      ? Number(eventAttributes(latestStarted, 'activityTaskStartedEventAttributes')?.attempt ?? 1)
      : 1);
    const attemptRunning = await this.host.activityAttemptIsRunningAsync(history, key, scheduledEventId);
    const inBackoff = executionState
      ? executionState.state === 'scheduled' && Boolean(executionState.lastFailure)
      : !attemptRunning && this.host.activityRetryStateAfter(history, scheduledEventId, scheduledEventId) === RetryState.RETRY_STATE_IN_PROGRESS;
    const resetData = Buffer.from(JSON.stringify({
      identity: request.identity ?? '',
      keepPaused: Boolean(request.keepPaused),
      jitterMs,
      wasInBackoff: inBackoff,
      restoreOriginalOptions: Boolean(request.restoreOriginalOptions),
      resetHeartbeat: Boolean(request.resetHeartbeat),
      requestId,
    }));
    if (attemptRunning) {
      if (attempt <= 1) {
        if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'reset', requestId);
        return {};
      }
      await this.recordPendingActivityResetsAsync(record, [{
        requestType: 'reset-pending',
        requestId: String(scheduledEventId),
        requestData: resetData,
      }], requestId);
      return {};
    }
    if (record.status === 'running' && !inBackoff && attempt <= 1 && !this.host.activityPauseRequested(history)) {
      if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'reset', requestId);
      return {};
    }
    await this.applyStandaloneActivityResetAsync(record, history, scheduledEventId, resetData, [],
      requestId ? { requestType: 'reset', requestId } : undefined);
    return {};
  }

  private async resetChasmActivityExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IResetActivityExecutionRequest>,
    activity: { execution: ChasmExecutionRecord; state: ChasmActivityState },
  ): Promise<Record<string, never>> {
    const { execution, state } = activity;
    const requestId = String(request.requestId ?? '');
    if (hasCompletedActivityRequest(state, 'reset', requestId)) return {};
    if (this.host.isChasmActivityClosed(execution, state)) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
    }
    if (state.status === 'cancel-requested' || state.status === 'reset-requested') {
      throw new RpcError(status.FAILED_PRECONDITION, `Activity execution cannot be reset from ${state.status}`);
    }
    const jitterMs = activityJitterMilliseconds(request.jitter);
    const jitterOffsetMs = jitterMs > 0 && (state.attempt > 1 || state.lastFailure !== undefined) &&
      !(request.keepPaused && state.status === 'paused') ? Math.floor(Math.random() * jitterMs) : 0;
    const key = this.host.activityChasmCoordinator!.executionKey({
      namespaceId: execution.namespaceId,
      activityId: state.activityId,
      runId: execution.runId,
    });
    await this.host.activityChasmCoordinator!.transition(key, {
      type: 'reset',
      now: Date.now(),
      ...(requestId ? { requestId } : {}),
      resetHeartbeat: Boolean(request.resetHeartbeat),
      keepPaused: Boolean(request.keepPaused),
      restoreOriginalOptions: Boolean(request.restoreOriginalOptions),
      jitterOffsetMs,
    });
    return {};
  }

  private async recordPendingActivityResetsAsync(
    record: WorkflowRecord,
    updates: Array<{ requestType: string; requestId: string; requestData: Uint8Array }>,
    requestId: string,
  ): Promise<void> {
    if (updates.length === 0 && !requestId) return;
    const result = await this.host.asyncStore.appendSignalHistory(
      this.host.key(record), record.nextEventId, [], [], undefined,
      requestId ? { requestType: 'reset', requestId } : undefined,
      undefined,
      { activityExecutionRequestDataUpdates: updates },
    );
    if (result === 'retry') {
      throw new RpcError(status.ABORTED, 'Activity changed while reset was being recorded');
    }
  }

  clearPendingActivityResetMutation(scheduledEventId: number) {
    return {
      clearActivityExecutionRequestData: {
        requestType: 'reset-pending',
        requestId: String(scheduledEventId),
      },
    };
  }

  async applyStandaloneActivityResetAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    oldScheduledEventId: number,
    resetData: Uint8Array,
    precedingEvents: Uint8Array[] = [],
    requestDeduplication?: { requestType: string; requestId: string },
    lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null,
  ): Promise<void> {
    const reset = storedActivityReset(resetData);
    const key = this.host.key(record);
    const previousExecutionState = await this.host.asyncStore.getActivityExecutionState(key, oldScheduledEventId);
    const oldScheduleEvent = history.find(data => historyEventId(data) === oldScheduledEventId);
    const scheduled = oldScheduleEvent ? eventAttributes(oldScheduleEvent, 'activityTaskScheduledEventAttributes') : undefined;
    if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution has no scheduled event to reset');
    const originalOptions = reset.restoreOriginalOptions
      ? this.host.originalActivityOptionsFor(record, scheduled, history) : undefined;
    const options = originalOptions
      ? { ...originalOptions, retryPolicy: this.host.activityRetryPolicyWithDefaults(originalOptions.retryPolicy) }
      : await this.host.activityOptionsForAsync(record, oldScheduledEventId, scheduled, history);
    const now = Date.now();
    const newScheduledEventId = record.nextEventId + precedingEvents.length;
    const newScheduledEvent = historyEvent(newScheduledEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      'activityTaskScheduledEventAttributes', { ...scheduled, workflowTaskCompletedEventId: 0 }, now);
    const events = [...precedingEvents, newScheduledEvent];
    const jitterMs = reset.wasInBackoff ? Number(reset.jitterMs ?? 0) : 0;
    const availableAt = now + (jitterMs > 0 ? Math.floor(Math.random() * jitterMs) : 0);
    const taskQueue = options.taskQueue?.name ?? scheduled.taskQueue?.name ?? record.taskQueue;
    const tasks: NewTask[] = [{
      ...key, kind: 'activity', taskQueue, scheduledEventId: newScheduledEventId, availableAt,
    }];
    const scheduleToCloseMs = durationMilliseconds(options.scheduleToCloseTimeout);
    const scheduleToStartMs = durationMilliseconds(options.scheduleToStartTimeout);
    if (scheduleToCloseMs > 0) tasks.push({
      ...key, kind: 'timeout', taskQueue: '', scheduledEventId: newScheduledEventId,
      timeoutType: 'activity-schedule-to-close', availableAt: Math.max(now,
        record.startTime + durationMilliseconds(options.startDelay) + scheduleToCloseMs),
    });
    if (scheduleToStartMs > 0) tasks.push({
      ...key, kind: 'timeout', taskQueue: '', scheduledEventId: newScheduledEventId,
      triggerEventId: newScheduledEventId,
      timeoutType: 'activity-schedule-to-start', availableAt: availableAt + scheduleToStartMs,
      attempt: 0, triggerAttempt: 0,
    });
    const result = await this.host.asyncStore.reopenWorkflow(key, events, tasks,
      record.status === 'paused' && reset.keepPaused ? 'paused' : 'running', {
        expectedNextEventId: record.nextEventId,
        ...(requestDeduplication ? { requestDeduplication } : {}),
        activityExecutionStateClearScheduledEventId: oldScheduledEventId,
        activityExecutionStateUpdate: this.host.scheduledActivityExecutionState(
          record, newScheduledEventId, 1, availableAt, previousExecutionState, lastWorkerPrincipal,
        ),
        activityHeartbeatCopy: {
          fromScheduledEventId: oldScheduledEventId,
          toScheduledEventId: newScheduledEventId,
          preserve: !reset.resetHeartbeat,
        },
        clearActivityExecutionOptions: Boolean(reset.restoreOriginalOptions),
        clearActivityExecutionRequestData: {
          requestType: 'reset-pending',
          requestId: String(oldScheduledEventId),
        },
      });
    if (result === 'retry') {
      throw new RpcError(status.ABORTED, 'Activity changed while reset was being recorded');
    }
  }

  async updateActivityExecutionOptions(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityExecutionOptionsRequest>): Promise<unknown> {
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const result = await this.updateActivityExecutionOptionsAttempt(request);
      if (result !== 'retry') return result;
    }
    throw new RpcError(status.ABORTED, 'Activity options changed repeatedly while being updated');
  }

  private async updateActivityExecutionOptionsAttempt(
    request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityExecutionOptionsRequest>,
  ): Promise<unknown> {
    const workflowId = String(request.workflowId ?? '');
    const activityId = String(request.activityId ?? '') ||
      activityIdFromTemporalActivityWorkflowId(workflowId) || '';
    if (this.host.activityChasmCoordinator && activityId &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const native = await this.host.preferredChasmActivityExecution({ ...request, activityId });
      if (native) return this.updateChasmActivityExecutionOptions(request, native);
    }
    if (workflowId) {
      return this.updateActivityOptions({
        namespace: request.namespace,
        execution: { workflowId, runId: String(request.runId ?? '') },
        id: request.activityId,
        identity: request.identity,
        requestId: request.requestId,
        activityOptions: request.activityOptions,
        updateMask: request.updateMask,
        restoreOriginal: request.restoreOriginal,
      });
    }
    const { record, history } = await this.host.getStandaloneActivityAsync(request);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const key = this.host.key(record);
    const requestId = String(request.requestId ?? '');
    if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'update-options', requestId)) return {};
    if (!isOpenWorkflow(record.status)) throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
    const { scheduledEventId, scheduled } = this.host.latestStandaloneActivitySchedule(history);
    if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution has no scheduled event');
    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
    const supplied = request.activityOptions as Record<string, any> | undefined;
    const paths = (request.updateMask?.paths as string[] | undefined) ?? (supplied ? Object.keys(supplied) : []);
    const changedFields = new Set<string>();
    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
    let updatedOptions: Record<string, any> | undefined;
    const restoreOriginal = Boolean(request.restoreOriginal);
    const previousData = await this.host.asyncStore.getActivityExecutionOptions(key);
    if (request.restoreOriginal) {
      if (supplied && Object.keys(supplied).length || request.updateMask?.paths?.length) {
        throw new RpcError(status.INVALID_ARGUMENT, 'restoreOriginal cannot be combined with activityOptions or updateMask');
      }
      for (const field of activityOptionFields) changedFields.add(field);
    } else {
      if (!supplied || !paths.length) throw new RpcError(status.INVALID_ARGUMENT, 'activityOptions or updateMask.paths is required');
      // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
      const next = previousData ? decodeMessage<Record<string, any>>(temporal.api.activity.v1.ActivityOptions, previousData) : {};
      for (const rawPath of paths) {
        const segments = activityOptionPathSegments(rawPath);
        const path = segments.join('.');
        changedFields.add(segments[0]!);
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
        let target: Record<string, any> = next;
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
        let source: Record<string, any> = supplied;
        for (const segment of segments.slice(0, -1)) {
          if (source[segment] === undefined) throw new RpcError(status.INVALID_ARGUMENT, `activityOptions.${path} is required by updateMask`);
          target[segment] ??= {};
          target = target[segment];
          source = source[segment];
        }
        const leaf = segments.at(-1)!;
        if (source[leaf] === undefined) throw new RpcError(status.INVALID_ARGUMENT, `activityOptions.${path} is required by updateMask`);
        target[leaf] = source[leaf];
      }
      updatedOptions = next;
    }
    const [originalOptions, currentOptions] = await Promise.all([
      Promise.resolve(this.host.originalActivityOptionsFor(record, scheduled, history)),
      this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history),
    ]);
    const effective = {
      ...(restoreOriginal ? originalOptions : currentOptions),
      ...(updatedOptions ?? {}),
    };
    normalizeActivityOptionDurations(effective as unknown as Record<string, unknown>);
    if (updatedOptions) {
      for (const field of activityOptionDurationFields) {
        if (Object.hasOwn(updatedOptions, field) && effective[field] != null) {
          updatedOptions[field] = effective[field];
        }
      }
    }
    if (changedFields.has('startDelay') &&
      durationMilliseconds(effective.startDelay) !== durationMilliseconds(currentOptions.startDelay)) {
      const [executionState, activityTaskState] = await Promise.all([
        this.host.asyncStore.getActivityExecutionState(key, scheduledEventId),
        this.host.asyncStore.getTaskState(key, scheduledEventId, 'activity'),
      ]);
      const latestStarted = activityHistoryIndex.latestActivityStart(scheduledEventId);
      const taskWasDispatched = Boolean(activityTaskState &&
        (activityTaskState.state !== 'queued' || activityTaskState.availableAt <= Date.now()));
      if (taskWasDispatched || latestStarted || executionState?.state === 'started' ||
        (executionState?.attempt ?? 1) > 1) {
        throw new RpcError(status.FAILED_PRECONDITION,
          'startDelay cannot be changed after the first Activity Task has been dispatched');
      }
    }
    if (changedFields.has('retryPolicy')) {
      effective.retryPolicy = this.host.activityRetryPolicyWithDefaults(effective.retryPolicy);
      if (updatedOptions) updatedOptions.retryPolicy = effective.retryPolicy;
    }
    if (changedFields.has('priority')) validateTaskPriority(effective.priority, 'activityOptions.priority');
    if (durationMilliseconds(effective.scheduleToCloseTimeout) <= 0 && durationMilliseconds(effective.startToCloseTimeout) <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'scheduleToCloseTimeout or startToCloseTimeout must remain set');
    }
    const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
    const latestStarted = executionState ? undefined : activityHistoryIndex.latestActivityStart(scheduledEventId);
    const activityRunning = executionState
      ? executionState.state === 'started'
      : activityHistoryIndex.isAttemptRunning(scheduledEventId);
    const retryEvent = activityHistoryIndex.latestActivityFailureOrTimeout(scheduledEventId);
    const retryPending = executionState
      ? executionState.state === 'scheduled' && Boolean(executionState.lastFailure)
      : !activityRunning && retryEvent !== undefined &&
        Number(eventAttributes(retryEvent, historyEventType(retryEvent) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
          ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes')?.retryState ?? 0) === RetryState.RETRY_STATE_IN_PROGRESS;
    const retryAttributes = retryEvent ? eventAttributes(retryEvent,
      historyEventType(retryEvent) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
        ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes') : undefined;
    let queuedAttemptAvailableAt: number | undefined;
    if (!activityRunning && retryPending && executionState) {
      queuedAttemptAvailableAt = executionState.nextAttemptScheduleTime;
    } else if (!activityRunning && retryPending && retryEvent) {
      const queuedAttemptNumber = activityHistoryIndex.activityStartCountBefore(
        scheduledEventId, historyEventId(retryEvent),
      ) + 1;
      queuedAttemptAvailableAt = timestampMilliseconds(decodeHistoryEvent(retryEvent).eventTime) +
        this.host.activityRetryDelay(effective.retryPolicy, queuedAttemptNumber - 1, retryAttributes?.failure);
    } else if (!activityRunning && !retryPending && !latestStarted && changedFields.has('startDelay')) {
      queuedAttemptAvailableAt = record.startTime + durationMilliseconds(effective.startDelay);
    }
    const queuedActivityTaskUpdate = changedFields.has('taskQueue') || queuedAttemptAvailableAt !== undefined ||
      changedFields.has('priority')
      ? {
        scheduledEventId,
        ...(queuedAttemptAvailableAt === undefined ? {} : { availableAt: queuedAttemptAvailableAt }),
        ...(changedFields.has('taskQueue') ? {
          taskQueue: effective.taskQueue?.name ?? scheduled.taskQueue?.name ?? record.taskQueue,
        } : {}),
        ...(changedFields.has('priority') ? {
          refreshPriority: true,
          priority: activityTaskPriority(effective.priority, history),
        } : {}),
      }
      : undefined;
    const activityExecutionStateUpdate = executionState?.state === 'scheduled' && queuedAttemptAvailableAt !== undefined
      ? {
        ...executionState,
        currentAttemptScheduledTime: queuedAttemptAvailableAt,
        nextAttemptScheduleTime: queuedAttemptAvailableAt,
      }
      : undefined;
    const refreshTimeouts = [
      'scheduleToCloseTimeout', 'scheduleToStartTimeout', 'startToCloseTimeout', 'heartbeatTimeout', 'startDelay', 'retryPolicy',
    ].some(field => changedFields.has(field));
    const pause = refreshTimeouts ? await this.host.asyncStore.getActivityPause(key, scheduledEventId) : undefined;
    const newTimeouts: NewTask[] = refreshTimeouts
      ? await this.host.activityTimeoutTasksAsync(
        record,
        history,
        scheduledEventId,
        scheduled,
        Date.now(),
        {
          pause,
          executionState: activityExecutionStateUpdate ?? executionState,
          scheduleToStartBaseAt: queuedAttemptAvailableAt ?? record.startTime + durationMilliseconds(effective.startDelay),
        },
        effective,
      )
      : [];
    // As in Temporal, new options (the retry policy included) update only the pending activity; no
    // history event is written.
    const result = await this.host.asyncStore.appendSignalHistory(
      key,
      record.nextEventId,
      [],
      newTimeouts,
      undefined,
      requestId ? { requestType: 'update-options', requestId } : undefined,
      undefined,
      {
        expectedStateTransitionCount: record.stateTransitionCount ?? 0,
        expectedActivityExecutionOptionsData: previousData ?? null,
        activityExecutionOptionsUpdate: restoreOriginal
          ? null : encodeMessage(temporal.api.activity.v1.ActivityOptions, updatedOptions!),
        ...(queuedActivityTaskUpdate ? { queuedActivityTaskUpdate } : {}),
        ...(activityExecutionStateUpdate ? { activityExecutionStateUpdate } : {}),
        ...(refreshTimeouts ? { replaceActivityTimeoutsForScheduledEventId: scheduledEventId } : {}),
      },
    );
    if (result === 'retry') return 'retry';
    return {};
  }

  private async updateChasmActivityExecutionOptions(
    request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityExecutionOptionsRequest>,
    activity: { execution: ChasmExecutionRecord; state: ChasmActivityState },
  ): Promise<Record<string, never>> {
    const { execution, state } = activity;
    const requestId = String(request.requestId ?? '');
    if (hasCompletedActivityRequest(state, 'update-options', requestId)) return {};
    if (this.host.isChasmActivityClosed(execution, state)) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Activity execution is closed');
    }

    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
    const supplied = request.activityOptions as Record<string, any> | undefined;
    const paths = (request.updateMask?.paths as string[] | undefined) ?? (supplied ? Object.keys(supplied) : []);
    const restoreOriginal = Boolean(request.restoreOriginal);
    if (restoreOriginal && (Object.keys(supplied ?? {}).length || request.updateMask?.paths?.length)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'restoreOriginal cannot be combined with activityOptions or updateMask');
    }
    if (!restoreOriginal && (!supplied || !paths.length)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'activityOptions or updateMask.paths is required');
    }

    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
    const nextRequest: Record<string, any> = { ...state.request };
    const changedFields = new Set<string>();
    if (restoreOriginal) {
      const original = state.originalActivityOptions ?? state.request;
      for (const field of activityOptionFields) {
        if (Object.hasOwn(original, field)) nextRequest[field] = original[field];
        else delete nextRequest[field];
        changedFields.add(field);
      }
    } else {
      for (const rawPath of paths) {
        const segments = activityOptionPathSegments(rawPath);
        const path = segments.join('.');
        changedFields.add(segments[0]!);
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
        let target: Record<string, any> = nextRequest;
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
        let source: Record<string, any> | undefined = supplied;
        for (const segment of segments.slice(0, -1)) {
          if (!source || !Object.hasOwn(source, segment)) {
            throw new RpcError(status.INVALID_ARGUMENT, `activityOptions.${path} is required by updateMask`);
          }
          const existing = target[segment];
          target[segment] = existing && typeof existing === 'object' && !Array.isArray(existing)
            ? { ...existing } : {};
          target = target[segment];
          // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
          source = source[segment] as Record<string, any> | undefined;
        }
        const leaf = segments.at(-1)!;
        if (!source || !Object.hasOwn(source, leaf) || source[leaf] === undefined) {
          throw new RpcError(status.INVALID_ARGUMENT, `activityOptions.${path} is required by updateMask`);
        }
        target[leaf] = source[leaf];
      }
    }

    normalizeActivityOptionDurations(nextRequest);
    if (changedFields.has('retryPolicy')) {
      nextRequest.retryPolicy = this.host.activityRetryPolicyWithDefaults(nextRequest.retryPolicy);
    }
    if (changedFields.has('startDelay') && state.firstDispatchAt !== undefined &&
      durationMilliseconds(nextRequest.startDelay) !== state.startDelayMs) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'startDelay cannot be changed after the first Activity Task has been dispatched');
    }
    if (changedFields.has('priority')) validateTaskPriority(nextRequest.priority, 'activityOptions.priority');
    if (changedFields.has('taskQueue')) {
      const taskQueueName = required(nextRequest.taskQueue?.name, 'activityOptions.taskQueue.name');
      validateIdentifierLength(taskQueueName, 'TaskQueue', 'taskQueue');
    }
    if (durationMilliseconds(nextRequest.scheduleToCloseTimeout) <= 0 &&
      durationMilliseconds(nextRequest.startToCloseTimeout) <= 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'scheduleToCloseTimeout or startToCloseTimeout must remain set');
    }

    const key = this.host.activityChasmCoordinator!.executionKey({
      namespaceId: execution.namespaceId,
      activityId: state.activityId,
      runId: execution.runId,
    });
    await this.host.activityChasmCoordinator!.transition(key, {
      type: 'options-updated',
      now: Date.now(),
      request: nextRequest,
      ...(requestId ? { requestId } : {}),
    });
    return {};
  }

  async updateActivityOptions(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityOptionsRequest> & InternalRequestIdField): Promise<unknown> {
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const result = await this.updateActivityOptionsAttempt(request);
      if (result !== 'retry') return result;
    }
    throw new RpcError(status.ABORTED, 'Activity options changed repeatedly while being updated');
  }

  private async updateActivityOptionsAttempt(
    request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateActivityOptionsRequest> & InternalRequestIdField,
  ): Promise<unknown> {
    const { record } = await this.host.resolveExecutionAsync({ namespace: request.namespace, execution: request.execution });
    const key = this.host.key(record);
    const requestId = String(request.requestId ?? '');
    if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'update-options', requestId)) return {};
    const history = await this.host.asyncStore.listHistory(key);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const selector = {
      ...(request.id !== undefined ? { activityId: String(request.id) } : {}),
      ...(request.type !== undefined ? { activityType: String(request.type) } : {}),
      all: Boolean(request.matchAll),
    };
    if (!isOpenWorkflow(record.status)) {
      if (requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, selector, 'update-options-activity', requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'update-options', requestId);
        return {};
      }
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is closed');
    }
    const targets = await this.selectPendingActivities(record, history, selector);
    if (!targets.length) {
      if (requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, selector, 'update-options-activity', requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'update-options', requestId);
        return {};
      }
      throw new RpcError(status.NOT_FOUND, 'No pending activity matched the update request');
    }

    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
    const supplied = request.activityOptions as Record<string, any> | undefined;
    const paths = (request.updateMask?.paths as string[] | undefined) ?? (supplied ? Object.keys(supplied) : []);
    const restoreOriginal = Boolean(request.restoreOriginal);
    if (restoreOriginal && (Object.keys(supplied ?? {}).length || request.updateMask?.paths?.length)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'restoreOriginal cannot be combined with activityOptions or updateMask');
    }
    if (!restoreOriginal && (!supplied || !paths.length)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'activityOptions or updateMask.paths is required');
    }

    const updates = await mapLimit(targets, activityOptionUpdateReadConcurrency, async target => {
      const scheduledEventId = target.scheduledEventId;
      const scheduled = target.scheduled;
      const [executionOptionsData, scheduledOptionsData] = await Promise.all([
        this.host.asyncStore.getActivityExecutionOptions(key),
        this.host.asyncStore.getScheduledActivityOptions(key, scheduledEventId),
      ]);
      const executionOverrides = executionOptionsData
        ? decodeMessage<Temporal.api.activity.v1.IActivityOptions>(
          temporal.api.activity.v1.ActivityOptions, executionOptionsData,
        ) : {};
      const scheduledOverrides = scheduledOptionsData
        ? decodeMessage<Temporal.api.activity.v1.IActivityOptions>(
          temporal.api.activity.v1.ActivityOptions, scheduledOptionsData,
        ) : {};
      const mergedOptions = {
        ...this.host.originalActivityOptionsFor(record, scheduled, history),
        ...executionOverrides,
        ...scheduledOverrides,
      };
      const next: EffectiveActivityOptions = {
        ...mergedOptions,
        retryPolicy: this.host.activityRetryPolicyWithDefaults(mergedOptions.retryPolicy),
      };
      const previousStartDelay = next.startDelay;
      const changedFields = new Set<string>();
      if (restoreOriginal) {
        for (const field of activityOptionFields) changedFields.add(field);
      } else {
        for (const rawPath of paths) {
          const segments = activityOptionPathSegments(rawPath);
          changedFields.add(segments[0]!);
          // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
          let targetValue: Record<string, any> = next;
          // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
          let source: Record<string, any> | undefined = supplied;
          // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
          const parents: Array<{ value: Record<string, any>; key: string }> = [];
          for (const segment of segments.slice(0, -1)) {
            targetValue[segment] ??= {};
            parents.push({ value: targetValue, key: segment });
            targetValue = targetValue[segment];
            source = source?.[segment];
          }
          const leaf = segments.at(-1)!;
          const suppliedValue = source?.[leaf];
          if (suppliedValue === undefined || suppliedValue === null) {
            // eslint-disable-next-line @typescript-eslint/no-explicit-any -- moved unchanged
            let originalValue: any = this.host.originalActivityOptionsFor(record, scheduled, history);
            for (const segment of segments) originalValue = originalValue?.[segment];
            if (originalValue === undefined) {
              delete targetValue[leaf];
              for (const parent of parents.reverse()) {
                if (Object.keys(parent.value[parent.key] ?? {}).length) break;
                delete parent.value[parent.key];
              }
            }
            else targetValue[leaf] = originalValue;
          } else {
            targetValue[leaf] = suppliedValue;
          }
        }
      }

      const effective = restoreOriginal
        ? this.host.originalActivityOptionsFor(record, scheduled, history)
        : next;
      normalizeActivityOptionDurations(effective as unknown as Record<string, unknown>);
      if (changedFields.has('startDelay') &&
        durationMilliseconds(effective.startDelay) !== durationMilliseconds(previousStartDelay) &&
        record.workflowType !== standaloneActivityWorkflowType) {
        throw new RpcError(status.INVALID_ARGUMENT, 'startDelay is only supported for standalone Activities');
      }
      if (changedFields.has('startDelay') &&
        durationMilliseconds(effective.startDelay) !== durationMilliseconds(previousStartDelay)) {
        const [executionState, activityTaskState] = await Promise.all([
          this.host.asyncStore.getActivityExecutionState(key, scheduledEventId),
          this.host.asyncStore.getTaskState(key, scheduledEventId, 'activity'),
        ]);
        const latestStarted = activityHistoryIndex.latestActivityStart(scheduledEventId);
        const taskWasDispatched = Boolean(activityTaskState &&
          (activityTaskState.state !== 'queued' || activityTaskState.availableAt <= Date.now()));
        if (taskWasDispatched || latestStarted || executionState?.state === 'started' ||
          (executionState?.attempt ?? 1) > 1) {
          throw new RpcError(status.FAILED_PRECONDITION,
            'startDelay cannot be changed after the first Activity Task has been dispatched');
        }
      }
      if (changedFields.has('retryPolicy')) {
        effective.retryPolicy = this.host.activityRetryPolicyWithDefaults(effective.retryPolicy);
      }
      if (durationMilliseconds(effective.scheduleToCloseTimeout) <= 0 && durationMilliseconds(effective.startToCloseTimeout) <= 0) {
        throw new RpcError(status.INVALID_ARGUMENT, 'scheduleToCloseTimeout or startToCloseTimeout must remain set');
      }
      return {
        scheduledEventId,
        scheduled,
        next,
        effective,
        changedFields,
        expectedActivityExecutionOptionsData: executionOptionsData ?? null,
        expectedScheduledActivityOptionsData: scheduledOptionsData ?? null,
      };
    });

    let responseOptions: EffectiveActivityOptions | undefined;
    for (const update of updates) {
      const {
        scheduledEventId, scheduled, next, effective, changedFields,
        expectedActivityExecutionOptionsData, expectedScheduledActivityOptionsData,
      } = update;
      responseOptions ??= effective;
      const targetRequestId = requestId ? JSON.stringify([requestId, scheduledEventId]) : undefined;
      if (targetRequestId && await this.host.asyncStore.hasActivityExecutionRequest(
        key, 'update-options-activity', targetRequestId,
      )) continue;

      const latestRecord = await this.host.asyncStore.getWorkflow(key);
      if (!latestRecord) throw new RpcError(status.NOT_FOUND, 'Workflow execution was deleted');
      if (latestRecord.nextEventId !== record.nextEventId) return 'retry';

      const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
      const latestStarted = executionState ? undefined : activityHistoryIndex.latestActivityStart(scheduledEventId);
      const activityRunning = executionState
        ? executionState.state === 'started'
        : activityHistoryIndex.isAttemptRunning(scheduledEventId);
      const retryEvent = activityHistoryIndex.latestActivityRetryEvent(scheduledEventId);
      const retryPending = executionState
        ? executionState.state === 'scheduled' && Boolean(executionState.lastFailure)
        : !activityRunning && retryEvent !== undefined;
      const retryAttributes = retryEvent ? eventAttributes(retryEvent,
        historyEventType(retryEvent) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
          ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes') : undefined;
      let queuedAttemptAvailableAt: number | undefined;
      if (retryPending && executionState) {
        queuedAttemptAvailableAt = executionState.nextAttemptScheduleTime;
      } else if (retryPending && retryEvent) {
        const queuedAttemptNumber = activityHistoryIndex.activityStartCountBefore(
          scheduledEventId, historyEventId(retryEvent),
        ) + 1;
        queuedAttemptAvailableAt = timestampMilliseconds(decodeHistoryEvent(retryEvent).eventTime) +
          this.host.activityRetryDelay(effective.retryPolicy, queuedAttemptNumber - 1, retryAttributes?.failure);
      } else if (!activityRunning && !retryPending && !latestStarted && changedFields.has('startDelay')) {
        const scheduledEvent = activityHistoryIndex.scheduledEvent(scheduledEventId);
        const scheduledAt = scheduledEvent ? timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime) : record.startTime;
        queuedAttemptAvailableAt = scheduledAt + durationMilliseconds(effective.startDelay);
      }
      const queuedActivityTaskUpdate = changedFields.has('taskQueue') || queuedAttemptAvailableAt !== undefined ||
        changedFields.has('priority')
        ? {
          scheduledEventId,
          ...(queuedAttemptAvailableAt === undefined ? {} : { availableAt: queuedAttemptAvailableAt }),
          ...(changedFields.has('taskQueue') ? {
            taskQueue: effective.taskQueue?.name ?? scheduled.taskQueue?.name ?? record.taskQueue,
          } : {}),
          ...(changedFields.has('priority') ? {
            refreshPriority: true,
            priority: activityTaskPriority(effective.priority, history),
          } : {}),
        }
        : undefined;
      const activityExecutionStateUpdate = executionState?.state === 'scheduled' && queuedAttemptAvailableAt !== undefined
        ? {
          ...executionState,
          currentAttemptScheduledTime: queuedAttemptAvailableAt,
          nextAttemptScheduleTime: queuedAttemptAvailableAt,
        }
        : undefined;

      const scheduledEvent = activityHistoryIndex.scheduledEvent(scheduledEventId);
      const scheduledAt = scheduledEvent ? timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime) : record.startTime;
      const refreshTimeouts = [
        'scheduleToCloseTimeout', 'scheduleToStartTimeout', 'startToCloseTimeout', 'heartbeatTimeout', 'startDelay', 'retryPolicy',
      ].some(field => changedFields.has(field));
      const pause = refreshTimeouts ? await this.host.asyncStore.getActivityPause(key, scheduledEventId) : undefined;
      const targetTimeoutTasks: NewTask[] = refreshTimeouts
        ? await this.host.activityTimeoutTasksAsync(
          record,
          history,
          scheduledEventId,
          scheduled,
          Date.now(),
          {
            pause,
            executionState: activityExecutionStateUpdate ?? executionState,
            scheduleToStartBaseAt: queuedAttemptAvailableAt ?? scheduledAt + durationMilliseconds(effective.startDelay),
          },
          effective,
        )
        : [];
      // As in Temporal, a new retry policy updates only the pending activity (no history event).
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        [],
        targetTimeoutTasks,
        undefined,
        targetRequestId ? { requestType: 'update-options-activity', requestId: targetRequestId } : undefined,
        undefined,
        {
          expectedStateTransitionCount: latestRecord.stateTransitionCount ?? 0,
          expectedActivityExecutionOptionsData,
          expectedScheduledActivityOptionsData: {
            scheduledEventId,
            optionsData: expectedScheduledActivityOptionsData,
          },
          scheduledActivityOptionsUpdate: {
            scheduledEventId,
            optionsData: restoreOriginal ? null
              : encodeMessage(temporal.api.activity.v1.ActivityOptions, next),
          },
          ...(queuedActivityTaskUpdate ? { queuedActivityTaskUpdate } : {}),
          ...(activityExecutionStateUpdate ? { activityExecutionStateUpdate } : {}),
          ...(refreshTimeouts ? { replaceActivityTimeoutsForScheduledEventId: scheduledEventId } : {}),
        },
      );
      if (result === 'retry') {
        return 'retry';
      }
    }
    if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'update-options', requestId);
    return responseOptions ? { activityOptions: responseOptions } : {};
  }

  async resetActivity(request: ApiRequest<Temporal.api.workflowservice.v1.IResetActivityRequest> & InternalRequestIdField): Promise<unknown> {
    const { record } = await this.host.resolveExecutionAsync({ namespace: request.namespace, execution: request.execution });
    const key = this.host.key(record);
    const requestId = String(request.requestId ?? '');
    if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'reset', requestId)) return {};
    const history = await this.host.asyncStore.listHistory(key);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const selector = {
      ...(request.id !== undefined ? { activityId: String(request.id) } : {}),
      ...(request.type !== undefined ? { activityType: String(request.type) } : {}),
      all: Boolean(request.matchAll),
    };
    if (!isOpenWorkflow(record.status)) {
      if (requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, selector, 'reset-target', requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'reset', requestId);
        return {};
      }
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is closed');
    }
    const targets = await this.selectPendingActivities(record, history, selector);
    if (!targets.length) {
      if (requestId && await this.hasPreviouslyAppliedActivityTarget(
        key, history, selector, 'reset-target', requestId,
      )) {
        await this.host.asyncStore.recordActivityExecutionRequest(key, 'reset', requestId);
        return {};
      }
      throw new RpcError(status.NOT_FOUND, 'No pending activity matched the reset request');
    }
    const jitterMs = activityJitterMilliseconds(request.jitter);

    for (const target of targets) {
      if (activityHistoryIndex.hasCancelRequest(target.scheduledEventId)) {
        throw new RpcError(status.FAILED_PRECONDITION, `Activity ${String(target.scheduled.activityId ?? '')} has a pending cancellation`);
      }
    }
    const pendingResetUpdates: Array<{ requestType: string; requestId: string; requestData: Uint8Array }> = [];
    for (const target of targets) {
      const scheduledEventId = target.scheduledEventId;
      const [pause, executionState, leasedActivityTask, activityTaskState] = await Promise.all([
        this.host.asyncStore.getActivityPause(key, scheduledEventId),
        this.host.asyncStore.getActivityExecutionState(key, scheduledEventId),
        this.host.asyncStore.getLeasedActivityTask(key, scheduledEventId),
        this.host.asyncStore.getTaskState(key, scheduledEventId, 'activity'),
      ]);
      const latestStarted = executionState ? undefined : activityHistoryIndex.latestActivityStart(scheduledEventId);
      const attempt = executionState?.attempt ?? (latestStarted
        ? Number(eventAttributes(latestStarted, 'activityTaskStartedEventAttributes')?.attempt ?? 1)
        : 1);
      const attemptRunning = await this.host.activityAttemptIsRunningAsync(
        history, key, scheduledEventId, undefined, activityHistoryIndex,
      );
      const leasedBeforeStart = Boolean((leasedActivityTask || activityTaskState?.state === 'leased') && !attemptRunning);
      const inBackoff = executionState
        ? executionState.state === 'scheduled' && Boolean(executionState.lastFailure)
        : !attemptRunning && activityHistoryIndex.activityRetryStateAfter(scheduledEventId, scheduledEventId) === RetryState.RETRY_STATE_IN_PROGRESS;
      if (attemptRunning && attempt <= 1 && !inBackoff && !pause?.paused) continue;
      if (!attemptRunning && attempt <= 1 && !inBackoff && !pause?.paused && !leasedBeforeStart) continue;

      const resetData = Buffer.from(JSON.stringify({
        identity: String(request.identity ?? ''),
        keepPaused: Boolean(request.keepPaused),
        jitterMs,
        wasInBackoff: inBackoff,
        restoreOriginalOptions: Boolean(request.restoreOriginalOptions),
        resetHeartbeat: Boolean(request.resetHeartbeat),
        requestId,
      }));
      if (attemptRunning) {
        pendingResetUpdates.push({
          requestType: 'reset-pending',
          requestId: String(scheduledEventId),
          requestData: resetData,
        });
      } else {
        const resetTrigger = activityHistoryIndex.latestActivityResetTriggerEvent(scheduledEventId);
        const eventId = resetTrigger ? historyEventId(resetTrigger) : scheduledEventId;
        const resetPlan = await this.workflowActivityResetTasksAsync(
          record, history, scheduledEventId, resetData, eventId, leasedBeforeStart,
          activityHistoryIndex.scheduledEvent(scheduledEventId),
        );
        const targetRequestId = requestId ? JSON.stringify([requestId, scheduledEventId]) : '';
        const result = await this.host.asyncStore.appendSignalHistory(
          key,
          record.nextEventId,
          [],
          resetPlan.tasks,
          undefined,
          targetRequestId ? { requestType: 'reset-target', requestId: targetRequestId } : undefined,
          undefined,
          {
            ...(resetPlan.activityPauseUpdate ? { activityPauseUpdate: resetPlan.activityPauseUpdate } : {}),
            ...(resetPlan.clearActivityHeartbeatScheduledEventId === undefined ? {} : {
              clearActivityHeartbeatScheduledEventId: resetPlan.clearActivityHeartbeatScheduledEventId,
            }),
            ...(resetPlan.clearScheduledActivityOptionsScheduledEventId === undefined ? {} : {
              clearScheduledActivityOptionsScheduledEventId: resetPlan.clearScheduledActivityOptionsScheduledEventId,
            }),
            ...(resetPlan.queuedActivityTaskUpdate ? { queuedActivityTaskUpdate: resetPlan.queuedActivityTaskUpdate } : {}),
            ...(leasedBeforeStart ? { replaceActivityTasksForScheduledEventId: scheduledEventId } : {}),
            replaceActivityTimeoutsForScheduledEventId: scheduledEventId,
            activityExecutionStateUpdate: resetPlan.activityExecutionStateUpdate,
          },
        );
        if (result === 'retry') {
          throw new RpcError(status.ABORTED, 'Activity changed while reset was being recorded');
        }
      }
    }
    await this.recordPendingActivityResetsAsync(record, pendingResetUpdates, requestId);
    return {};
  }

  async workflowActivityResetTasksAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    scheduledEventId: number,
    resetData: Uint8Array,
    retryTriggerEventId: number,
    enqueueNextAttempt: boolean,
    scheduledEventOverride?: Uint8Array,
  ): Promise<WorkflowActivityResetPlan> {
    const reset = storedActivityReset(resetData);
    const key = this.host.key(record);
    const scheduledEvent = scheduledEventOverride ?? history.find(data => historyEventId(data) === scheduledEventId);
    const scheduled = scheduledEvent ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
    if (!scheduled || !scheduledEvent) throw new RpcError(status.FAILED_PRECONDITION, 'Activity has no scheduled event to reset');
    const [options, pause] = await Promise.all([
      this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history, undefined, {
        ignoreScheduledOverrides: Boolean(reset.restoreOriginalOptions),
      }),
      this.host.asyncStore.getActivityPause(key, scheduledEventId),
    ]);
    const keepPaused = Boolean(pause?.paused && reset.keepPaused);
    const activityPauseUpdate = pause?.paused ? {
      ...pause,
      paused: keepPaused,
      resetAttempts: keepPaused,
      identity: String(reset.identity ?? ''),
      reason: keepPaused ? pause.reason : '',
      updatedAt: Date.now(),
    } : undefined;

    const now = Date.now();
    const jitterMs = reset.wasInBackoff && !keepPaused ? Number(reset.jitterMs ?? 0) : 0;
    const nextRunAt = now + (jitterMs > 0 ? Math.floor(Math.random() * jitterMs) : 0);
    const tasks: NewTask[] = [];
    const taskQueue = options.taskQueue?.name ?? scheduled.taskQueue?.name ?? record.taskQueue;
    if (enqueueNextAttempt) tasks.push({
      ...key, kind: 'activity', taskQueue, scheduledEventId, availableAt: nextRunAt, attempt: 0,
    });
    const activityExecutionStateUpdate = this.host.scheduledActivityExecutionState(record, scheduledEventId, 1, nextRunAt);
    const scheduleToStartMs = durationMilliseconds(options.scheduleToStartTimeout);
    if (!keepPaused && scheduleToStartMs > 0) tasks.push({
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId,
      triggerEventId: retryTriggerEventId,
      timeoutType: 'activity-schedule-to-start',
      availableAt: nextRunAt + scheduleToStartMs,
      attempt: 0, triggerAttempt: 0,
      resetAttempt: true,
    });
    const scheduleToCloseMs = durationMilliseconds(options.scheduleToCloseTimeout);
    if (scheduleToCloseMs > 0) {
      tasks.push({
        ...key,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId,
        timeoutType: 'activity-schedule-to-close',
        availableAt: activityScheduledAt(history, scheduledEvent) + scheduleToCloseMs,
      });
    }
    return {
      tasks,
      activityExecutionStateUpdate,
      ...(activityPauseUpdate ? { activityPauseUpdate } : {}),
      ...(reset.resetHeartbeat ? { clearActivityHeartbeatScheduledEventId: scheduledEventId } : {}),
      ...(reset.restoreOriginalOptions ? { clearScheduledActivityOptionsScheduledEventId: scheduledEventId } : {}),
      ...(!enqueueNextAttempt ? {
        queuedActivityTaskUpdate: { scheduledEventId, taskQueue, availableAt: nextRunAt, attempt: 0 },
      } : {}),
    };
  }
}
