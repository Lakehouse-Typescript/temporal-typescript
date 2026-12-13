/**
 * Activity state derived from history and the activity execution-state records: attempts, pauses and cancel
 * requests, effective activity options, retry delays and plans, worker-command tasks for activities, pending
 * activity views, and workflow rules applied to activities.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: helpers that take a task-start transaction read through it, so a task start sees its own commit's
 * activity state.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import { maximumTemporalDurationMs } from '../../temporal-duration.js';
import type {
  ActivityExecutionPrincipalRecord,
  ActivityExecutionStateRecord,
  ActivityPauseRecord,
  LeasedTask,
  NewTask,
  WorkflowKey,
  WorkflowRecord,
} from '../../domain.js';
import type {
  AsyncTaskStartTransactionContext,
  NativeAsyncEventStore,
  TaskStartTransactionContext,
} from '../../persistence/store.js';
import {
  activityOutcomeAttributes,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEventId,
  timestamp,
} from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import {
  decodeMessage,
  durationSeconds,
  historyEventType,
  isOpenWorkflow,
  required,
  timestampMilliseconds,
  timestampNanoseconds,
} from '../workflow-service-helpers.js';
import {
} from '../workflow-rules/workflow-rule-service.js';
import { chasmActivityTaskId } from '../../matching/chasm-activity-task.js';
import {
  PendingActivityState,
  RetryState,
  type RetryPolicyMessage,
  TimeoutType,
  activityRetryPolicyDefault,
  failureIsRetryable,
  goZeroTimestampNanoseconds,
  retryPolicyWithDefaults,
  standaloneActivityWorkflowType,
  type WorkflowActivityHistoryIndex,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

const activityStateReadConcurrency = 16;

async function mapLimit<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results: R[] = [];
  for (let offset = 0; offset < values.length; offset += concurrency) {
    const batch = values.slice(offset, offset + concurrency);
    results.push(...await Promise.all(batch.map((value, index) => operation(value, offset + index))));
  }
  return results;
}

/** The failure an activity attempt ended with, as decoded from History or received in an RPC; null when unset. */
export type ActivityRetryFailure = Temporal.api.failure.v1.IFailure | null;

type ActivityScheduledAttributes = Temporal.api.history.v1.IActivityTaskScheduledEventAttributes;

/** An activity's timeouts, from its scheduled event or its effective options; null or undefined when unknown. */
export type ActivityTimeoutOptions = Pick<ProtoMessage<ActivityScheduledAttributes>,
  'heartbeatTimeout' | 'startToCloseTimeout' | 'scheduleToCloseTimeout'> | null | undefined;

/**
 * An activity's retry policy, as decoded from History, received in an RPC or with defaults filled in; null or
 * undefined when unset.
 */
export type ActivityRetryPolicy = RetryPolicyMessage | null | undefined;

/**
 * An activity's effective options: its scheduled event's attributes with the stored ActivityOptions overrides
 * applied, its retry policy's defaults filled in and, for a standalone activity, its start delay.
 */
export type EffectiveActivityOptions = Omit<ActivityScheduledAttributes, 'retryPolicy'> &
  Omit<Temporal.api.activity.v1.IActivityOptions, 'retryPolicy'> & { retryPolicy: RetryPolicyMessage };

/** The fields that name an activity task in the *ById activity RPCs. */
export interface ActivityTaskByIdRequest {
  namespace?: string | null | undefined;
  workflowId?: string | null | undefined;
  runId?: string | null | undefined;
  activityId?: string | null | undefined;
}

/** Members of TemporalWorkflowService that ActivityState uses; see WorkflowServiceHost. */
export type ActivityStateHost = Pick<WorkflowServiceHost,
  | 'activityChasmCoordinator' | 'asyncStore' | 'clusterName' | 'getNamespaceAsync'
  | 'getStandaloneActivityAsync' | 'key' | 'parseVisibilityQueryWithAttributes'
  | 'requiredTaskStartTransaction' | 'resolveExecutionAsync' | 'standaloneActivityWorkflowId'
  | 'workflowTaskCompletionPaginationConfigProvider'
>;

export class ActivityState {
  constructor(private readonly host: ActivityStateHost) {}

  retainedActivityExecutionState(
    record: WorkflowRecord,
    scheduledEventId: number,
    previous: ActivityExecutionStateRecord | undefined,
    update: {
      closedByPrincipal?: ActivityExecutionPrincipalRecord | undefined;
      lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null;
    } = {},
  ): ActivityExecutionStateRecord | null {
    const state: ActivityExecutionStateRecord = {
      ...this.host.key(record),
      scheduledEventId,
      attempt: previous?.attempt ?? 1,
      state: 'scheduled',
      ...(previous?.eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
      ...(previous?.startedByPrincipal ? { startedByPrincipal: previous.startedByPrincipal } : {}),
      ...(update.closedByPrincipal ? { closedByPrincipal: update.closedByPrincipal }
        : previous?.closedByPrincipal ? { closedByPrincipal: previous.closedByPrincipal } : {}),
      ...(update.lastWorkerPrincipal !== undefined ? { lastWorkerPrincipal: update.lastWorkerPrincipal }
        : previous?.lastWorkerPrincipal ? { lastWorkerPrincipal: previous.lastWorkerPrincipal } : {}),
      ...(previous?.lastFailure ? { lastFailure: previous.lastFailure } : {}),
      ...(previous?.lastWorkerIdentity ? { lastWorkerIdentity: previous.lastWorkerIdentity } : {}),
      ...(previous?.lastStartedTime !== undefined ? { lastStartedTime: previous.lastStartedTime } : {}),
      ...(previous?.lastAttemptCompleteTime !== undefined
        ? { lastAttemptCompleteTime: previous.lastAttemptCompleteTime } : {}),
      ...(previous?.currentAttemptScheduledTime !== undefined
        ? { currentAttemptScheduledTime: previous.currentAttemptScheduledTime } : {}),
      ...(previous?.nextAttemptScheduleTime !== undefined
        ? { nextAttemptScheduleTime: previous.nextAttemptScheduleTime } : {}),
    };
    return state.eagerExecutionAccepted || state.startedByPrincipal || state.closedByPrincipal || state.lastWorkerPrincipal
      ? state : null;
  }

  async getLeasedActivityTaskById(request: ActivityTaskByIdRequest): Promise<{ record?: WorkflowRecord; task: LeasedTask }> {
    const activityId = required(request.activityId, 'activityId');
    const workflowId = String(request.workflowId ?? '');
    if (this.host.activityChasmCoordinator &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const namespace = await this.host.getNamespaceAsync(request.namespace);
      const runId = String(request.runId ?? '') || undefined;
      const native = await this.host.activityChasmCoordinator.lookup(namespace.id, activityId, runId);
      if (native && (native.state.status === 'started' || native.state.status === 'pause-requested' ||
        native.state.status === 'cancel-requested' || native.state.status === 'reset-requested') &&
        native.state.workerTaskToken) {
        const taskId = chasmActivityTaskId({
          namespaceId: namespace.id,
          activityId,
          runId: native.execution.runId,
          attempt: native.state.attempt,
          generation: native.state.matchingTaskGeneration,
        });
        return {
          task: {
            id: taskId,
            namespaceId: namespace.id,
            workflowId: this.host.standaloneActivityWorkflowId(activityId),
            runId: native.execution.runId,
            kind: 'activity',
            taskQueue: native.state.taskQueue,
            scheduledEventId: 2,
            availableAt: native.state.currentAttemptScheduledTime,
            attempt: native.state.attempt,
            taskToken: native.state.workerTaskToken,
            leaseOwner: 'matching-service',
            leaseUntil: Date.now() + 60_000,
          },
        };
      }
    }
    let record: WorkflowRecord;
    let history: Uint8Array[];
    if (workflowId) {
      const resolved = await this.host.resolveExecutionAsync({
        namespace: request.namespace,
        execution: { workflowId, runId: String(request.runId ?? '') },
      });
      record = resolved.record;
      history = await this.host.asyncStore.listHistory(record);
    } else {
      const standalone = await this.host.getStandaloneActivityAsync(request);
      record = standalone.record;
      history = standalone.history;
    }
    if (!isOpenWorkflow(record.status)) {
      throw new RpcError(status.NOT_FOUND, `Activity ${activityId} is no longer running`);
    }
    for (let index = history.length - 1; index >= 0; index--) {
      const scheduledEvent = history[index]!;
      if (historyEventType(scheduledEvent) !== EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED ||
        String(eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes')?.activityId ?? '') !== activityId) continue;
      const task = await this.host.asyncStore.getLeasedActivityTask(this.host.key(record), historyEventId(scheduledEvent));
      if (task) return { record, task };
    }
    throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
  }

  activityAttemptIsRunning(
    history: Uint8Array[],
    scheduledEventId: number,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): boolean {
    return this.activityAttemptHistoryState(history, scheduledEventId, historyIndex).isRunning;
  }

  private activityAttemptHistoryState(
    history: Uint8Array[],
    scheduledEventId: number,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): { latestStarted: Uint8Array | undefined; isRunning: boolean } {
    if (historyIndex) return {
      latestStarted: historyIndex.latestActivityStart(scheduledEventId),
      isRunning: historyIndex.isAttemptRunning(scheduledEventId),
    };
    let latestStarted: Uint8Array | undefined;
    let maximumClosedStartedEventId: number | undefined;
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
        if (Number(eventAttributes(data, 'activityTaskStartedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId) {
          latestStarted = data;
        }
        continue;
      }
      if (type !== EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) continue;
      const attributes = activityOutcomeAttributes(data);
      if (Number(attributes?.scheduledEventId ?? 0) !== scheduledEventId) continue;
      const startedEventId = Number(attributes?.startedEventId ?? 0);
      if (Number.isNaN(startedEventId)) continue;
      if (maximumClosedStartedEventId === undefined || startedEventId > maximumClosedStartedEventId) {
        maximumClosedStartedEventId = startedEventId;
      }
    }
    const latestStartedEventId = latestStarted ? historyEventId(latestStarted) : undefined;
    return {
      latestStarted,
      isRunning: latestStartedEventId !== undefined &&
        !(maximumClosedStartedEventId !== undefined && maximumClosedStartedEventId >= latestStartedEventId),
    };
  }

  async activityAttemptIsRunningAsync(
    history: Uint8Array[],
    key: WorkflowKey,
    scheduledEventId: number,
    store: AsyncTaskStartTransactionContext | NativeAsyncEventStore = this.host.asyncStore,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): Promise<boolean> {
    const executionState = await store.getActivityExecutionState(key, scheduledEventId);
    return executionState ? executionState.state === 'started'
      : historyIndex?.isAttemptRunning(scheduledEventId) ?? this.activityAttemptIsRunning(history, scheduledEventId);
  }


  activityCancelRequested(
    history: Uint8Array[],
    scheduledEventId: number,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): boolean {
    if (historyIndex) return historyIndex.hasCancelRequest(scheduledEventId);
    for (let index = history.length - 1; index >= 0; index--) {
      const data = history[index]!;
      if (historyEventType(data) === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED &&
        Number(eventAttributes(data, 'activityTaskCancelRequestedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId) {
        return true;
      }
    }
    return false;
  }

  workerCommandTaskForActivity(
    record: WorkflowRecord,
    scheduledEventId: number,
    executionState?: ActivityExecutionStateRecord,
  ): NewTask | undefined {
    if (executionState?.state !== 'started' || !executionState.workerControlTaskQueue || !executionState.workerTaskToken) {
      return undefined;
    }
    return {
      ...this.host.key(record),
      kind: 'worker-command',
      taskQueue: executionState.workerControlTaskQueue,
      scheduledEventId,
      workerCommandTaskToken: executionState.workerTaskToken,
    };
  }

  async cancelActivityWorkerCommandEnabled(namespaceId: string): Promise<boolean> {
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    return namespace !== undefined &&
      (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName === this.host.clusterName) &&
      this.host.workflowTaskCompletionPaginationConfigProvider
        .cancelActivityWorkerCommandEnabledForNamespace(namespace.name);
  }

  async workflowCloseActivityWorkerCommandTasks(
    record: WorkflowRecord,
    history?: readonly Uint8Array[],
  ): Promise<NewTask[]> {
    if (record.workflowType === standaloneActivityWorkflowType ||
      !(await this.cancelActivityWorkerCommandEnabled(record.namespaceId))) return [];

    const workflowHistory = history ?? await this.host.asyncStore.listHistory(this.host.key(record));
    const pendingActivities = this.pendingActivitiesWithPauses(workflowHistory, undefined, new Map());
    const activityStates = await mapLimit(pendingActivities, activityStateReadConcurrency, async activity => {
      const scheduledEventId = Number(activity.scheduledEventId ?? 0);
      return {
        scheduledEventId,
        state: await this.host.asyncStore.getActivityExecutionState(this.host.key(record), scheduledEventId),
      };
    });
    return activityStates.flatMap(({ scheduledEventId, state }) => {
      const task = this.workerCommandTaskForActivity(record, scheduledEventId, state);
      return task ? [task] : [];
    });
  }

  activityPauseRequested(history: Uint8Array[]): boolean {
    let pauseEventId: number | undefined;
    let unpauseEventId: number | undefined;
    for (let index = history.length - 1; index >= 0; index--) {
      const data = history[index]!;
      const eventType = historyEventType(data);
      if (pauseEventId === undefined && eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED) {
        pauseEventId = historyEventId(data);
      } else if (unpauseEventId === undefined && eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED) {
        unpauseEventId = historyEventId(data);
      }
      if (pauseEventId !== undefined && unpauseEventId !== undefined) break;
    }
    return pauseEventId !== undefined && (unpauseEventId === undefined || pauseEventId > unpauseEventId);
  }

  activityRetryStateAfter(history: Uint8Array[], scheduledEventId: number, afterEventId = 0): number | undefined {
    for (let index = history.length - 1; index >= 0; index--) {
      const data = history[index]!;
      const type = historyEventType(data);
      if (type !== EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED && type !== EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) continue;
      if (!(historyEventId(data) > afterEventId)) continue;
      const attributes = eventAttributes(data, type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
        ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes');
      if (Number(attributes?.scheduledEventId ?? 0) === scheduledEventId) {
        return Number(attributes?.retryState ?? 0);
      }
    }
    return undefined;
  }


  async activityOptionsForAsync(
    record: WorkflowRecord,
    scheduledEventId: number,
    scheduled: ActivityScheduledAttributes,
    history: readonly Uint8Array[],
    transaction?: AsyncTaskStartTransactionContext,
    readOptions: {
      ignoreScheduledOverrides?: boolean;
      executionOptionsData?: Promise<Uint8Array | undefined>;
    } = {},
  ): Promise<EffectiveActivityOptions> {
    const key = this.host.key(record);
    const store = transaction ?? this.host.asyncStore;
    const [stored, scheduledStored] = await Promise.all([
      readOptions.executionOptionsData ?? store.getActivityExecutionOptions(key),
      readOptions.ignoreScheduledOverrides ? undefined : store.getScheduledActivityOptions(key, scheduledEventId),
    ]);
    const executionOverrides = stored
      ? decodeMessage<Temporal.api.activity.v1.IActivityOptions>(temporal.api.activity.v1.ActivityOptions, stored) : {};
    const scheduledOverrides = scheduledStored
      ? decodeMessage<Temporal.api.activity.v1.IActivityOptions>(temporal.api.activity.v1.ActivityOptions, scheduledStored)
      : {};
    const options = { ...this.originalActivityOptionsFor(record, scheduled, history), ...executionOverrides, ...scheduledOverrides };
    return { ...options, retryPolicy: this.activityRetryPolicyWithDefaults(options.retryPolicy) };
  }

  activityRetryPolicyWithDefaults(policy: ActivityRetryPolicy): RetryPolicyMessage {
    return retryPolicyWithDefaults(policy ?? {}, activityRetryPolicyDefault());
  }

  workflowRetryPolicyWithDefaults(policy: ActivityRetryPolicy): RetryPolicyMessage | undefined {
    return policy == null ? undefined : retryPolicyWithDefaults(policy, activityRetryPolicyDefault());
  }

  originalActivityOptionsFor(
    record: WorkflowRecord,
    scheduled: ActivityScheduledAttributes,
    history: readonly Uint8Array[],
  ): EffectiveActivityOptions {
    const started = history[0];
    const startAttributes = started ? eventAttributes(started, 'workflowExecutionStartedEventAttributes') : undefined;
    const originalStartDelay = record.workflowType === standaloneActivityWorkflowType
      ? startAttributes?.firstWorkflowTaskBackoff
      : undefined;
    return {
      ...scheduled,
      retryPolicy: this.activityRetryPolicyWithDefaults(scheduled.retryPolicy),
      ...(originalStartDelay ? { startDelay: originalStartDelay } : {}),
    };
  }

  latestActivityStart(
    history: Uint8Array[],
    scheduledEventId: number,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): Uint8Array | undefined {
    if (historyIndex) return historyIndex.latestActivityStart(scheduledEventId);
    for (let index = history.length - 1; index >= 0; index--) {
      const data = history[index]!;
      if (historyEventType(data) === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED &&
        Number(eventAttributes(data, 'activityTaskStartedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId) return data;
    }
    return undefined;
  }

  private retryPolicyBackoff(policy: ActivityRetryPolicy, attempt: number): { interval: number; maximum: number } {
    const initial = durationMilliseconds(policy?.initialInterval) || 1000;
    const configuredCoefficient = Number(policy?.backoffCoefficient ?? 2);
    const coefficient = Number.isFinite(configuredCoefficient) ? Math.max(1, configuredCoefficient) : 2;
    const maximum = durationMilliseconds(policy?.maximumInterval) || initial * 100;
    const interval = initial * coefficient ** Math.max(0, attempt - 1);
    return { interval: !Number.isFinite(interval) || interval <= 0 || interval > maximum ? maximum : interval, maximum };
  }

  private retryDelay(
    policy: ActivityRetryPolicy,
    attempt: number,
    failure?: ActivityRetryFailure,
    overrideLimit: 'policy' | 'temporal' = 'policy',
  ): number {
    const backoff = this.retryPolicyBackoff(policy, attempt);
    const nextRetryDelay = failure?.applicationFailureInfo?.nextRetryDelay;
    if (nextRetryDelay == null) return backoff.interval;
    const interval = durationMilliseconds(nextRetryDelay);
    if (!Number.isFinite(interval) || interval < 0) return backoff.maximum;
    if (overrideLimit === 'policy') {
      // Workflow retries preserve the policy's maximum-interval clamp, including for a zero override.
      return interval > 0 ? Math.min(interval, backoff.maximum) : backoff.maximum;
    }
    return Math.min(interval, maximumTemporalDurationMs);
  }

  activityRetryDelay(
    policy: ActivityRetryPolicy,
    attempt: number,
    failure?: ActivityRetryFailure,
  ): number {
    return this.retryDelay(policy, attempt, failure, 'temporal');
  }

  activityRetryPlan(
    policy: ActivityRetryPolicy,
    attempt: number,
    failure: ActivityRetryFailure | undefined,
    cancelRequested: boolean,
    evaluatedAt: number,
    expirationTime?: number,
  ): { retryState: number; retryAt: number } {
    if (!policy) return { retryState: RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET, retryAt: evaluatedAt };
    if (cancelRequested) return { retryState: RetryState.RETRY_STATE_CANCEL_REQUESTED, retryAt: evaluatedAt };

    const timeoutType = Number(failure?.timeoutFailureInfo?.timeoutType);
    if (timeoutType === TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START ||
      timeoutType === TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE) {
      return { retryState: RetryState.RETRY_STATE_TIMEOUT, retryAt: evaluatedAt };
    }

    const nonRetryableTypes = Array.isArray(policy.nonRetryableErrorTypes) ? policy.nonRetryableErrorTypes : [];
    if (!failureIsRetryable(failure, nonRetryableTypes)) {
      return { retryState: RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE, retryAt: evaluatedAt };
    }

    const maximumAttempts = Number(policy.maximumAttempts ?? 0);
    if (maximumAttempts > 0 && attempt >= maximumAttempts) {
      return { retryState: RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, retryAt: evaluatedAt };
    }

    const retryDelay = this.activityRetryDelay(policy, attempt, failure);
    const retryAt = evaluatedAt + retryDelay;
    if (expirationTime !== undefined && retryAt > expirationTime) {
      return { retryState: RetryState.RETRY_STATE_TIMEOUT, retryAt: evaluatedAt };
    }
    return { retryState: RetryState.RETRY_STATE_IN_PROGRESS, retryAt };
  }

  workflowRetryDelay(policy: ActivityRetryPolicy, attempt: number, failure?: ActivityRetryFailure): number {
    return this.retryDelay(policy, attempt, failure);
  }

  activityLeaseDuration(attrs: ActivityTimeoutOptions): number {
    const heartbeatTimeout = durationMilliseconds(attrs?.heartbeatTimeout);
    if (heartbeatTimeout > 0) return Math.max(60_000, heartbeatTimeout + 30_000);
    const totalTimeout = Math.max(
      durationMilliseconds(attrs?.startToCloseTimeout),
      durationMilliseconds(attrs?.scheduleToCloseTimeout),
    );
    return totalTimeout > 0 ? Math.max(60_000, totalTimeout + 30_000) : 24 * 60 * 60 * 1000;
  }

  pendingActivities(
    history: Uint8Array[],
    key?: WorkflowKey,
    transaction?: TaskStartTransactionContext,
  ): Record<string, unknown>[] {
    const pauses = new Map<number, ActivityPauseRecord>();
    if (key) {
      for (const scheduledEventId of this.pendingActivityPauseLookupIds(history)) {
        const pause = this.host.requiredTaskStartTransaction(transaction).getActivityPause(key, scheduledEventId);
        if (pause) pauses.set(scheduledEventId, pause);
      }
    }
    const activities = this.pendingActivitiesWithPauses(history, key, pauses);
    if (key && transaction) {
      for (const activity of activities) {
        const scheduledEventId = Number(activity.scheduledEventId ?? 0);
        const state = transaction.getActivityExecutionState(key, scheduledEventId);
        if (state) Object.assign(activity, this.pendingActivityExecutionStateInfo(
          state,
          pauses.get(scheduledEventId),
          activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
        ));
      }
    }
    return activities;
  }

  async pendingActivitiesAsync(
    history: Uint8Array[],
    key?: WorkflowKey,
    transaction?: AsyncTaskStartTransactionContext,
    includeDetails = false,
  ): Promise<Record<string, unknown>[]> {
    const store = transaction ?? this.host.asyncStore;
    const scheduledEventIds = key ? this.pendingActivityPauseLookupIds(history) : [];
    const pauseRows = await mapLimit(scheduledEventIds, activityStateReadConcurrency, async scheduledEventId => {
      const pause = await store.getActivityPause(key!, scheduledEventId);
      return pause ? [scheduledEventId, pause] as const : undefined;
    });
    const pauses = new Map<number, ActivityPauseRecord>(pauseRows.filter(
      (entry): entry is readonly [number, ActivityPauseRecord] => entry !== undefined,
    ));
    const scheduledEventsById = includeDetails && key ? new Map<number, Uint8Array>() : undefined;
    const activities = this.pendingActivitiesWithPauses(history, key, pauses, scheduledEventsById);
    if (key) {
      const states = await mapLimit(activities, activityStateReadConcurrency, async activity => {
        const scheduledEventId = Number(activity.scheduledEventId ?? 0);
        return [scheduledEventId, await store.getActivityExecutionState(key, scheduledEventId)] as const;
      });
      const statesById = new Map(states);
      for (const activity of activities) {
        const scheduledEventId = Number(activity.scheduledEventId ?? 0);
        const state = statesById.get(scheduledEventId);
        if (state) Object.assign(activity, this.pendingActivityExecutionStateInfo(
          state,
          pauses.get(scheduledEventId),
          activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
        ));
      }
      if (includeDetails) {
        if (activities.length > 0) {
          const record = await this.host.asyncStore.getWorkflow(key);
          if (record) {
            const executionOptionsData = store.getActivityExecutionOptions(key);
            await mapLimit(activities, activityStateReadConcurrency, async activity => {
              const scheduledEventId = Number(activity.scheduledEventId ?? 0);
              const scheduledEvent = scheduledEventsById?.get(scheduledEventId);
              const scheduled = scheduledEvent
                ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes')
                : undefined;
              if (!scheduledEvent || !scheduled) return;
              const [options, heartbeat, taskState] = await Promise.all([
                this.activityOptionsForAsync(record, scheduledEventId, scheduled, history, transaction, {
                  executionOptionsData,
                }),
                this.host.asyncStore.getActivityHeartbeat(key, scheduledEventId),
                statesById.get(scheduledEventId)
                  ? Promise.resolve(undefined)
                  : this.host.asyncStore.getTaskState(key, scheduledEventId, 'activity'),
              ]);
              const scheduledAt = timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime);
              const scheduleToCloseMs = durationMilliseconds(options.scheduleToCloseTimeout);
              const state = statesById.get(scheduledEventId);
              const priority = options.priority ?? scheduled.priority;
              const lastAttemptCompleteTime = timestampMilliseconds(activity.lastAttemptCompleteTime as
                { seconds?: unknown; nanos?: number | null } | undefined);
              const waitingForLegacyRetry = !state && activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED &&
                Boolean(activity.lastFailure) && !activity.paused && taskState?.availableAt !== undefined &&
                taskState.availableAt > Date.now();
              Object.assign(activity, {
                activityOptions: options,
                maximumAttempts: Number(options.retryPolicy?.maximumAttempts ?? 0),
                ...(scheduleToCloseMs > 0 ? { expirationTime: timestamp(scheduledAt + scheduleToCloseMs) } : {}),
                ...(!state && activity.lastFailure && taskState?.availableAt !== undefined
                  ? { scheduledTime: timestamp(taskState.availableAt) } : {}),
                // An activity with execution state already reports its retry backoff; keep it.
                ...(state ? {} : {
                  nextAttemptScheduleTime: waitingForLegacyRetry ? timestamp(taskState!.availableAt) : undefined,
                  currentRetryInterval: waitingForLegacyRetry && lastAttemptCompleteTime > 0
                    ? durationSeconds(Math.max(0, taskState!.availableAt - lastAttemptCompleteTime))
                    : undefined,
                }),
                ...(heartbeat ? {
                  heartbeatDetails: temporal.api.common.v1.Payloads.decode(heartbeat.details),
                  lastHeartbeatTime: timestamp(heartbeat.updatedAt),
                } : {}),
                ...(priority ? { priority } : {}),
                ...(state?.workerVersion ? { lastWorkerVersionStamp: state.workerVersion } : {}),
              });
            });
          }
        }
      }
    }
    return activities;
  }

  private pendingActivityExecutionStateInfo(
    state: ActivityExecutionStateRecord,
    pause?: ActivityPauseRecord,
    cancelRequested = false,
  ): Record<string, unknown> {
    const paused = Boolean(pause?.paused);
    const scheduledAt = state.nextAttemptScheduleTime ?? state.currentAttemptScheduledTime;
    const waitingForRetry = state.state === 'scheduled' && Boolean(state.lastFailure) && !paused &&
      scheduledAt !== undefined && scheduledAt > Date.now();
    const currentRetryInterval = waitingForRetry && state.lastAttemptCompleteTime !== undefined
      ? Math.max(0, scheduledAt - state.lastAttemptCompleteTime)
      : undefined;
    const stateValue = cancelRequested
      ? PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
      : paused
        ? state.state === 'started'
          ? PendingActivityState.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED
          : PendingActivityState.PENDING_ACTIVITY_STATE_PAUSED
        : state.state === 'started'
          ? PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
          : PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED;
    return {
      state: stateValue,
      attempt: Math.max(1, state.attempt),
      lastStartedEventId: 0,
      lastStartedTime: state.state === 'started' && state.startedAt !== undefined
        ? timestamp(state.startedAt) : undefined,
      ...(state.lastFailure ? { lastFailure: state.lastFailure } : {}),
      lastWorkerIdentity: state.identity || state.lastWorkerIdentity || '',
      ...(state.lastAttemptCompleteTime !== undefined
        ? { lastAttemptCompleteTime: timestamp(state.lastAttemptCompleteTime) } : {}),
      ...(state.currentAttemptScheduledTime !== undefined
        ? { scheduledTime: timestamp(state.currentAttemptScheduledTime) } : {}),
      nextAttemptScheduleTime: waitingForRetry ? timestamp(scheduledAt!) : undefined,
      currentRetryInterval: currentRetryInterval === undefined ? undefined : durationSeconds(currentRetryInterval),
      paused,
      ...(paused && pause ? {
        pauseInfo: {
          pauseTime: timestamp(pause.pausedAt),
          manual: { identity: pause.identity, reason: pause.reason },
        },
      } : { pauseInfo: undefined }),
    };
  }

  scheduledActivityExecutionState(
    record: WorkflowRecord,
    scheduledEventId: number,
    attempt: number,
    scheduledAt: number,
    previous?: ActivityExecutionStateRecord,
    lastWorkerPrincipal?: ActivityExecutionPrincipalRecord | null,
  ): ActivityExecutionStateRecord {
    return {
      ...this.host.key(record),
      scheduledEventId,
      attempt,
      state: 'scheduled',
      currentAttemptScheduledTime: scheduledAt,
      nextAttemptScheduleTime: scheduledAt,
      ...(previous?.eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
      ...(previous?.startedByPrincipal ? { startedByPrincipal: previous.startedByPrincipal } : {}),
      ...(previous?.closedByPrincipal ? { closedByPrincipal: previous.closedByPrincipal } : {}),
      ...(lastWorkerPrincipal !== undefined ? { lastWorkerPrincipal }
        : previous?.lastWorkerPrincipal !== undefined ? { lastWorkerPrincipal: previous.lastWorkerPrincipal } : {}),
    };
  }

  private pendingActivityPauseLookupIds(history: Uint8Array[]): number[] {
    const pendingIds = new Set<number>();
    const canceledIds = new Set<number>();
    for (const data of history) {
      const eventType = historyEventType(data);
      if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        pendingIds.add(historyEventId(data));
        continue;
      }
      if (eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) continue;
      const attrs = activityOutcomeAttributes(data);
      const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
      if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED && scheduledEventId > 0) {
        canceledIds.add(scheduledEventId);
      }
      if ((eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
        Number(attrs?.retryState ?? RetryState.RETRY_STATE_UNSPECIFIED) === RetryState.RETRY_STATE_IN_PROGRESS) {
        continue;
      }
      pendingIds.delete(scheduledEventId);
    }
    for (const scheduledEventId of canceledIds) pendingIds.add(scheduledEventId);
    return [...pendingIds];
  }

  pendingActivitiesWithPauses(
    history: readonly Uint8Array[],
    key: WorkflowKey | undefined,
    pauses: Map<number, ActivityPauseRecord>,
    scheduledEventsById?: Map<number, Uint8Array>,
  ): Record<string, unknown>[] {
    const activities = new Map<number, Record<string, unknown>>();
    const retryPolicies = new Map<number, ActivityRetryPolicy>();
    for (const data of history) {
      const eventType = historyEventType(data);
      if (eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT &&
        eventType !== EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) continue;
      const event = decodeHistoryEvent(data);
      const id = Number(event.eventId);
      if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        const attrs = event.activityTaskScheduledEventAttributes;
        retryPolicies.set(id, attrs?.retryPolicy);
        scheduledEventsById?.set(id, data);
        activities.set(id, {
          activityId: attrs?.activityId ?? '',
          activityType: attrs?.activityType,
          state: PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
          scheduledEventId: id,
          lastStartedEventId: 0,
          attempt: 1,
          scheduledTime: event.eventTime,
        });
      } else if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
        const attrs = event.activityTaskStartedEventAttributes;
        const scheduledId = Number(attrs?.scheduledEventId ?? 0);
        const previous = activities.get(scheduledId);
        if (previous) activities.set(scheduledId, {
          ...previous,
          state: PendingActivityState.PENDING_ACTIVITY_STATE_STARTED,
          lastStartedEventId: id,
          lastStartedTime: event.eventTime,
          attempt: attrs?.attempt ?? 0,
          lastWorkerIdentity: attrs?.identity ?? '',
          nextAttemptScheduleTime: undefined,
          currentRetryInterval: undefined,
        });
      } else if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
        const attrs = event.activityTaskCancelRequestedEventAttributes;
        const scheduledId = Number(attrs?.scheduledEventId ?? 0);
        const previous = activities.get(scheduledId);
        if (previous) activities.set(scheduledId, {
          ...previous,
          state: PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
        });
      } else if (
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT ||
        eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED
      ) {
        const attrs = activityOutcomeAttributes(event);
        const scheduledId = Number(attrs?.scheduledEventId ?? 0);
        const previous = activities.get(scheduledId);
        if (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED && previous && key) {
          const pause = pauses.get(scheduledId);
          const lastStartedAt = timestampMilliseconds(previous.lastStartedTime as { seconds?: unknown; nanos?: number | null } | undefined);
          if (pause && pause.pausedAt >= lastStartedAt && pause.pausedAt > 0) {
            activities.set(scheduledId, {
              ...previous,
              state: PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
              lastStartedEventId: 0,
            });
            continue;
          }
        }
        if ((eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
          eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
          Number(attrs?.retryState ?? RetryState.RETRY_STATE_UNSPECIFIED) === RetryState.RETRY_STATE_IN_PROGRESS) {
          if (previous) {
            const nextAttempt = Math.max(1, Number(previous.attempt ?? 1) + 1);
            const lastAttemptCompleteTime = timestampMilliseconds(event.eventTime);
            const retryAt = lastAttemptCompleteTime + this.activityRetryDelay(
              retryPolicies.get(scheduledId),
              nextAttempt - 1,
              attrs?.failure,
            );
            const pause = key ? pauses.get(scheduledId) : undefined;
            const waitingForRetry = !pause?.paused && retryAt > Date.now();
            activities.set(scheduledId, {
              ...previous,
              state: PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED,
              attempt: nextAttempt,
              lastStartedEventId: 0,
              lastStartedTime: undefined,
              lastFailure: attrs?.failure,
              lastWorkerIdentity: attrs?.identity || previous.lastWorkerIdentity || '',
              lastAttemptCompleteTime: event.eventTime,
              scheduledTime: timestamp(retryAt),
              nextAttemptScheduleTime: waitingForRetry ? timestamp(retryAt) : undefined,
              currentRetryInterval: waitingForRetry ? durationSeconds(Math.max(0, retryAt - lastAttemptCompleteTime)) : undefined,
            });
          }
        } else {
          activities.delete(scheduledId);
          retryPolicies.delete(scheduledId);
          scheduledEventsById?.delete(scheduledId);
        }
      }
    }
    return [...activities.entries()].map(([scheduledEventId, activity]) => {
      const pause = key ? pauses.get(scheduledEventId) : undefined;
      if (!pause?.paused || activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED) return activity;
      const started = activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_STARTED ||
        activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED;
      return {
        ...activity,
        state: started
          ? PendingActivityState.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED
          : PendingActivityState.PENDING_ACTIVITY_STATE_PAUSED,
        paused: true,
        pauseInfo: {
          pauseTime: timestamp(pause.pausedAt),
          manual: { identity: pause.identity, reason: pause.reason },
        },
      };
    });
  }



  activityRuleStartedTime(
    history: Uint8Array[],
    scheduledEventId: number,
    executionState?: ActivityExecutionStateRecord,
    historyIndex?: WorkflowActivityHistoryIndex,
  ): { startedTime: bigint; startedTimePresent: boolean } {
    let lastStarted: Uint8Array | undefined;
    let attemptIsStarted: boolean;
    if (executionState) {
      attemptIsStarted = executionState.state === 'started';
      if (attemptIsStarted && executionState.startedAt === undefined) {
        lastStarted = this.latestActivityStart(history, scheduledEventId, historyIndex);
      }
    } else {
      const state = this.activityAttemptHistoryState(history, scheduledEventId, historyIndex);
      lastStarted = state.latestStarted;
      attemptIsStarted = state.isRunning;
    }
    let startedTime: bigint | undefined;
    if (attemptIsStarted) {
      if (executionState?.startedAt !== undefined) {
        startedTime = BigInt(Math.trunc(executionState.startedAt)) * 1_000_000n;
      } else if (lastStarted) {
        startedTime = timestampNanoseconds(decodeHistoryEvent(lastStarted).eventTime);
      }
    }
    return {
      startedTime: startedTime ?? goZeroTimestampNanoseconds,
      startedTimePresent: startedTime !== undefined,
    };
  }



}
