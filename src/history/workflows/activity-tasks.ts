/**
 * Activity task lifecycle on the worker side: activity task polls and eager activity tasks, the ActivityTaskStarted
 * event, and RespondActivityTaskCompleted/Failed/Canceled and RecordActivityTaskHeartbeat (by token and by ID).
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: started events are built inside the store's task-start transaction; responses verify the activity lease
 * and complete the activity's timeout tasks in the same commit, which fences a concurrently processed timeout. A
 * response that closes the activity invalidates them (activityTerminalTimeoutInvalidation). One that moves it to
 * another attempt (a retry, or a requeue after a pause) appends no events, so the nextEventId check cannot fence
 * it; it replaces them instead (replaceActivityTimeoutsForScheduledEventId), which runs before the commit's new
 * tasks are written, so the next attempt's schedule-to-start timeout and the re-added schedule-to-close timeout
 * (activityScheduleToCloseTimeoutTasks) survive it.
 */
import type { ForwardedPollFields } from '../../transport/internal-request-fields.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type {
  ActivityExecutionPrincipalRecord,
  ActivityExecutionStateRecord,
  ChasmExecutionKey,
  LeasedTask,
  NewTask,
  WorkflowRecord,
  WorkflowTaskCompletionMutation,
} from '../../domain.js';
import { WorkflowHistoryConflictError } from '../../domain.js';
import { monotonicNow } from '../../timers.js';
import type {
  AsyncTaskEligibility,
  AsyncTaskStartTransactionContext,
  TaskInvalidation,
} from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  timestamp,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import {
  historyEventType,
  isOpenWorkflow,
  required,
  taskTokenBytes,
  taskTokenString,
  timestampMilliseconds,
  validateProtobufDuration,
} from '../workflow-service-helpers.js';
import { workerDeploymentPollOptions, workerVersionStampFromCapabilities } from '../deployments/worker-deployment-records.js';
import { chasmActivityMatchingTaskSnapshot, type ChasmActivityState } from '../../chasm/activity.js';
import { parseChasmActivityTaskId, taskIdFromChasmActivityTaskToken } from '../../matching/chasm-activity-task.js';
import type { OnRpcCancelled } from '../../matching/matching-service.js';
import { toActivityTaskQueueResponse } from '../../matching/matching-protocol.js';
import {
  RetryState,
  standaloneActivityWorkflowType,
  truncateWorkflowFailure,
  WorkflowActivityHistoryIndex,
  workflowStartedSerializationContext,
  workflowPayloadMessageSize,
  workflowPayloadSizeExceedsLimit,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import { activityScheduleToCloseTimeoutTasks } from './timeouts.js';

/**
 * Runs an activity outcome again, rebuilt against the new History, when another write committed between its read and
 * its commit: at most three times. The failed commit wrote nothing and left the task leased, and the only earlier
 * write (a failed attempt's heartbeat details) is idempotent.
 */
async function retryHistoryConflicts<T>(work: () => Promise<T>): Promise<T> {
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await work();
    } catch (error) {
      if (attempt >= 3 || !(error instanceof WorkflowHistoryConflictError)) throw error;
    }
  }
}

/** Members of TemporalWorkflowService that ActivityTasks uses; see WorkflowServiceHost. */
export type ActivityTasksHost = Pick<WorkflowServiceHost,
  | 'activityChasmCoordinator' | 'activityLeaseDuration' | 'activityOptionsForAsync' | 'activityPauseRequested' | 'activityRetryPlan' | 'activityTimeoutTasksAsync' | 'applyStandaloneActivityResetAsync' | 'assertRequestTaskNamespace' | 'assertWorkerVersioningWorkflowApisEnabled' | 'asyncStore' | 'canWorkerLeaseTaskAsync' | 'clearPendingActivityResetMutation' | 'deployments' | 'getNamespaceAsync' | 'getStandaloneActivityRecordAsync' | 'historyClient' | 'historyServiceError' | 'key' | 'matchingClient' | 'matchingServiceError' | 'matchingTaskQueue' | 'nextWorkflowTask' | 'observeTaskQueuePoller' | 'observeWorkerBuildIdPoller' | 'pendingActivitiesAsync' | 'pollerScalingDecision' | 'requiredAsyncTaskStartTransaction' | 'requiredTaskStartTransaction' | 'resolveExecutionAsync' | 'retainedActivityExecutionState' | 'scheduledActivityExecutionState' | 'standaloneActivityWorkflowId' | 'taskStartTransactionHistoryView' | 'waitForTask' | 'withPollerScalingDecision' | 'workerBuildIdPollOptions' | 'workerCanStartSessionActivity' | 'workerPollCancellation' | 'workerSessionInfoForPollRequest' | 'workflowActivityResetTasksAsync' | 'workflowRules' | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowTaskScheduledEvent' | 'workflowWrites'
>;

type ActivityByIdRequest = ApiRequest<
  Temporal.api.workflowservice.v1.IRecordActivityTaskHeartbeatByIdRequest |
  Temporal.api.workflowservice.v1.IRespondActivityTaskCompletedByIdRequest |
  Temporal.api.workflowservice.v1.IRespondActivityTaskFailedByIdRequest |
  Temporal.api.workflowservice.v1.IRespondActivityTaskCanceledByIdRequest
>;

type ActivityByIdOutcome =
  | { kind: 'completed'; result?: Temporal.api.common.v1.IPayloads | null | undefined }
  | {
    kind: 'failed';
    failure?: Temporal.api.failure.v1.IFailure | null | undefined;
    lastHeartbeatDetails?: Temporal.api.common.v1.IPayloads | null | undefined;
  }
  | { kind: 'heartbeat'; details?: Temporal.api.common.v1.IPayloads | null | undefined }
  | { kind: 'canceled'; details?: Temporal.api.common.v1.IPayloads | null | undefined };

/** The worker poll an Activity Task is started for, as recorded on its ActivityTaskStarted event. */
export interface ActivityTaskPoll {
  identity: string;
  workerVersionStamp?: ProtoMessage<Temporal.api.common.v1.IWorkerVersionStamp> | undefined;
  requestId: string;
  sessionInfo?: Temporal.api.session.v1.ISessionInfo | undefined;
  workerControlTaskQueue?: string | undefined;
  /** The task is started for the workflow worker that scheduled it (eager execution), not for a poll. */
  eagerExecutionAccepted?: boolean | undefined;
  workerPrincipal?: ActivityExecutionPrincipalRecord | undefined;
}

/** The fields of RespondWorkflowTaskCompleted or StartActivityExecution that eager activity dispatch reads. */
interface EagerActivityRequest {
  identity?: string | null | undefined;
  workerControlTaskQueue?: string | null | undefined;
  deploymentOptions?: Temporal.api.deployment.v1.IWorkerDeploymentOptions | null | undefined;
  deployment?: Temporal.api.deployment.v1.IDeployment | null | undefined;
  workerVersionStamp?: Temporal.api.common.v1.IWorkerVersionStamp | null | undefined;
  workerVersionCapabilities?: Temporal.api.common.v1.IWorkerVersionCapabilities | null | undefined;
}

export class ActivityTasks {
  constructor(private readonly host: ActivityTasksHost) {}

  private async workflowExecutionLimits(namespaceId: string) {
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    return this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(namespace.name);
  }

  private activitySizeLimitFailure(message: string): Temporal.api.failure.v1.IFailure {
    return {
      message,
      serverFailureInfo: { nonRetryable: true },
      failureInfo: 'serverFailureInfo',
    };
  }

  private activityPayloadExceedsLimitForNamespace(namespaceName: string, payloads: unknown): boolean {
    const limits = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(namespaceName);
    return workflowPayloadSizeExceedsLimit(workflowPayloadMessageSize(payloads),
      limits.blobSizeLimitWarnBytes, limits.blobSizeLimitErrorBytes);
  }

  private async activityPayloadExceedsLimit(namespaceId: string, payloads: unknown): Promise<boolean> {
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);
    return this.activityPayloadExceedsLimitForNamespace(namespace.name, payloads);
  }

  private async normalizeActivityFailure(
    namespaceId: string,
    failure: Temporal.api.failure.v1.IFailure | null | undefined,
    lastHeartbeatDetails: Temporal.api.common.v1.IPayloads | null | undefined,
  ): Promise<{
    failure: Temporal.api.failure.v1.IFailure | null | undefined;
    lastHeartbeatDetails: Temporal.api.common.v1.IPayloads | null | undefined;
    responseFailures: Temporal.api.failure.v1.IFailure[];
  }> {
    const limits = await this.workflowExecutionLimits(namespaceId);
    const heartbeatTooLarge = lastHeartbeatDetails != null && workflowPayloadSizeExceedsLimit(
      workflowPayloadMessageSize(lastHeartbeatDetails),
      limits.blobSizeLimitWarnBytes,
      limits.blobSizeLimitErrorBytes,
    );
    const responseFailures: Temporal.api.failure.v1.IFailure[] = heartbeatTooLarge
      ? [this.activitySizeLimitFailure('Heartbeat details exceed size limit.')]
      : [];
    if (failure && workflowPayloadSizeExceedsLimit(
      temporal.api.failure.v1.Failure.encode(failure).finish().byteLength,
      limits.blobSizeLimitWarnBytes,
      limits.blobSizeLimitErrorBytes,
    )) {
      const normalizedFailure: Temporal.api.failure.v1.IFailure = {
        ...this.activitySizeLimitFailure('Failure exceeds size limit.'),
        cause: truncateWorkflowFailure(failure, limits.blobSizeLimitWarnBytes),
      };
      responseFailures.push(normalizedFailure);
      return {
        failure: normalizedFailure,
        lastHeartbeatDetails: heartbeatTooLarge ? undefined : lastHeartbeatDetails,
        responseFailures,
      };
    }
    return {
      failure,
      lastHeartbeatDetails: heartbeatTooLarge ? undefined : lastHeartbeatDetails,
      responseFailures,
    };
  }

  private activityTaskFailedResponse(
    failures: Temporal.api.failure.v1.IFailure[],
  ): Temporal.api.workflowservice.v1.IRespondActivityTaskFailedResponse {
    return failures.length ? { failures } : {};
  }

  async eagerActivityTaskResponses(
    request: EagerActivityRequest,
    record: WorkflowRecord,
    schedules: Array<{ scheduledEventId: number; taskQueue: string }>,
    canceledScheduledEventIds: ReadonlySet<number>,
    standaloneActivityStart = false,
  ): Promise<Array<Record<string, unknown>>> {
    if (!schedules.length || record.status !== 'running') return [];
    const namespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
    if (!namespace) return [];
    if (!this.host.workflowTaskCompletionPaginationConfigProvider
      .activityEagerExecutionEnabledForNamespace(namespace.name)) return [];
    const workerDeploymentOptions = workerDeploymentPollOptions(request);
    const workerVersionStamp = request.workerVersionStamp ?? undefined;
    const buildIdCapabilities = request.workerVersionCapabilities ??
      (workerVersionStamp ? {
        buildId: workerVersionStamp.buildId,
        useVersioning: workerVersionStamp.useVersioning,
      } : undefined);
    const schedulesByQueue = new Map<string, typeof schedules>();
    for (const schedule of schedules) {
      const queueSchedules = schedulesByQueue.get(schedule.taskQueue) ?? [];
      queueSchedules.push(schedule);
      schedulesByQueue.set(schedule.taskQueue, queueSchedules);
    }

    const activityTasks: Array<Record<string, unknown>> = [];
    const workflowKey = this.host.key(record);
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
    for (const [taskQueue, queueSchedules] of schedulesByQueue) {
      const eagerSchedules = queueSchedules.filter(schedule =>
        !canceledScheduledEventIds.has(schedule.scheduledEventId));
      if (!eagerSchedules.length ||
        await this.host.asyncStore.countQueuedTasks(namespace.id, taskQueue, 'activity') !== eagerSchedules.length) continue;
      const scheduledEventIds = new Set(eagerSchedules.map(schedule => schedule.scheduledEventId));
      const canLease: AsyncTaskEligibility = async (task, workflow, transaction) => {
        if (task.kind !== 'activity' || !scheduledEventIds.has(task.scheduledEventId) ||
          workflow.namespaceId !== workflowKey.namespaceId || workflow.workflowId !== workflowKey.workflowId ||
          workflow.runId !== workflowKey.runId) return false;
        const store = this.host.requiredAsyncTaskStartTransaction(transaction);
        const history = await this.host.taskStartTransactionHistoryView(store, workflow);
        const canceled = history.some(data =>
          historyEventType(data) === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED &&
          Number(eventAttributes(data, 'activityTaskCancelRequestedEventAttributes')?.scheduledEventId ?? 0) === task.scheduledEventId,
        );
        if (workflow.status !== 'running' || canceled || await this.host.workflowRules.applyActivityStartRulesAsync(
          namespace.id, task, workflow, transaction, undefined, undefined, history,
        ) ||
          (await store.getActivityPause(this.host.key(workflow), task.scheduledEventId))?.paused) return false;
        return this.host.canWorkerLeaseTaskAsync(namespace.id, task, workflow, workerDeploymentOptions,
          buildIdCapabilities, taskQueue, taskQueueType, transaction);
      };
      while (scheduledEventIds.size > 0) {
        const leased = await this.host.asyncStore.leaseTaskAndAppendHistory(
          namespace.id,
          taskQueue,
          'activity',
          `eager:${randomUUID()}`,
          async (task, workflow, transaction) => {
            const store = this.host.requiredAsyncTaskStartTransaction(transaction);
            const scheduled = (workflow ? await this.host.taskStartTransactionHistoryView(store, workflow) : await store.listHistory(task))
              .find(data => historyEventId(data) === task.scheduledEventId);
            const attrs = scheduled ? eventAttributes(scheduled, 'activityTaskScheduledEventAttributes') : undefined;
            return this.host.activityLeaseDuration(attrs && workflow
              ? await this.host.activityOptionsForAsync(workflow, task.scheduledEventId, attrs,
                await this.host.taskStartTransactionHistoryView(store, workflow), store)
              : attrs);
          },
          (task, workflow, eventId, now, transaction) => this.buildActivityTaskStartedEventAsync(
            task, workflow, eventId, now, transaction, {
              identity: String(request.identity ?? ''),
              workerVersionStamp,
              requestId: randomUUID(),
              workerControlTaskQueue: String(request.workerControlTaskQueue ?? ''),
              eagerExecutionAccepted: standaloneActivityStart,
            }),
          canLease,
          true,
          {
            fairnessEnabled: this.host.workflowTaskCompletionPaginationConfigProvider
              .fairnessEnabledForTaskQueue(namespace.name, taskQueue, taskQueueType),
            fairnessPassDither: this.host.workflowTaskCompletionPaginationConfigProvider
              .fairnessPassDitherForTaskQueue(namespace.name, taskQueue, taskQueueType),
          },
        );
        if (!leased) break;
        scheduledEventIds.delete(leased.task.scheduledEventId);
        activityTasks.push(await this.activityTaskPollResponse(leased, namespace.name));
      }
    }
    return activityTasks;
  }


  async buildActivityTaskStartedEventAsync(
    task: LeasedTask,
    workflow: WorkflowRecord,
    eventId: number,
    now: number,
    transaction: AsyncTaskStartTransactionContext,
    poll: ActivityTaskPoll,
  ): Promise<{
    eventData: Uint8Array;
    tasks: NewTask[];
    deferHistoryEvent: true;
    startedEventId: 0;
    activityExecutionStateUpdate: ActivityExecutionStateRecord;
  }> {
    const {
      identity, workerVersionStamp, requestId, sessionInfo, workerControlTaskQueue = '',
      eagerExecutionAccepted = false, workerPrincipal,
    } = poll;
    if (workflow.status !== 'running') {
      throw new RpcError(status.FAILED_PRECONDITION,
        workflow.status === 'paused' ? 'Workflow execution is paused' : 'Workflow execution is closed');
    }
    const pause = await transaction.getActivityPause(this.host.key(workflow), task.scheduledEventId);
    if (pause?.resetAttempts) await transaction.setActivityPause({ ...pause, resetAttempts: false, updatedAt: now });
    const storedExecution = await transaction.getActivityExecutionState(this.host.key(workflow), task.scheduledEventId);
    const previousExecution = pause?.resetAttempts ? undefined : storedExecution;
    // Matching leases can be handed off repeatedly without starting an activity.
    const activityAttempt = Math.max(1, previousExecution?.attempt ?? 1);
    const history = await this.host.taskStartTransactionHistoryView(transaction, workflow);
    const scheduled = history.find(data => historyEventId(data) === task.scheduledEventId);
    const attrs = scheduled ? eventAttributes(scheduled, 'activityTaskScheduledEventAttributes') : undefined;
    if (!this.host.workerCanStartSessionActivity(workflow, history, attrs ?? {}, sessionInfo)) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'session activity is waiting for a session worker to bind the workflow');
    }
    const options = attrs
      ? await this.host.activityOptionsForAsync(workflow, task.scheduledEventId, attrs, history, transaction)
      : undefined;
    const scheduledAt = scheduled ? timestampMilliseconds(decodeHistoryEvent(scheduled).eventTime) : task.availableAt ?? now;
    const currentAttemptScheduledTime = previousExecution?.nextAttemptScheduleTime ?? task.availableAt ?? scheduledAt;
    const timeoutTasks: NewTask[] = [];
    const startToCloseMs = durationMilliseconds(options?.startToCloseTimeout);
    if (startToCloseMs > 0) timeoutTasks.push({
      ...this.host.key(workflow), kind: 'timeout', taskQueue: '',
      scheduledEventId: task.scheduledEventId,
      triggerEventId: eventId,
      timeoutType: 'activity-start-to-close',
      availableAt: now + startToCloseMs,
      attempt: activityAttempt - 1, triggerAttempt: activityAttempt - 1,
    });
    const heartbeatMs = durationMilliseconds(options?.heartbeatTimeout);
    if (heartbeatMs > 0) timeoutTasks.push({
      ...this.host.key(workflow), kind: 'timeout', taskQueue: '',
      scheduledEventId: task.scheduledEventId,
      triggerEventId: eventId,
      timeoutType: 'activity-heartbeat',
      availableAt: now + heartbeatMs,
      attempt: activityAttempt - 1, triggerAttempt: activityAttempt - 1,
    });
    return {
      eventData: new Uint8Array(),
      tasks: timeoutTasks,
      deferHistoryEvent: true,
      startedEventId: 0,
      activityExecutionStateUpdate: {
        ...this.host.key(workflow),
        scheduledEventId: task.scheduledEventId,
        attempt: activityAttempt,
        state: 'started',
        startedAt: now,
        identity,
        requestId,
        ...(storedExecution?.startedByPrincipal
          ? { startedByPrincipal: storedExecution.startedByPrincipal } : {}),
        ...(storedExecution?.closedByPrincipal
          ? { closedByPrincipal: storedExecution.closedByPrincipal } : {}),
        lastWorkerPrincipal: workerPrincipal ??
          (eagerExecutionAccepted ? previousExecution?.startedByPrincipal : undefined) ?? null,
        ...(eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
        ...(workerVersionStamp ? { workerVersion: workerVersionStamp } : {}),
        ...(previousExecution?.lastFailure ? { lastFailure: previousExecution.lastFailure } : {}),
        ...(previousExecution?.lastWorkerIdentity ? { lastWorkerIdentity: previousExecution.lastWorkerIdentity } : {}),
        ...(previousExecution?.lastStartedTime !== undefined
          ? { lastStartedTime: previousExecution.lastStartedTime } : {}),
        ...(previousExecution?.lastAttemptCompleteTime !== undefined
          ? { lastAttemptCompleteTime: previousExecution.lastAttemptCompleteTime } : {}),
        ...(workerControlTaskQueue ? {
          workerControlTaskQueue,
          workerTaskToken: task.taskToken,
        } : {}),
        currentAttemptScheduledTime,
      },
    };
  }

  async activityTaskPollResponse(
    leased: { task: LeasedTask; workflow: WorkflowRecord; eventId: number },
    namespaceName: string,
  ): Promise<Record<string, unknown>> {
    const history = await this.host.asyncStore.listHistory(leased.task);
    const scheduledEvent = history.find(data => historyEventId(data) === leased.task.scheduledEventId);
    const startedEvent = history.find(data => historyEventId(data) === leased.eventId);
    const attrs = scheduledEvent ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
    const options = attrs
      ? await this.host.activityOptionsForAsync(leased.workflow, leased.task.scheduledEventId, attrs, history)
      : attrs;
    const scheduledTime = scheduledEvent ? decodeHistoryEvent(scheduledEvent).eventTime : timestamp(leased.task.availableAt ?? Date.now());
    const heartbeat = await this.host.asyncStore.getActivityHeartbeat(this.host.key(leased.workflow), leased.task.scheduledEventId);
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(leased.workflow), leased.task.scheduledEventId);
    const propagatedNexusSerializationContext = leased.workflow.workflowType === standaloneActivityWorkflowType
      ? workflowStartedSerializationContext(history) : undefined;
    return {
      taskToken: taskTokenBytes(leased.task.taskToken),
      workflowNamespace: namespaceName,
      workflowType: { name: leased.workflow.workflowType },
      workflowExecution: { workflowId: leased.workflow.workflowId, runId: leased.workflow.runId },
      scheduledEventId: leased.workflow.workflowType === standaloneActivityWorkflowType
        ? 0 : leased.task.scheduledEventId,
      activityType: attrs?.activityType ?? { name: '' },
      activityId: attrs?.activityId ?? '',
      header: attrs?.header,
      input: attrs?.input,
      scheduledTime,
      currentAttemptScheduledTime: timestamp(executionState?.currentAttemptScheduledTime ??
        (scheduledEvent ? timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime) : leased.task.availableAt ?? Date.now())),
      startedTime: executionState?.state === 'started' && executionState.startedAt !== undefined
        ? timestamp(executionState.startedAt)
        : startedEvent ? decodeHistoryEvent(startedEvent).eventTime : timestamp(),
      attempt: Math.max(1, executionState?.attempt ?? 1),
      scheduleToCloseTimeout: options?.scheduleToCloseTimeout,
      startToCloseTimeout: options?.startToCloseTimeout,
      heartbeatTimeout: options?.heartbeatTimeout,
      heartbeatDetails: heartbeat ? temporal.api.common.v1.Payloads.decode(heartbeat.details) : undefined,
      retryPolicy: options?.retryPolicy,
      ...(executionState?.lastFailure ? { lastFailure: executionState.lastFailure } : {}),
      priority: options?.priority,
      activityRunId: leased.task.runId,
      pollerGroupInfos: [],
      ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
    };
  }

  activityStartedEventFromExecutionState(
    state: ActivityExecutionStateRecord,
    eventId: number,
  ): Uint8Array {
    return historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
      'activityTaskStartedEventAttributes', {
        scheduledEventId: state.scheduledEventId,
        identity: state.identity ?? '',
        requestId: state.requestId ?? '',
        attempt: state.attempt,
        ...(state.workerVersion ? { workerVersion: state.workerVersion } : {}),
        ...(state.lastFailure ? { lastFailure: state.lastFailure } : {}),
      }, state.startedAt ?? Date.now());
  }

  async pollActivityTaskQueue(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollActivityTaskQueueRequest> & ForwardedPollFields,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    this.host.assertWorkerVersioningWorkflowApisEnabled(namespace.name, this.host.workerBuildIdPollOptions(request));
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const sessionInfo = this.host.workerSessionInfoForPollRequest(request);
    const pollStartedAt = monotonicNow();
    if (this.host.matchingClient) {
      try {
        return await this.host.matchingClient.pollActivityTaskQueue(namespace.id, request, cancelled, onCancelled, workerPrincipal);
      } catch (error) {
        throw this.host.matchingServiceError(error);
      }
    }
    const identity = request.identity || randomUUID();
    const cancellationIdentity = String(request.matchingPollerId || identity);
    const pollCancelled = this.host.workerPollCancellation(namespace.id, taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, cancellationIdentity, cancelled,
      String(request.workerInstanceKey ?? ''));
    const deploymentOptions = workerDeploymentPollOptions(request);
    const buildIdCapabilities = this.host.workerBuildIdPollOptions(request);
    await this.host.observeTaskQueuePoller(namespace.id, taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, identity, request);
    const canLease: AsyncTaskEligibility = async (task, workflow, transaction) => {
      if (workflow.status !== 'running') return false;
      const store = this.host.requiredAsyncTaskStartTransaction(transaction);
      const history = await this.host.taskStartTransactionHistoryView(store, workflow);
      const scheduled = history.find(data => historyEventId(data) === task.scheduledEventId);
      const attrs = scheduled ? eventAttributes(scheduled, 'activityTaskScheduledEventAttributes') : undefined;
      if (!this.host.workerCanStartSessionActivity(workflow, history, attrs ?? {}, sessionInfo)) return false;
      return !await this.host.workflowRules.applyActivityStartRulesAsync(
        namespace.id, task, workflow, transaction, undefined, undefined, history,
      ) &&
      !(await store.getActivityPause(this.host.key(workflow), task.scheduledEventId))?.paused &&
      await this.host.canWorkerLeaseTaskAsync(
        namespace.id, task, workflow, deploymentOptions, buildIdCapabilities, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
        transaction,
      );
    };
    await this.host.deployments.observeWorkerDeploymentPoller(namespace.id, deploymentOptions,
      taskQueue, temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, identity, String(request.workerInstanceKey ?? ''));
    await this.host.observeWorkerBuildIdPoller(namespace.id, buildIdCapabilities,
      taskQueue, temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, identity, String(request.workerInstanceKey ?? ''));
    const leased = await this.host.waitForTask(namespace.id, taskQueue, 'activity', identity, pollCancelled,
      (task, workflow, eventId, now, transaction) => this.buildActivityTaskStartedEventAsync(
        task, workflow, eventId, now, transaction, {
          identity,
          workerVersionStamp: workerVersionStampFromCapabilities(buildIdCapabilities),
          requestId: randomUUID(),
          sessionInfo,
          workerControlTaskQueue: String(request.workerControlTaskQueue ?? ''),
          eagerExecutionAccepted: false,
          workerPrincipal,
        }),
      async (task, workflow, transaction) => {
        const store = this.host.requiredAsyncTaskStartTransaction(transaction);
        const history = workflow ? await this.host.taskStartTransactionHistoryView(store, workflow) : await store.listHistory(task);
        const scheduled = history.find(data => historyEventId(data) === task.scheduledEventId);
        const attrs = scheduled ? eventAttributes(scheduled, 'activityTaskScheduledEventAttributes') : undefined;
        const options = attrs && workflow
          ? await this.host.activityOptionsForAsync(workflow, task.scheduledEventId, attrs, history, store)
          : attrs;
        return this.host.activityLeaseDuration(options);
      },
      canLease,
    );
    if (!leased) {
      await this.host.pollerScalingDecision(namespace.id, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, request, pollStartedAt, ['activity']);
      return {};
    }
    if (this.host.historyClient) {
      try {
        const response = await this.host.historyClient.recordActivityTaskStarted({
          namespaceId: namespace.id,
          workflowExecution: { workflowId: leased.task.workflowId, runId: leased.task.runId },
          scheduledEventId: leased.task.scheduledEventId,
          requestId: randomUUID(),
          pollRequest: request,
          taskToken: Buffer.from(leased.task.taskToken, 'base64url'),
          taskId: leased.task.id,
          attempt: leased.task.attempt,
          leaseUntil: leased.task.leaseUntil,
          taskRevision: leased.task.matchingTaskRevision,
        });
        return this.host.withPollerScalingDecision(
          toActivityTaskQueueResponse(response),
          await this.host.pollerScalingDecision(namespace.id, taskQueue,
            temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, request, pollStartedAt, ['activity'], true),
        );
      } catch (error) {
        await this.host.matchingTaskQueue?.releaseTask(leased.task.id, leased.task.taskToken);
        throw this.host.historyServiceError(error);
      }
    }
    return this.host.withPollerScalingDecision(
      await this.activityTaskPollResponse(leased, namespace.name),
      await this.host.pollerScalingDecision(namespace.id, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY, request, pollStartedAt, ['activity'], true),
    );
  }

  private async chasmActivityTaskForToken(
    token: string,
    request: { namespace?: string | null | undefined },
    allowClosed = false,
  ): Promise<{
    ref: NonNullable<ReturnType<typeof parseChasmActivityTaskId>>;
    key: ChasmExecutionKey;
    state: ChasmActivityState;
  } | undefined> {
    const taskId = taskIdFromChasmActivityTaskToken(token);
    if (!taskId || !this.host.activityChasmCoordinator) return undefined;
    const ref = parseChasmActivityTaskId(taskId);
    if (!ref) return undefined;
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    if (namespace.id !== ref.namespaceId) {
      throw new RpcError(status.NOT_FOUND, 'Activity task token is unknown or expired');
    }
    const key = this.host.activityChasmCoordinator.executionKey(ref);
    const state = await this.host.activityChasmCoordinator.taskState(ref);
    const closed = Boolean(state && this.isActivityStateTerminal(state));
    if (!state || state.attempt !== ref.attempt || state.matchingTaskGeneration !== ref.generation ||
      state.workerTaskToken !== token || (closed && !allowClosed) || (!closed &&
        state.status !== 'started' && state.status !== 'cancel-requested' && state.status !== 'pause-requested' &&
        state.status !== 'reset-requested')) {
      throw new RpcError(status.NOT_FOUND, 'Activity task token is unknown or expired');
    }
    return { ref, key, state };
  }

  async removeChasmActivityMatchingTask(
    state: ChasmActivityState,
  ): Promise<void> {
    if (!this.host.matchingClient) return;
    await this.host.matchingClient.syncTaskQueueTask(
      chasmActivityMatchingTaskSnapshot(state, 1, 'completed', 2),
    );
  }

  private isActivityStateTerminal(state: ChasmActivityState): boolean {
    return ['completed', 'failed', 'canceled', 'terminated', 'timed-out'].includes(state.status);
  }

  /**
   * Invalidation for a commit that closes an activity. Completing the activity's timeout tasks in
   * the same transaction fences the timer loop: a timeout task it already leased can no longer
   * commit, so a timeout processed concurrently with the completion cannot schedule a retry and
   * run the activity again. New tasks of the closing commit are workflow tasks, never timeouts
   * for this scheduled event, so they are not affected.
   */
  private activityTerminalTimeoutInvalidation(scheduledEventId: number): TaskInvalidation {
    return { kind: 'timeout', scheduledEventId, includeQueued: true };
  }

  async respondActivityTaskCompleted(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskCompletedRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const chasmTask = await this.chasmActivityTaskForToken(token, request, true);
    if (chasmTask) {
      if (this.isActivityStateTerminal(chasmTask.state)) return {};
      if (await this.activityPayloadExceedsLimit(chasmTask.key.namespaceId, request.result)) {
        const failure = this.activitySizeLimitFailure('Complete result exceeds size limit.');
        await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
          type: 'failed',
          now: Date.now(),
          failure: failure as Record<string, unknown>,
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
        await this.removeChasmActivityMatchingTask(chasmTask.state);
        return {};
      }
      const principal = workerPrincipal;
      await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
        type: 'completed',
        now: Date.now(),
        result: request.result,
        ...(principal ? { principal } : {}),
      });
      await this.removeChasmActivityMatchingTask(chasmTask.state);
      return {};
    }
    const task = await this.host.asyncStore.getTaskByToken(token);
    if (!task || task.kind !== 'activity') throw new RpcError(status.NOT_FOUND, 'Activity task token is unknown or expired');
    await this.host.assertRequestTaskNamespace(request, task);
    // From reading the run through the commit, one cycle at a time per workflow in this process (see
    // WorkflowWriteSerializer), so a signal burst does not make the commit conflict; a task start, which the
    // serializer cannot cover, or another process can still commit first, and then the outcome is rebuilt.
    return this.host.workflowWrites.run(task, () => retryHistoryConflicts(() => this.respondActivityTaskCompletedLeased(request, token, task, workerPrincipal)));
  }

  private async respondActivityTaskCompletedLeased(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskCompletedRequest>,
    token: string,
    task: LeasedTask,
    workerPrincipal: ActivityExecutionPrincipalRecord | undefined,
  ): Promise<unknown> {
    const record = await this.host.asyncStore.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    if (await this.activityPayloadExceedsLimit(record.namespaceId, request.result)) {
      return this.respondActivityTaskFailedLeased(
        { ...request, failure: this.activitySizeLimitFailure('Complete result exceeds size limit.') } as
          unknown as ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskFailedRequest>,
        token,
        task,
        workerPrincipal,
      );
    }
    const history = await this.host.asyncStore.listHistory(task);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), task.scheduledEventId);
    const legacyStarted = !executionState ? activityHistoryIndex.latestActivityStart(task.scheduledEventId) : undefined;
    const legacyStartedIsCurrent = Boolean(legacyStarted && activityHistoryIndex.isAttemptRunning(task.scheduledEventId));
    const startedEvent = executionState?.state === 'started'
      ? this.activityStartedEventFromExecutionState(executionState, record.nextEventId)
      : undefined;
    const startedEventId = startedEvent ? record.nextEventId
      : legacyStartedIsCurrent ? historyEventId(legacyStarted!) : 0;
    const eventId = record.nextEventId + (startedEvent ? 1 : 0);
    const event = historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, 'activityTaskCompletedEventAttributes', {
      result: request.result,
      scheduledEventId: task.scheduledEventId,
      startedEventId,
      identity: request.identity ?? '',
      workerVersion: request.workerVersion,
    });
    const tasks = this.host.nextWorkflowTask(record, history, record, eventId + 1);
    const events = tasks.length
      ? [...(startedEvent ? [startedEvent] : []), event,
        await this.host.workflowTaskScheduledEvent(eventId + 1, record)]
      : [...(startedEvent ? [startedEvent] : []), event];
    const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, events, {
      newTasks: tasks,
      status: record.workflowType === standaloneActivityWorkflowType ? 'completed' : undefined,
      invalidateTasks: this.activityTerminalTimeoutInvalidation(task.scheduledEventId),
      queryCompletions: [],
      activityExecutionStateUpdate: record.workflowType === standaloneActivityWorkflowType
        ? this.host.retainedActivityExecutionState(record, task.scheduledEventId, executionState, {
          closedByPrincipal: workerPrincipal,
          lastWorkerPrincipal: workerPrincipal ?? null,
        })
        : null,
      mutation: {
        clearActivityExecutionRequestData: {
          requestType: 'reset-pending',
          requestId: String(task.scheduledEventId),
        },
      },
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
    return {};
  }

  async respondActivityTaskCompletedById(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskCompletedByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const activityId = required(request.activityId, 'activityId');
    const workflowId = String(request.workflowId ?? '');
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const resultTooLarge = this.activityPayloadExceedsLimitForNamespace(namespace.name, request.result);
    if (this.host.activityChasmCoordinator &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const native = await this.host.activityChasmCoordinator.lookup(
        namespace.id,
        activityId,
        String(request.runId ?? '') || undefined,
      );
      if (native) {
        if (this.isActivityStateTerminal(native.state)) {
          throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
        }
        const key = this.host.activityChasmCoordinator.executionKey({
          namespaceId: namespace.id,
          activityId,
          runId: native.execution.runId,
        });
        if (resultTooLarge) {
          await this.host.activityChasmCoordinator.transition(key, {
            type: 'failed',
            now: Date.now(),
            failure: this.activitySizeLimitFailure('Complete result exceeds size limit.') as Record<string, unknown>,
            ...(workerPrincipal ? { principal: workerPrincipal } : {}),
          });
          await this.removeChasmActivityMatchingTask(native.state);
          return {};
        }
        await this.host.activityChasmCoordinator.transition(key, {
          type: 'completed',
          now: Date.now(),
          result: request.result,
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
        await this.removeChasmActivityMatchingTask(native.state);
        return {};
      }
    }

    const sizeLimitFailure = resultTooLarge
      ? this.activitySizeLimitFailure('Complete result exceeds size limit.') : undefined;
    return this.resolveActivityById(request, activityId, workflowId, workerPrincipal,
      sizeLimitFailure
        ? { kind: 'failed', failure: sizeLimitFailure }
        : { kind: 'completed', result: request.result });
  }

  private async resolveActivityById(
    request: ActivityByIdRequest,
    activityId: string,
    workflowId: string,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
    outcome: ActivityByIdOutcome = { kind: 'completed' },
  ): Promise<unknown> {
    const resolvedRecord = workflowId && workflowId !== this.host.standaloneActivityWorkflowId(activityId)
      ? (await this.host.resolveExecutionAsync({
        namespace: request.namespace,
        execution: { workflowId, runId: String(request.runId ?? '') },
      })).record
      : await this.host.getStandaloneActivityRecordAsync({
        namespace: request.namespace,
        activityId,
        runId: request.runId,
      });
    return this.host.workflowWrites.run(resolvedRecord, () => this.resolveActivityByIdWithRecord(
      resolvedRecord, request, activityId, workflowId, workerPrincipal, outcome,
    ));
  }

  private async resolveActivityByIdWithRecord(
    resolvedRecord: WorkflowRecord,
    request: ActivityByIdRequest,
    activityId: string,
    workflowId: string,
    workerPrincipal: ActivityExecutionPrincipalRecord | undefined,
    outcome: ActivityByIdOutcome,
  ): Promise<unknown> {
    const key = this.host.key(resolvedRecord);

    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record || !isOpenWorkflow(record.status)) {
        throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
      }
      const history = await this.host.asyncStore.listHistory(key);
      const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
      const pendingActivity = (await this.host.pendingActivitiesAsync(history, key))
        .find(activity => String(activity.activityId ?? '') === activityId);
      if (!pendingActivity) {
        throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
      }
      const scheduledEventId = Number(pendingActivity.scheduledEventId ?? 0);
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
      }
      const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
      const legacyStarted = !executionState ? activityHistoryIndex.latestActivityStart(scheduledEventId) : undefined;
      const legacyStartedIsCurrent = Boolean(legacyStarted &&
        activityHistoryIndex.isAttemptRunning(scheduledEventId));
      if (outcome.kind === 'heartbeat') {
        if (executionState?.state !== 'started' && !legacyStartedIsCurrent) {
          throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
        }
        if (await this.activityPayloadExceedsLimit(record.namespaceId, outcome.details)) {
          await this.resolveActivityById(request, activityId, workflowId, workerPrincipal, {
            kind: 'failed',
            failure: this.activitySizeLimitFailure('Heartbeat details exceed size limit.'),
          });
          return { cancelRequested: true, activityPaused: false, activityReset: false };
        }
        const details = temporal.api.common.v1.Payloads.encode(
          temporal.api.common.v1.Payloads.create(outcome.details ?? { payloads: [] }),
        ).finish();
        const currentPrincipal = workerPrincipal ?? null;
        const previousPrincipal = executionState?.lastWorkerPrincipal ?? undefined;
        const updatePrincipal = record.workflowType === standaloneActivityWorkflowType && executionState &&
          (previousPrincipal?.type !== currentPrincipal?.type ||
            previousPrincipal?.nameAtWriteTime !== currentPrincipal?.nameAtWriteTime);
        const heartbeatResult = await this.host.asyncStore.appendSignalHistory(
          key,
          record.nextEventId,
          [],
          [],
          undefined,
          undefined,
          undefined,
          {
            ...(record.stateTransitionCount === undefined ? {} : {
              expectedStateTransitionCount: record.stateTransitionCount,
            }),
            activityHeartbeatUpdate: {
              scheduledEventId,
              details,
              updatedAt: Date.now(),
            },
            ...(updatePrincipal && executionState ? {
              activityExecutionStateUpdate: {
                ...executionState,
                lastWorkerPrincipal: currentPrincipal,
              },
            } : {}),
          },
        );
        if (heartbeatResult === 'retry') continue;
        const cancelRequested = activityHistoryIndex.hasCancelRequest(scheduledEventId);
        const activityReset = !cancelRequested && await this.host.asyncStore.hasActivityExecutionRequest(
          key, 'reset-pending', String(scheduledEventId),
        );
        const activityPaused = record.workflowType === standaloneActivityWorkflowType
          ? record.status === 'paused'
          : Boolean((await this.host.asyncStore.getActivityPause(key, scheduledEventId))?.paused);
        return { cancelRequested, activityPaused, activityReset };
      }
      const scheduledEvent = activityHistoryIndex.scheduledEvent(scheduledEventId);
      const scheduled = scheduledEvent
        ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
      const standalone = record.workflowType === standaloneActivityWorkflowType;
      const pause = outcome.kind === 'failed' && !standalone
        ? await this.host.asyncStore.getActivityPause(key, scheduledEventId) : undefined;
      const options = outcome.kind === 'failed' && scheduled
        ? await this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history) : undefined;
      const normalizedFailure = outcome.kind === 'failed'
        ? await this.normalizeActivityFailure(record.namespaceId, outcome.failure, outcome.lastHeartbeatDetails)
        : undefined;
      const failure = normalizedFailure?.failure;
      const cancelRequested = activityHistoryIndex.hasCancelRequest(scheduledEventId);
      const resetAttemptCount = Boolean(pause?.resetAttempts);
      const attemptForRetry = resetAttemptCount ? 1
        : Math.max(1, Number(executionState?.attempt ?? pendingActivity.attempt ?? 1));
      const lastAttemptCompleteTime = Date.now();
      const scheduleTime = scheduledEvent
        ? timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime)
        : record.startTime;
      const scheduleToCloseTimeout = durationMilliseconds(options?.scheduleToCloseTimeout);
      const retryExpirationTime = scheduleToCloseTimeout > 0 ? scheduleTime + scheduleToCloseTimeout : undefined;
      const retryPlan = normalizedFailure
        ? this.host.activityRetryPlan(
          options?.retryPolicy,
          attemptForRetry,
          failure ?? undefined,
          cancelRequested,
          lastAttemptCompleteTime,
          retryExpirationTime,
        )
        : undefined;
      // As in Temporal, completing an attempt that never started records a started event first.
      const startedEvent = executionState?.state === 'started'
        ? this.activityStartedEventFromExecutionState(executionState, record.nextEventId)
        : legacyStartedIsCurrent || outcome.kind === 'canceled'
          ? undefined
          : historyEvent(record.nextEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED, 'activityTaskStartedEventAttributes', {
            scheduledEventId,
            identity: request.identity ?? '',
            requestId: '',
            attempt: Math.max(1, Number(executionState?.attempt ?? pendingActivity.attempt ?? 1)),
            ...(executionState?.lastFailure ? { lastFailure: executionState.lastFailure } : {}),
          });
      const startedEventId = startedEvent ? record.nextEventId
        : legacyStartedIsCurrent ? historyEventId(legacyStarted!) : 0;
      const eventId = record.nextEventId + (startedEvent ? 1 : 0);
      const latestCancelRequestedEvent = activityHistoryIndex.latestActivityCancelRequestedEvent(scheduledEventId);
      const event = outcome.kind === 'failed'
        ? historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
          'activityTaskFailedEventAttributes', {
            failure,
            scheduledEventId,
            startedEventId,
            identity: request.identity ?? '',
            retryState: retryPlan?.retryState ?? RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE,
            workerVersion: 'workerVersion' in request ? request.workerVersion : undefined,
            cause: 'cause' in request ? request.cause ?? 0 : 0,
          })
        : outcome.kind === 'canceled'
          ? historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
            'activityTaskCanceledEventAttributes', {
              details: outcome.details,
              latestCancelRequestedEventId: latestCancelRequestedEvent ? historyEventId(latestCancelRequestedEvent) : 0,
              scheduledEventId,
              startedEventId,
              identity: request.identity ?? '',
            })
          : historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
            'activityTaskCompletedEventAttributes', {
              result: outcome.result,
              scheduledEventId,
              startedEventId,
              identity: request.identity ?? '',
            });

      if (outcome.kind === 'failed' && normalizedFailure && retryPlan) {
        const heartbeatUpdate = normalizedFailure.lastHeartbeatDetails
          ? {
            scheduledEventId,
            details: temporal.api.common.v1.Payloads.encode(
              temporal.api.common.v1.Payloads.create(normalizedFailure.lastHeartbeatDetails),
            ).finish(),
            updatedAt: Date.now(),
          }
          : undefined;

        if (!cancelRequested) {
          const pendingReset = await this.host.asyncStore.getActivityExecutionRequestData(
            key, 'reset-pending', String(scheduledEventId),
          );
          if (pendingReset) {
            if (standalone) {
              if (heartbeatUpdate) {
                const heartbeatResult = await this.host.asyncStore.appendSignalHistory(
                  key,
                  record.nextEventId,
                  [],
                  [],
                  undefined,
                  undefined,
                  undefined,
                  { activityHeartbeatUpdate: heartbeatUpdate },
                );
                if (heartbeatResult === 'retry') continue;
              }
              await this.host.applyStandaloneActivityResetAsync(record, history, scheduledEventId, pendingReset,
                [...(startedEvent ? [startedEvent] : []), event], undefined, workerPrincipal ?? null);
              return this.activityTaskFailedResponse(normalizedFailure.responseFailures);
            }
            if (isOpenWorkflow(record.status)) {
              const resetPlan = await this.host.workflowActivityResetTasksAsync(
                record, history, scheduledEventId, pendingReset, record.nextEventId, true,
              );
              const resetResult = await this.host.asyncStore.appendSignalHistory(
                key,
                record.nextEventId,
                [],
                resetPlan.tasks,
                undefined,
                undefined,
                undefined,
                {
                  ...this.host.clearPendingActivityResetMutation(scheduledEventId),
                  replaceActivityTasksForScheduledEventId: scheduledEventId,
                  replaceActivityTimeoutsForScheduledEventId: scheduledEventId,
                  activityExecutionStateUpdate: resetPlan.activityExecutionStateUpdate,
                  ...(resetPlan.activityPauseUpdate ? { activityPauseUpdate: resetPlan.activityPauseUpdate } : {}),
                  ...(resetPlan.clearActivityHeartbeatScheduledEventId === undefined ? {} : {
                    clearActivityHeartbeatScheduledEventId: resetPlan.clearActivityHeartbeatScheduledEventId,
                  }),
                  ...(resetPlan.clearScheduledActivityOptionsScheduledEventId === undefined ? {} : {
                    clearScheduledActivityOptionsScheduledEventId: resetPlan.clearScheduledActivityOptionsScheduledEventId,
                  }),
                  ...(heartbeatUpdate ? { activityHeartbeatUpdate: heartbeatUpdate } : {}),
                },
              );
              if (resetResult === 'retry') continue;
              return this.activityTaskFailedResponse(normalizedFailure.responseFailures);
            }
          }
        }

        const retryRuleMutation: WorkflowTaskCompletionMutation = {};
        if (!standalone && isOpenWorkflow(record.status) &&
          retryPlan.retryState === RetryState.RETRY_STATE_IN_PROGRESS) {
          await this.host.workflowRules.applyActivityStartRulesAsync(record.namespaceId, {
            scheduledEventId,
            attempt: attemptForRetry,
            availableAt: retryPlan.retryAt,
          }, record, undefined, {
            activityStatus: 'Started',
            backoffInterval: Math.max(0, retryPlan.retryAt - lastAttemptCompleteTime),
          }, retryRuleMutation, history);
        }
        if (isOpenWorkflow(record.status) && retryPlan.retryState === RetryState.RETRY_STATE_IN_PROGRESS) {
          const retryTasks: NewTask[] = [{
            ...key,
            kind: 'activity',
            taskQueue: options?.taskQueue?.name ?? String(scheduled?.taskQueue?.name ?? record.taskQueue),
            scheduledEventId,
            availableAt: retryPlan.retryAt,
            attempt: attemptForRetry,
          }];
          const scheduleToStartMs = durationMilliseconds(options?.scheduleToStartTimeout);
          if (scheduleToStartMs > 0) retryTasks.push({
            ...key,
            kind: 'timeout',
            taskQueue: '',
            scheduledEventId,
            triggerEventId: record.nextEventId,
            timeoutType: 'activity-schedule-to-start',
            availableAt: retryPlan.retryAt + scheduleToStartMs,
            attempt: attemptForRetry,
            triggerAttempt: attemptForRetry,
          });
          retryTasks.push(...activityScheduleToCloseTimeoutTasks(record, scheduledEventId, scheduledEvent,
            options?.scheduleToCloseTimeout, options?.startDelay));
          const saved = await this.host.asyncStore.appendSignalHistory(
            key,
            record.nextEventId,
            [],
            retryTasks,
            standalone && this.host.activityPauseRequested(history) ? 'paused' : undefined,
            undefined,
            undefined,
            {
              replaceActivityTasksForScheduledEventId: scheduledEventId,
              replaceActivityTimeoutsForScheduledEventId: scheduledEventId,
              activityExecutionStateUpdate: {
                ...key,
                scheduledEventId,
                attempt: attemptForRetry + 1,
                state: 'scheduled',
                ...(executionState?.startedByPrincipal
                  ? { startedByPrincipal: executionState.startedByPrincipal } : {}),
                lastWorkerPrincipal: workerPrincipal ?? null,
                ...(failure ? { lastFailure: failure as Record<string, unknown> } : {}),
                lastWorkerIdentity: executionState?.identity ?? String(request.identity ?? ''),
                ...(executionState?.startedAt !== undefined ? { lastStartedTime: executionState.startedAt } : {}),
                lastAttemptCompleteTime,
                currentAttemptScheduledTime: retryPlan.retryAt,
                nextAttemptScheduleTime: retryPlan.retryAt,
              },
              ...this.host.clearPendingActivityResetMutation(scheduledEventId),
              ...(heartbeatUpdate ? { activityHeartbeatUpdate: heartbeatUpdate } : {}),
              ...retryRuleMutation,
            },
          );
          if (saved === 'retry') continue;
          return this.activityTaskFailedResponse(normalizedFailure.responseFailures);
        }
      }

      if (outcome.kind === 'canceled') {
        const hasCancelRequest = activityHistoryIndex.hasCancelRequest(scheduledEventId);
        if (!hasCancelRequest) {
          const pendingReset = await this.host.asyncStore.getActivityExecutionRequestData(
            key, 'reset-pending', String(scheduledEventId),
          );
          if (pendingReset) {
            if (standalone) {
              await this.host.applyStandaloneActivityResetAsync(record, history, scheduledEventId, pendingReset,
                [...(startedEvent ? [startedEvent] : []), event], undefined, workerPrincipal ?? null);
              return {};
            }
            if (isOpenWorkflow(record.status)) {
              const resetPlan = await this.host.workflowActivityResetTasksAsync(
                record, history, scheduledEventId, pendingReset, record.nextEventId, true,
              );
              const resetResult = await this.host.asyncStore.appendSignalHistory(
                key,
                record.nextEventId,
                [],
                resetPlan.tasks,
                undefined,
                undefined,
                undefined,
                {
                  replaceActivityTasksForScheduledEventId: scheduledEventId,
                  replaceActivityTimeoutsForScheduledEventId: scheduledEventId,
                  activityExecutionStateUpdate: resetPlan.activityExecutionStateUpdate,
                  ...(resetPlan.activityPauseUpdate ? { activityPauseUpdate: resetPlan.activityPauseUpdate } : {}),
                  ...(resetPlan.clearActivityHeartbeatScheduledEventId === undefined ? {} : {
                    clearActivityHeartbeatScheduledEventId: resetPlan.clearActivityHeartbeatScheduledEventId,
                  }),
                  ...(resetPlan.clearScheduledActivityOptionsScheduledEventId === undefined ? {} : {
                    clearScheduledActivityOptionsScheduledEventId: resetPlan.clearScheduledActivityOptionsScheduledEventId,
                  }),
                  clearActivityExecutionRequestData: {
                    requestType: 'reset-pending',
                    requestId: String(scheduledEventId),
                  },
                },
              );
              if (resetResult === 'retry') continue;
              return {};
            }
          }
        }

        const pause = standalone ? undefined : await this.host.asyncStore.getActivityPause(key, scheduledEventId);
        const startedAt = executionState?.state === 'started' ? executionState.startedAt ?? 0 : 0;
        if (pause && pause.pausedAt > 0 && pause.pausedAt >= startedAt && !hasCancelRequest) {
          const nextAttemptScheduledAt = Date.now();
          const scheduledEvent = activityHistoryIndex.scheduledEvent(scheduledEventId);
          const scheduled = scheduledEvent
            ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
          const options = scheduled
            ? await this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history)
            : undefined;
          const nextTask: NewTask = {
            ...key,
            kind: 'activity',
            taskQueue: options?.taskQueue?.name ?? String(scheduled?.taskQueue?.name ?? record.taskQueue),
            scheduledEventId,
            availableAt: nextAttemptScheduledAt,
            attempt: pause.resetAttempts ? 0 : Math.max(0, Number(executionState?.attempt ?? pendingActivity.attempt ?? 1) - 1),
          };
          const activityExecutionStateUpdate: ActivityExecutionStateRecord = {
            ...key,
            scheduledEventId,
            attempt: pause.resetAttempts ? 1 : Math.max(1, Number(executionState?.attempt ?? pendingActivity.attempt ?? 1)),
            state: 'scheduled',
            ...(executionState?.startedByPrincipal
              ? { startedByPrincipal: executionState.startedByPrincipal } : {}),
            lastWorkerPrincipal: workerPrincipal ?? null,
            ...(executionState?.lastFailure ? { lastFailure: executionState.lastFailure } : {}),
            ...(executionState?.identity ? { lastWorkerIdentity: executionState.identity } : {}),
            ...(executionState?.startedAt !== undefined ? { lastStartedTime: executionState.startedAt } : {}),
            currentAttemptScheduledTime: nextAttemptScheduledAt,
            nextAttemptScheduleTime: nextAttemptScheduledAt,
          };
          const replacementTimeoutTasks = scheduled
            ? await this.host.activityTimeoutTasksAsync(record, [...history, event], scheduledEventId, scheduled,
              nextAttemptScheduledAt, { pause, executionState: activityExecutionStateUpdate })
            : [];
          const timeoutTasks = pause.paused
            ? replacementTimeoutTasks.filter(candidate => candidate.timeoutType === 'activity-schedule-to-close')
            : replacementTimeoutTasks;
          const pauseResult = await this.host.asyncStore.appendSignalHistory(
            key,
            record.nextEventId,
            [...(startedEvent ? [startedEvent] : []), event],
            [nextTask, ...timeoutTasks],
            undefined,
            undefined,
            undefined,
            {
              replaceActivityTasksForScheduledEventId: scheduledEventId,
              replaceActivityTimeoutsForScheduledEventId: scheduledEventId,
              activityExecutionStateUpdate,
              clearActivityExecutionRequestData: {
                requestType: 'reset-pending',
                requestId: String(scheduledEventId),
              },
            },
          );
          if (pauseResult === 'retry') continue;
          return {};
        }
      }

      const tasks = this.host.nextWorkflowTask(record, history, record, eventId + 1);
      const events = tasks.length
        ? [...(startedEvent ? [startedEvent] : []), event,
          await this.host.workflowTaskScheduledEvent(eventId + 1, record)]
        : [...(startedEvent ? [startedEvent] : []), event];
      const retainedState = this.host.retainedActivityExecutionState(record, scheduledEventId, executionState, {
        closedByPrincipal: workerPrincipal,
        lastWorkerPrincipal: workerPrincipal ?? null,
      });
      const result = await this.host.asyncStore.appendSignalHistory(
        key,
        record.nextEventId,
        events,
        tasks,
        record.workflowType === standaloneActivityWorkflowType
          ? outcome.kind === 'failed' ? 'failed' : outcome.kind === 'canceled' ? 'canceled' : 'completed' : undefined,
        undefined,
        [
          { kind: 'activity', scheduledEventId, includeQueued: true },
          { kind: 'timeout', scheduledEventId, includeQueued: true },
        ],
        {
          ...(retainedState
            ? { activityExecutionStateUpdate: retainedState }
            : { activityExecutionStateClearScheduledEventId: scheduledEventId }),
          ...(outcome.kind === 'failed' && normalizedFailure?.lastHeartbeatDetails ? {
            activityHeartbeatUpdate: {
              scheduledEventId,
              details: temporal.api.common.v1.Payloads.encode(
                temporal.api.common.v1.Payloads.create(normalizedFailure.lastHeartbeatDetails),
              ).finish(),
              updatedAt: Date.now(),
            },
          } : {}),
          clearActivityExecutionRequestData: {
            requestType: 'reset-pending',
            requestId: String(scheduledEventId),
          },
        },
      );
      if (result === 'retry') continue;
      return outcome.kind === 'failed'
        ? this.activityTaskFailedResponse(normalizedFailure?.responseFailures ?? []) : {};
    }
    throw new RpcError(status.ABORTED, `Activity ${activityId} changed while completion was being recorded`);
  }

  async respondActivityTaskFailed(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskFailedRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const chasmTask = await this.chasmActivityTaskForToken(token, request, true);
    if (chasmTask) {
      if (this.isActivityStateTerminal(chasmTask.state)) return {};
      const nextRetryDelay = request.failure?.applicationFailureInfo?.nextRetryDelay;
      if (nextRetryDelay != null) validateProtobufDuration(nextRetryDelay, 'NextRetryDelay');
      const normalized = await this.normalizeActivityFailure(
        chasmTask.key.namespaceId,
        request.failure,
        request.lastHeartbeatDetails,
      );
      if (normalized.lastHeartbeatDetails) {
        await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
          type: 'heartbeat',
          now: Date.now(),
          details: normalized.lastHeartbeatDetails,
          identity: String(request.identity ?? chasmTask.state.identity ?? ''),
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
      }
      await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
        type: 'failed',
        now: Date.now(),
        failure: (normalized.failure && typeof normalized.failure === 'object'
          ? normalized.failure : { message: 'Activity failed' }) as Record<string, unknown>,
        ...(workerPrincipal ? { principal: workerPrincipal } : {}),
      });
      await this.removeChasmActivityMatchingTask(chasmTask.state);
      return this.activityTaskFailedResponse(normalized.responseFailures);
    }
    const task = await this.host.asyncStore.getTaskByToken(token);
    if (!task || task.kind !== 'activity') throw new RpcError(status.NOT_FOUND, 'Activity task token is unknown or expired');
    await this.host.assertRequestTaskNamespace(request, task);
    const nextRetryDelay = request.failure?.applicationFailureInfo?.nextRetryDelay;
    if (nextRetryDelay != null) validateProtobufDuration(nextRetryDelay, 'NextRetryDelay');
    // From reading the run through the commit, one cycle at a time per workflow in this process (see
    // WorkflowWriteSerializer), so a signal burst does not make the commit conflict; a task start, which the
    // serializer cannot cover, or another process can still commit first, and then the outcome is rebuilt.
    return this.host.workflowWrites.run(task, () => retryHistoryConflicts(() => this.respondActivityTaskFailedLeased(request, token, task, workerPrincipal)));
  }

  private async respondActivityTaskFailedLeased(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskFailedRequest>,
    token: string,
    task: LeasedTask,
    workerPrincipal: ActivityExecutionPrincipalRecord | undefined,
  ): Promise<unknown> {
    const record = await this.host.asyncStore.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    const normalized = await this.normalizeActivityFailure(
      record.namespaceId,
      request.failure,
      request.lastHeartbeatDetails,
    );
    const failure = normalized.failure;
    const lastHeartbeatDetails = normalized.lastHeartbeatDetails;
    const history = await this.host.asyncStore.listHistory(task);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    if (lastHeartbeatDetails) {
      const details = temporal.api.common.v1.Payloads.encode(
        temporal.api.common.v1.Payloads.create(lastHeartbeatDetails),
      ).finish();
      if (!await this.host.asyncStore.recordActivityHeartbeat(token, task, task.scheduledEventId, details, 0, false)) {
        throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
      }
    }
    const scheduledEvent = activityHistoryIndex.scheduledEvent(task.scheduledEventId);
    const scheduled = scheduledEvent ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), task.scheduledEventId);
    const legacyStarted = !executionState ? activityHistoryIndex.latestActivityStart(task.scheduledEventId) : undefined;
    const legacyStartedIsCurrent = Boolean(legacyStarted && activityHistoryIndex.isAttemptRunning(task.scheduledEventId));
    const options = scheduled
      ? await this.host.activityOptionsForAsync(record, task.scheduledEventId, scheduled, history)
      : undefined;
    const policy = options?.retryPolicy;
    const standalone = record.workflowType === standaloneActivityWorkflowType;
    const resetAttemptCount = !standalone && Boolean(
      (await this.host.asyncStore.getActivityPause(this.host.key(record), task.scheduledEventId))?.resetAttempts,
    );
    const attemptForRetry = resetAttemptCount ? 1 : Math.max(1, executionState?.attempt ?? task.attempt);
    const cancelRequested = activityHistoryIndex.hasCancelRequest(task.scheduledEventId);
    const scheduleTime = scheduledEvent
      ? timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime)
      : record.startTime;
    const scheduleToCloseTimeout = durationMilliseconds(options?.scheduleToCloseTimeout);
    const retryExpirationTime = scheduleToCloseTimeout > 0 ? scheduleTime + scheduleToCloseTimeout : undefined;
    const lastAttemptCompleteTime = Date.now();
    const retryPlan = this.host.activityRetryPlan(
      policy,
      attemptForRetry,
      failure,
      cancelRequested,
      lastAttemptCompleteTime,
      retryExpirationTime,
    );
    const retryState = retryPlan.retryState;
    const startedEvent = executionState?.state === 'started'
      ? this.activityStartedEventFromExecutionState(executionState, record.nextEventId)
      : undefined;
    const startedEventId = startedEvent ? record.nextEventId
      : legacyStartedIsCurrent ? historyEventId(legacyStarted!) : 0;
    const eventId = record.nextEventId + (startedEvent ? 1 : 0);
    const event = historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED, 'activityTaskFailedEventAttributes', {
      failure,
      scheduledEventId: task.scheduledEventId,
      startedEventId,
      identity: request.identity ?? '',
      retryState,
      workerVersion: request.workerVersion,
      cause: request.cause ?? 0,
    });
    if (!cancelRequested) {
      const pendingReset = await this.host.asyncStore.getActivityExecutionRequestData(
        this.host.key(record), 'reset-pending', String(task.scheduledEventId),
      );
      if (pendingReset) {
        let resetHandled = false;
        if (standalone) {
          await this.host.applyStandaloneActivityResetAsync(record, history, task.scheduledEventId, pendingReset,
            [...(startedEvent ? [startedEvent] : []), event], undefined, workerPrincipal ?? null);
          resetHandled = true;
        } else if (isOpenWorkflow(record.status)) {
          const resetPlan = await this.host.workflowActivityResetTasksAsync(record, history, task.scheduledEventId,
            pendingReset, record.nextEventId, true);
          const retryTasks = resetPlan.tasks;
          const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, [], {
            newTasks: retryTasks,
            invalidateTasks: { kind: 'activity', scheduledEventId: task.scheduledEventId, startedEventId: 0 },
            queryCompletions: [],
            replaceActivityTimeoutsForScheduledEventId: task.scheduledEventId,
            activityExecutionStateUpdate: resetPlan.activityExecutionStateUpdate,
            mutation: {
              ...this.host.clearPendingActivityResetMutation(task.scheduledEventId),
              ...(resetPlan.activityPauseUpdate ? { activityPauseUpdate: resetPlan.activityPauseUpdate } : {}),
              ...(resetPlan.clearActivityHeartbeatScheduledEventId === undefined ? {} : {
                clearActivityHeartbeatScheduledEventId: resetPlan.clearActivityHeartbeatScheduledEventId,
              }),
              ...(resetPlan.clearScheduledActivityOptionsScheduledEventId === undefined ? {} : {
                clearScheduledActivityOptionsScheduledEventId: resetPlan.clearScheduledActivityOptionsScheduledEventId,
              }),
            },
          });
          if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
          resetHandled = true;
        }
        if (resetHandled) return this.activityTaskFailedResponse(normalized.responseFailures);
      }
    }
    const retryRuleMutation: WorkflowTaskCompletionMutation = {};
    if (!standalone && isOpenWorkflow(record.status) && retryState === RetryState.RETRY_STATE_IN_PROGRESS) {
      await this.host.workflowRules.applyActivityStartRulesAsync(record.namespaceId, {
        scheduledEventId: task.scheduledEventId,
        attempt: attemptForRetry,
        availableAt: retryPlan.retryAt,
      }, record, undefined, {
        activityStatus: 'Started',
        backoffInterval: Math.max(0, retryPlan.retryAt - lastAttemptCompleteTime),
      }, retryRuleMutation, history);
    }
    if (isOpenWorkflow(record.status) && retryState === RetryState.RETRY_STATE_IN_PROGRESS) {
      const retryAvailableAt = retryPlan.retryAt;
      const retryTasks: NewTask[] = [{
        ...this.host.key(record), kind: 'activity', taskQueue: options?.taskQueue?.name ?? task.taskQueue,
        scheduledEventId: task.scheduledEventId,
        availableAt: retryAvailableAt,
        attempt: attemptForRetry,
      }];
      const scheduleToStartMs = durationMilliseconds(options?.scheduleToStartTimeout);
      if (scheduleToStartMs > 0) retryTasks.push({
        ...this.host.key(record), kind: 'timeout', taskQueue: '',
        scheduledEventId: task.scheduledEventId,
        triggerEventId: record.nextEventId,
        timeoutType: 'activity-schedule-to-start',
        availableAt: retryAvailableAt + scheduleToStartMs,
        attempt: attemptForRetry, triggerAttempt: attemptForRetry,
      });
      retryTasks.push(...activityScheduleToCloseTimeoutTasks(record, task.scheduledEventId, scheduledEvent,
        options?.scheduleToCloseTimeout, options?.startDelay));
      // Replacing the activity's timeout tasks fences a timeout of this attempt that is being processed
      // concurrently: it can no longer schedule a second retry or overwrite this failure (see the file header).
      const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, [], {
        newTasks: retryTasks,
        status: standalone && this.host.activityPauseRequested(history) ? 'paused' : undefined,
        queryCompletions: [],
        replaceActivityTimeoutsForScheduledEventId: task.scheduledEventId,
        activityExecutionStateUpdate: {
          ...this.host.key(record),
          scheduledEventId: task.scheduledEventId,
          attempt: attemptForRetry + 1,
          state: 'scheduled',
          ...(executionState?.startedByPrincipal
            ? { startedByPrincipal: executionState.startedByPrincipal } : {}),
          lastWorkerPrincipal: workerPrincipal ?? null,
          ...(failure ? { lastFailure: failure as Record<string, unknown> } : {}),
          lastWorkerIdentity: executionState?.identity ?? String(request.identity ?? ''),
          ...(executionState?.startedAt !== undefined ? { lastStartedTime: executionState.startedAt } : {}),
          lastAttemptCompleteTime,
          currentAttemptScheduledTime: retryAvailableAt,
          nextAttemptScheduleTime: retryAvailableAt,
        },
        mutation: {
          ...this.host.clearPendingActivityResetMutation(task.scheduledEventId),
          ...retryRuleMutation,
        },
      });
      if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
      return this.activityTaskFailedResponse(normalized.responseFailures);
    }

    const tasks = this.host.nextWorkflowTask(record, history, record, eventId + 1);
    const events = tasks.length
      ? [...(startedEvent ? [startedEvent] : []), event,
        await this.host.workflowTaskScheduledEvent(eventId + 1, record)]
      : [...(startedEvent ? [startedEvent] : []), event];
    const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, events, {
      newTasks: tasks,
      status: record.workflowType === standaloneActivityWorkflowType ? 'failed' : undefined,
      invalidateTasks: this.activityTerminalTimeoutInvalidation(task.scheduledEventId),
      queryCompletions: [],
      activityExecutionStateUpdate: record.workflowType === standaloneActivityWorkflowType
        ? this.host.retainedActivityExecutionState(record, task.scheduledEventId, executionState, {
          closedByPrincipal: workerPrincipal,
          lastWorkerPrincipal: workerPrincipal ?? null,
        })
        : null,
      mutation: this.host.clearPendingActivityResetMutation(task.scheduledEventId),
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
    return this.activityTaskFailedResponse(normalized.responseFailures);
  }

  async respondActivityTaskFailedById(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskFailedByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const activityId = required(request.activityId, 'activityId');
    const workflowId = String(request.workflowId ?? '');
    const nextRetryDelay = request.failure?.applicationFailureInfo?.nextRetryDelay;
    if (nextRetryDelay != null) validateProtobufDuration(nextRetryDelay, 'NextRetryDelay');
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    if (this.host.activityChasmCoordinator &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const native = await this.host.activityChasmCoordinator.lookup(
        namespace.id,
        activityId,
        String(request.runId ?? '') || undefined,
      );
      if (native) {
        if (this.isActivityStateTerminal(native.state)) {
          throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
        }
        const key = this.host.activityChasmCoordinator.executionKey({
          namespaceId: namespace.id,
          activityId,
          runId: native.execution.runId,
        });
        const normalized = await this.normalizeActivityFailure(
          namespace.id,
          request.failure,
          request.lastHeartbeatDetails,
        );
        if (normalized.lastHeartbeatDetails) {
          await this.host.activityChasmCoordinator.transition(key, {
            type: 'heartbeat',
            now: Date.now(),
            details: normalized.lastHeartbeatDetails,
            identity: String(request.identity ?? native.state.identity ?? ''),
            ...(workerPrincipal ? { principal: workerPrincipal } : {}),
          });
        }
        await this.host.activityChasmCoordinator.transition(key, {
          type: 'failed',
          now: Date.now(),
          failure: (normalized.failure && typeof normalized.failure === 'object'
            ? normalized.failure : { message: 'Activity failed' }) as Record<string, unknown>,
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
        await this.removeChasmActivityMatchingTask(native.state);
        return this.activityTaskFailedResponse(normalized.responseFailures);
      }
    }

    return this.resolveActivityById(request, activityId, workflowId, workerPrincipal, {
      kind: 'failed',
      failure: request.failure,
      lastHeartbeatDetails: request.lastHeartbeatDetails,
    });
  }

  async respondActivityTaskCanceled(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskCanceledRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const chasmTask = await this.chasmActivityTaskForToken(token, request, true);
    if (chasmTask) {
      if (this.isActivityStateTerminal(chasmTask.state)) return {};
      if (await this.activityPayloadExceedsLimit(chasmTask.key.namespaceId, request.details)) {
        const failure = this.activitySizeLimitFailure('Cancel details exceed size limit.');
        await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
          type: 'failed',
          now: Date.now(),
          failure: failure as Record<string, unknown>,
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
        await this.removeChasmActivityMatchingTask(chasmTask.state);
        return {};
      }
      await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
        type: 'canceled',
        now: Date.now(),
        details: request.details,
        ...(workerPrincipal ? { principal: workerPrincipal } : {}),
      });
      await this.removeChasmActivityMatchingTask(chasmTask.state);
      return {};
    }
    const task = await this.host.asyncStore.getTaskByToken(token);
    if (!task || task.kind !== 'activity') throw new RpcError(status.NOT_FOUND, 'Activity task token is unknown or expired');
    await this.host.assertRequestTaskNamespace(request, task);
    // From reading the run through the commit, one cycle at a time per workflow in this process (see
    // WorkflowWriteSerializer), so a signal burst does not make the commit conflict; a task start, which the
    // serializer cannot cover, or another process can still commit first, and then the outcome is rebuilt.
    return this.host.workflowWrites.run(task, () => retryHistoryConflicts(() => this.respondActivityTaskCanceledLeased(request, token, task, workerPrincipal)));
  }

  private async respondActivityTaskCanceledLeased(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskCanceledRequest>,
    token: string,
    task: LeasedTask,
    workerPrincipal: ActivityExecutionPrincipalRecord | undefined,
  ): Promise<unknown> {
    const record = await this.host.asyncStore.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    if (await this.activityPayloadExceedsLimit(record.namespaceId, request.details)) {
      return this.respondActivityTaskFailedLeased(
        { ...request, failure: this.activitySizeLimitFailure('Cancel details exceed size limit.') } as
          unknown as ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskFailedRequest>,
        token,
        task,
        workerPrincipal,
      );
    }
    const history = await this.host.asyncStore.listHistory(task);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), task.scheduledEventId);
    const legacyStarted = !executionState ? activityHistoryIndex.latestActivityStart(task.scheduledEventId) : undefined;
    const legacyStartedIsCurrent = Boolean(legacyStarted && activityHistoryIndex.isAttemptRunning(task.scheduledEventId));
    const startedEvent = executionState?.state === 'started'
      ? this.activityStartedEventFromExecutionState(executionState, record.nextEventId)
      : undefined;
    const startedEventId = startedEvent ? record.nextEventId
      : legacyStartedIsCurrent ? historyEventId(legacyStarted!) : 0;
    const eventId = record.nextEventId + (startedEvent ? 1 : 0);
    const latestCancelRequested = activityHistoryIndex.latestActivityCancelRequestedEvent(task.scheduledEventId);
    const event = historyEvent(eventId, EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED, 'activityTaskCanceledEventAttributes', {
      details: request.details,
      latestCancelRequestedEventId: latestCancelRequested ? historyEventId(latestCancelRequested) : 0,
      scheduledEventId: task.scheduledEventId,
      startedEventId,
      identity: request.identity ?? '',
      workerVersion: request.workerVersion,
    });
    const standalone = record.workflowType === standaloneActivityWorkflowType;
    if (!activityHistoryIndex.hasCancelRequest(task.scheduledEventId)) {
      const pendingReset = await this.host.asyncStore.getActivityExecutionRequestData(
        this.host.key(record), 'reset-pending', String(task.scheduledEventId),
      );
      if (pendingReset) {
        let resetHandled = false;
        if (standalone) {
          await this.host.applyStandaloneActivityResetAsync(record, history, task.scheduledEventId, pendingReset,
            [...(startedEvent ? [startedEvent] : []), event], undefined, workerPrincipal ?? null);
          resetHandled = true;
        } else if (isOpenWorkflow(record.status)) {
          const resetPlan = await this.host.workflowActivityResetTasksAsync(record, history, task.scheduledEventId,
            pendingReset, record.nextEventId, true);
          const retryTasks = resetPlan.tasks;
          const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, [], {
            newTasks: retryTasks,
            invalidateTasks: { kind: 'activity', scheduledEventId: task.scheduledEventId, startedEventId: 0 },
            queryCompletions: [],
            replaceActivityTimeoutsForScheduledEventId: task.scheduledEventId,
            activityExecutionStateUpdate: resetPlan.activityExecutionStateUpdate,
            mutation: {
              ...this.host.clearPendingActivityResetMutation(task.scheduledEventId),
              ...(resetPlan.activityPauseUpdate ? { activityPauseUpdate: resetPlan.activityPauseUpdate } : {}),
              ...(resetPlan.clearActivityHeartbeatScheduledEventId === undefined ? {} : {
                clearActivityHeartbeatScheduledEventId: resetPlan.clearActivityHeartbeatScheduledEventId,
              }),
              ...(resetPlan.clearScheduledActivityOptionsScheduledEventId === undefined ? {} : {
                clearScheduledActivityOptionsScheduledEventId: resetPlan.clearScheduledActivityOptionsScheduledEventId,
              }),
            },
          });
          if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
          resetHandled = true;
        }
        if (resetHandled) return {};
      }
    }
    const pause = !standalone ? await this.host.asyncStore.getActivityPause(this.host.key(record), task.scheduledEventId) : undefined;
    const startedAt = executionState?.state === 'started' ? executionState.startedAt ?? 0 : 0;
    if (pause && pause.pausedAt > 0 && pause.pausedAt >= startedAt &&
      !activityHistoryIndex.hasCancelRequest(task.scheduledEventId)) {
      const nextAttemptScheduledAt = Date.now();
      const nextTask: NewTask = {
        ...this.host.key(record),
        kind: 'activity',
        taskQueue: task.taskQueue,
        scheduledEventId: task.scheduledEventId,
        availableAt: nextAttemptScheduledAt,
        attempt: pause.resetAttempts ? 0 : Math.max(0, (executionState?.attempt ?? task.attempt) - 1),
      };
      const scheduledEvent = activityHistoryIndex.scheduledEvent(task.scheduledEventId);
      const scheduled = scheduledEvent ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
      const activityExecutionStateUpdate: ActivityExecutionStateRecord = {
        ...this.host.key(record),
        scheduledEventId: task.scheduledEventId,
        attempt: pause.resetAttempts ? 1 : Math.max(1, executionState?.attempt ?? task.attempt),
        state: 'scheduled',
        ...(executionState?.startedByPrincipal
          ? { startedByPrincipal: executionState.startedByPrincipal } : {}),
        lastWorkerPrincipal: workerPrincipal ?? null,
        ...(executionState?.lastFailure ? { lastFailure: executionState.lastFailure } : {}),
        ...(executionState?.identity ? { lastWorkerIdentity: executionState.identity } : {}),
        ...(executionState?.startedAt !== undefined ? { lastStartedTime: executionState.startedAt } : {}),
        currentAttemptScheduledTime: nextAttemptScheduledAt,
        nextAttemptScheduleTime: nextAttemptScheduledAt,
      };
      const replacementTimeoutTasks = scheduled
        ? await this.host.activityTimeoutTasksAsync(record, [...history, event], task.scheduledEventId, scheduled,
          nextAttemptScheduledAt, { pause, executionState: activityExecutionStateUpdate })
        : [];
      const timeoutTasks = pause.paused
        ? replacementTimeoutTasks.filter(candidate => candidate.timeoutType === 'activity-schedule-to-close')
        : replacementTimeoutTasks;
      // Requeueing the attempt replaces the activity's timeout tasks to fence a concurrent timeout, as a retry does.
      const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, [...(startedEvent ? [startedEvent] : []), event], {
        newTasks: [nextTask, ...timeoutTasks],
        queryCompletions: [],
        replaceActivityTimeoutsForScheduledEventId: task.scheduledEventId,
        activityExecutionStateUpdate,
        mutation: this.host.clearPendingActivityResetMutation(task.scheduledEventId),
      });
      if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
      return {};
    }
    const tasks = this.host.nextWorkflowTask(record, history, record, eventId + 1);
    const events = tasks.length
      ? [...(startedEvent ? [startedEvent] : []), event,
        await this.host.workflowTaskScheduledEvent(eventId + 1, record)]
      : [...(startedEvent ? [startedEvent] : []), event];
    const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, events, {
      newTasks: tasks,
      status: record.workflowType === standaloneActivityWorkflowType ? 'canceled' : undefined,
      invalidateTasks: this.activityTerminalTimeoutInvalidation(task.scheduledEventId),
      queryCompletions: [],
      activityExecutionStateUpdate: record.workflowType === standaloneActivityWorkflowType
        ? this.host.retainedActivityExecutionState(record, task.scheduledEventId, executionState, {
          closedByPrincipal: workerPrincipal,
          lastWorkerPrincipal: workerPrincipal ?? null,
        })
        : null,
      mutation: this.host.clearPendingActivityResetMutation(task.scheduledEventId),
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
    return {};
  }

  async respondActivityTaskCanceledById(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskCanceledByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const activityId = required(request.activityId, 'activityId');
    const workflowId = String(request.workflowId ?? '');
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const detailsTooLarge = this.activityPayloadExceedsLimitForNamespace(namespace.name, request.details);
    if (this.host.activityChasmCoordinator &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const native = await this.host.activityChasmCoordinator.lookup(
        namespace.id,
        activityId,
        String(request.runId ?? '') || undefined,
      );
      if (native) {
        if (this.isActivityStateTerminal(native.state)) {
          throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
        }
        const key = this.host.activityChasmCoordinator.executionKey({
          namespaceId: namespace.id,
          activityId,
          runId: native.execution.runId,
        });
        if (detailsTooLarge) {
          await this.host.activityChasmCoordinator.transition(key, {
            type: 'failed',
            now: Date.now(),
            failure: this.activitySizeLimitFailure('Cancel details exceed size limit.') as Record<string, unknown>,
            ...(workerPrincipal ? { principal: workerPrincipal } : {}),
          });
        } else {
          await this.host.activityChasmCoordinator.transition(key, {
            type: 'canceled',
            now: Date.now(),
            details: request.details,
            ...(workerPrincipal ? { principal: workerPrincipal } : {}),
          });
        }
        await this.removeChasmActivityMatchingTask(native.state);
        return {};
      }
    }

    return this.resolveActivityById(request, activityId, workflowId, workerPrincipal,
      detailsTooLarge
        ? { kind: 'failed', failure: this.activitySizeLimitFailure('Cancel details exceed size limit.') }
        : { kind: 'canceled', details: request.details });
  }

  async recordActivityTaskHeartbeat(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRecordActivityTaskHeartbeatRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const chasmTask = await this.chasmActivityTaskForToken(token, request);
    if (chasmTask) {
      if (await this.activityPayloadExceedsLimit(chasmTask.key.namespaceId, request.details)) {
        const failure = this.activitySizeLimitFailure('Heartbeat details exceed size limit.');
        await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
          type: 'failed',
          now: Date.now(),
          failure: failure as Record<string, unknown>,
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
        await this.removeChasmActivityMatchingTask(chasmTask.state);
        return { cancelRequested: true, activityPaused: false, activityReset: false };
      }
      await this.host.activityChasmCoordinator!.transition(chasmTask.key, {
        type: 'heartbeat',
        now: Date.now(),
        details: request.details ?? { payloads: [] },
        identity: String(request.identity ?? chasmTask.state.identity ?? ''),
        ...(workerPrincipal ? { principal: workerPrincipal } : {}),
      });
      const state = await this.host.activityChasmCoordinator!.state(chasmTask.key);
      return {
        cancelRequested: state.status === 'cancel-requested',
        activityPaused: state.status === 'paused' || state.status === 'pause-requested',
        activityReset: state.status === 'reset-requested',
      };
    }
    const task = await this.host.asyncStore.getTaskByToken(token);
    if (!task || task.kind !== 'activity') throw new RpcError(status.NOT_FOUND, 'Activity task token is unknown or expired');
    await this.host.assertRequestTaskNamespace(request, task);
    return this.host.workflowWrites.run(task, async () => {
      const record = await this.host.asyncStore.getWorkflow(task);
      if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
      if (await this.activityPayloadExceedsLimit(record.namespaceId, request.details)) {
        await this.respondActivityTaskFailedLeased(
          {
            ...request,
            failure: this.activitySizeLimitFailure('Heartbeat details exceed size limit.'),
            lastHeartbeatDetails: undefined,
          } as unknown as ApiRequest<Temporal.api.workflowservice.v1.IRespondActivityTaskFailedRequest>,
          token,
          task,
          workerPrincipal,
        );
        return { cancelRequested: true, activityPaused: false, activityReset: false };
      }
      const history = await this.host.asyncStore.listHistory(task);
      const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
      const scheduledEvent = activityHistoryIndex.scheduledEvent(task.scheduledEventId);
      const scheduled = scheduledEvent ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes') : undefined;
      const details = temporal.api.common.v1.Payloads.encode(
        temporal.api.common.v1.Payloads.create(request.details ?? { payloads: [] }),
      ).finish();
      const saved = await this.host.asyncStore.recordActivityHeartbeat(
        token,
        task,
        task.scheduledEventId,
        details,
        this.host.activityLeaseDuration(scheduled
          ? await this.host.activityOptionsForAsync(record, task.scheduledEventId, scheduled, history)
          : scheduled),
      );
      if (!saved) throw new RpcError(status.NOT_FOUND, 'Activity task token was completed by another worker');
      if (record.workflowType === standaloneActivityWorkflowType) {
        const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), task.scheduledEventId);
        const previousPrincipal = executionState?.lastWorkerPrincipal ?? undefined;
        const currentPrincipal = workerPrincipal ?? null;
        if (executionState && (previousPrincipal?.type !== currentPrincipal?.type ||
          previousPrincipal?.nameAtWriteTime !== currentPrincipal?.nameAtWriteTime)) {
          await this.host.asyncStore.setActivityExecutionState({
            ...executionState,
            lastWorkerPrincipal: currentPrincipal,
          });
        }
      }
      const cancelRequested = activityHistoryIndex.hasCancelRequest(task.scheduledEventId);
      const activityReset = !cancelRequested &&
        await this.host.asyncStore.hasActivityExecutionRequest(this.host.key(record), 'reset-pending', String(task.scheduledEventId));
      const activityPaused = record.workflowType === standaloneActivityWorkflowType
        ? record.status === 'paused'
        : Boolean((await this.host.asyncStore.getActivityPause(this.host.key(record), task.scheduledEventId))?.paused);
      return {
        cancelRequested,
        activityPaused,
        activityReset,
      };
    });
  }

  async recordActivityTaskHeartbeatById(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRecordActivityTaskHeartbeatByIdRequest>,
    workerPrincipal?: ActivityExecutionPrincipalRecord,
  ): Promise<unknown> {
    const activityId = required(request.activityId, 'activityId');
    const workflowId = String(request.workflowId ?? '');
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    if (this.host.activityChasmCoordinator &&
      (!workflowId || workflowId === this.host.standaloneActivityWorkflowId(activityId))) {
      const native = await this.host.activityChasmCoordinator.lookup(
        namespace.id,
        activityId,
        String(request.runId ?? '') || undefined,
      );
      if (native) {
        if (this.isActivityStateTerminal(native.state) ||
          native.state.status !== 'started' && native.state.status !== 'cancel-requested' &&
          native.state.status !== 'pause-requested' && native.state.status !== 'reset-requested') {
          throw new RpcError(status.NOT_FOUND, `Running activity ${activityId} was not found`);
        }
        const key = this.host.activityChasmCoordinator.executionKey({
          namespaceId: namespace.id,
          activityId,
          runId: native.execution.runId,
        });
        if (this.activityPayloadExceedsLimitForNamespace(namespace.name, request.details)) {
          const failure = this.activitySizeLimitFailure('Heartbeat details exceed size limit.');
          await this.host.activityChasmCoordinator.transition(key, {
            type: 'failed',
            now: Date.now(),
            failure: failure as Record<string, unknown>,
            ...(workerPrincipal ? { principal: workerPrincipal } : {}),
          });
          await this.removeChasmActivityMatchingTask(native.state);
          return { cancelRequested: true, activityPaused: false, activityReset: false };
        }
        await this.host.activityChasmCoordinator.transition(key, {
          type: 'heartbeat',
          now: Date.now(),
          details: request.details ?? { payloads: [] },
          identity: String(request.identity ?? native.state.identity ?? ''),
          ...(workerPrincipal ? { principal: workerPrincipal } : {}),
        });
        const state = await this.host.activityChasmCoordinator.state(key);
        return {
          cancelRequested: state.status === 'cancel-requested',
          activityPaused: state.status === 'paused' || state.status === 'pause-requested',
          activityReset: state.status === 'reset-requested',
        };
      }
    }

    return this.resolveActivityById(request, activityId, workflowId, workerPrincipal, {
      kind: 'heartbeat',
      details: request.details,
    });
  }
}
