/**
 * RefreshWorkflowTasks: rebuilds a workflow's pending History tasks (workflow, activity, timer, timeout, child,
 * external, Nexus, callback and worker-command tasks) from its history and replaces them in the store.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: refreshWorkflowExecutionTasks first asserts this host owns the workflow's shard, then commits with the
 * next event ID and state transition count it read (refreshHistoryTasks), retrying when the workflow changed in between.
 */
import { Metadata, status } from '@grpc/grpc-js';
import { workflowTaskRefreshKinds, type NewTask, type WorkflowKey, type WorkflowRecord } from '../../domain.js';
import {
  activityOutcomeAttributes,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEventId,
} from '../events.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { RpcError } from '../../transport/grpc.js';
import type { Int64Like } from '../../transport/proto-types.js';
import { historyServiceDefinition } from '../../transport/proto-service.js';
import { historyEventType, required, timestampMilliseconds } from '../workflow-service-helpers.js';
import { generateChasmTypeId, syntheticWorkflowTypes, workflowArchetypeId } from '../../chasm/archetypes.js';
import {
  RetryState,
  effectiveWorkflowRunTimeout,
  workflowStartDelayTask,
  workflowRunTimeoutDeadline,
  standaloneActivityWorkflowType,
  activityScheduledAt,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

const workflowTaskRefreshReadConcurrency = 16;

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

/** Members of TemporalWorkflowService that WorkflowTaskRefresh uses; see WorkflowServiceHost. */
export type WorkflowTaskRefreshHost = Pick<WorkflowServiceHost,
  | 'activityOptionsForAsync' | 'activityRetryDelay' | 'activitySessionWorkerQueue'
  | 'assertWorkflowShardOwnership' | 'asyncStore' | 'chasmExecutionTaskRefresher' | 'childCloseTasks' | 'key'
  | 'nexus' | 'parentCloseTasks' | 'routedOperation' | 'workerCommandTaskForActivity'
  | 'workflowSessionBinding' | 'workflowTaskTimeoutFromHistory'
>;

/**
 * The fields of temporal.server.api.adminservice.v1.RefreshWorkflowTasksRequest that refreshWorkflowTasks reads;
 * the history service's request carries namespaceId and the admin request.
 */
interface RefreshWorkflowTasksFields {
  namespaceId?: string | null | undefined;
  execution?: Temporal.api.common.v1.IWorkflowExecution | null | undefined;
  archetype?: string | null | undefined;
  archetypeId?: number | null | undefined;
  minNamespaceConfigVersion?: Int64Like | null | undefined;
}

/** temporal.server.api.historyservice.v1.RefreshWorkflowTasksRequest, or the admin request on its own. */
export interface RefreshWorkflowTasksRequest extends RefreshWorkflowTasksFields {
  request?: RefreshWorkflowTasksFields | null | undefined;
}

export class WorkflowTaskRefresh {
  constructor(private readonly host: WorkflowTaskRefreshHost) {}

  async refreshWorkflowTasks(request: RefreshWorkflowTasksRequest): Promise<Record<string, never>> {
    const nestedRequest = request.request && typeof request.request === 'object'
      ? request.request
      : request;
    const namespaceId = required(request.namespaceId ?? nestedRequest.namespaceId, 'namespaceId');
    const execution = nestedRequest.execution ?? request.execution;
    const workflowId = required(execution?.workflowId, 'execution.workflowId');
    const runId = typeof execution?.runId === 'string' ? execution.runId : '';
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${namespaceId} was not found`);

    const minNamespaceConfigVersion = Number(
      nestedRequest.minNamespaceConfigVersion ?? request.minNamespaceConfigVersion ?? 0,
    );
    if (!Number.isSafeInteger(minNamespaceConfigVersion) || minNamespaceConfigVersion < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'minNamespaceConfigVersion must be a non-negative safe integer');
    }
    if (minNamespaceConfigVersion > 0 && namespace.configVersion < minNamespaceConfigVersion) {
      throw new RpcError(status.UNAVAILABLE,
        `Namespace ${namespaceId} has not reached config version ${minNamespaceConfigVersion}`);
    }

    const requestedArchetypeId = Number(request.archetypeId ?? nestedRequest.archetypeId ?? 0);
    if (!Number.isSafeInteger(requestedArchetypeId) || requestedArchetypeId < 0 || requestedArchetypeId > 0xffff_ffff) {
      throw new RpcError(status.INVALID_ARGUMENT, 'archetypeId must be an unsigned 32-bit integer');
    }
    const archetypeName = String(nestedRequest.archetype ?? '').trim();
    const archetypeId = requestedArchetypeId || (archetypeName
      ? archetypeName === 'workflow' || archetypeName === 'workflow.workflow'
        ? workflowArchetypeId
        : generateChasmTypeId(archetypeName)
      : workflowArchetypeId);

    if (archetypeId !== workflowArchetypeId) {
      const current = runId
        ? await this.host.asyncStore.getChasmExecution({ namespaceId, businessId: workflowId, runId, archetypeId })
        : await this.host.asyncStore.getCurrentChasmExecution(namespaceId, workflowId, archetypeId);
      if (!current) throw new RpcError(status.NOT_FOUND, `CHASM execution ${workflowId}/${runId} was not found`);
      if (!this.host.chasmExecutionTaskRefresher) {
        throw new RpcError(status.FAILED_PRECONDITION, 'CHASM task refresh is not configured');
      }
      await this.host.chasmExecutionTaskRefresher({
        namespaceId,
        businessId: workflowId,
        runId: current.runId,
        archetypeId,
      });
      return {};
    }

    const record = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespaceId, workflowId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId}/${runId} was not found`);
    await this.refreshWorkflowExecutionTasks(record);
    return {};
  }

  async refreshWorkflowTasksFromProcessor(key: WorkflowKey): Promise<void> {
    const request: RefreshWorkflowTasksRequest = {
      namespaceId: key.namespaceId,
      archetypeId: workflowArchetypeId,
      request: { execution: { workflowId: key.workflowId, runId: key.runId } },
    };
    const operation = this.host.routedOperation(
      historyServiceDefinition,
      'refreshWorkflowTasks',
      rpcRequest => this.refreshWorkflowTasks(rpcRequest),
    );
    await operation(request, () => false, {
      metadata: new Metadata(),
      deadline: Date.now() + 60_000,
    });
  }

  private async workflowTasksFromHistory(record: WorkflowRecord, history: Uint8Array[]) {
    const runningActivityIds = new Set<number>();
    const key = this.host.key(record);
    const tasks: NewTask[] = [];
    const identities = new Set<string>();
    const addTask = (task: NewTask): void => {
      const identity = JSON.stringify([
        task.kind,
        task.scheduledEventId,
        task.attempt ?? 0,
        task.timeoutType ?? '',
        task.triggerEventId ?? null,
      ]);
      if (identities.has(identity)) return;
      identities.add(identity);
      tasks.push(task);
    };
    const startEvent = history.find(data => historyEventId(data) === 1);
    const startAttributes = startEvent
      ? eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes')
      : undefined;
    const running = record.status === 'running';
    const open = running || record.status === 'paused';
    const activitySchedules: Uint8Array[] = [];
    const activityStartCounts = new Map<number, number>();
    const latestActivityStarts = new Map<number, Uint8Array>();
    const latestActivityOutcomes = new Map<number, Uint8Array>();
    const childInitiations: Uint8Array[] = [];
    const childInitiatedEventIdsWithOutcome = new Set<number>();
    const externalInitiationsByType = new Map<number, Uint8Array[]>();
    const externalOutcomeInitiatedEventIds = new Map<number, Set<number>>();
    const workflowTaskSessionWorkerQueuesByStartedEventId = new Map<number, string>();
    const workflowTaskSessionWorkerQueuesByCompletedEventId = new Map<number, string | undefined>();
    let workflowTaskState: 'none' | 'scheduled' | 'started' | 'retry' = 'none';
    let firstWorkflowTaskScheduledEvent: Uint8Array | undefined;
    let latestWorkflowTaskScheduledEvent: Uint8Array | undefined;
    let latestWorkflowTaskStartedEvent: Uint8Array | undefined;
    let latestWorkflowTaskStartedScheduledEvent: Uint8Array | undefined;
    let latestWorkflowTaskStartedScheduledEventId = 0;
    const pendingTimers = open ? new Map<number, number>() : undefined;
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) {
        firstWorkflowTaskScheduledEvent ??= data;
        latestWorkflowTaskScheduledEvent = data;
        workflowTaskState = 'scheduled';
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        activitySchedules.push(data);
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
        const scheduledEventId = Number(eventAttributes(data, 'activityTaskStartedEventAttributes')?.scheduledEventId ?? 0);
        activityStartCounts.set(scheduledEventId, (activityStartCounts.get(scheduledEventId) ?? 0) + 1);
        latestActivityStarts.set(scheduledEventId, data);
      } else if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT ||
        type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) {
        const scheduledEventId = Number(activityOutcomeAttributes(data)?.scheduledEventId ?? 0);
        latestActivityOutcomes.set(scheduledEventId, data);
      } else if (type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) {
        childInitiations.push(data);
      } else if (type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) {
        const initiatedEventId = Number(eventAttributes(data, 'childWorkflowExecutionStartedEventAttributes')?.initiatedEventId ?? 0);
        childInitiatedEventIdsWithOutcome.add(initiatedEventId);
      } else if (type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED) {
        const initiatedEventId = Number(eventAttributes(data, 'startChildWorkflowExecutionFailedEventAttributes')?.initiatedEventId ?? 0);
        childInitiatedEventIdsWithOutcome.add(initiatedEventId);
      } else if (type === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED ||
        type === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED) {
        let events = externalInitiationsByType.get(type);
        if (!events) {
          events = [];
          externalInitiationsByType.set(type, events);
        }
        events.push(data);
      } else if (type === EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED ||
        type === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED) {
        const name = type === EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED
          ? 'externalWorkflowExecutionCancelRequestedEventAttributes'
          : 'requestCancelExternalWorkflowExecutionFailedEventAttributes';
        const initiatedEventId = Number(eventAttributes(data, name)?.initiatedEventId ?? 0);
        let resolved = externalOutcomeInitiatedEventIds.get(EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED);
        if (!resolved) {
          resolved = new Set();
          externalOutcomeInitiatedEventIds.set(EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, resolved);
        }
        resolved.add(initiatedEventId);
      } else if (type === EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED ||
        type === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED) {
        const name = type === EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED
          ? 'externalWorkflowExecutionSignaledEventAttributes'
          : 'signalExternalWorkflowExecutionFailedEventAttributes';
        const initiatedEventId = Number(eventAttributes(data, name)?.initiatedEventId ?? 0);
        let resolved = externalOutcomeInitiatedEventIds.get(EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED);
        if (!resolved) {
          resolved = new Set();
          externalOutcomeInitiatedEventIds.set(EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, resolved);
        }
        resolved.add(initiatedEventId);
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
        latestWorkflowTaskStartedEvent = data;
        workflowTaskState = 'started';
        const startedAttributes = eventAttributes(data, 'workflowTaskStartedEventAttributes');
        latestWorkflowTaskStartedScheduledEventId = Number(startedAttributes?.scheduledEventId ?? 0);
        latestWorkflowTaskStartedScheduledEvent = latestWorkflowTaskScheduledEvent &&
          historyEventId(latestWorkflowTaskScheduledEvent) === latestWorkflowTaskStartedScheduledEventId
          ? latestWorkflowTaskScheduledEvent
          : undefined;
        const workerQueue = String(startedAttributes?.sessionInfo?.workerQueue ?? '');
        if (workerQueue) workflowTaskSessionWorkerQueuesByStartedEventId.set(historyEventId(data), workerQueue);
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) {
        workflowTaskState = 'none';
        const startedEventId = Number(eventAttributes(data, 'workflowTaskCompletedEventAttributes')?.startedEventId ?? 0);
        workflowTaskSessionWorkerQueuesByCompletedEventId.set(
          historyEventId(data), workflowTaskSessionWorkerQueuesByStartedEventId.get(startedEventId),
        );
      } else if (type === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
        type === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) {
        workflowTaskState = 'retry';
      }

      if (pendingTimers) {
        if (type === EventType.EVENT_TYPE_TIMER_STARTED) {
          const attributes = eventAttributes(data, 'timerStartedEventAttributes');
          pendingTimers.set(historyEventId(data), timestampMilliseconds(decodeHistoryEvent(data).eventTime) +
            durationMilliseconds(attributes?.startToFireTimeout));
        } else if (type === EventType.EVENT_TYPE_TIMER_FIRED || type === EventType.EVENT_TYPE_TIMER_CANCELED) {
          const attributes = eventAttributes(data, type === EventType.EVENT_TYPE_TIMER_FIRED
            ? 'timerFiredEventAttributes' : 'timerCanceledEventAttributes');
          pendingTimers.delete(Number(attributes?.startedEventId ?? 0));
        }
      }
    }

    if (running && startEvent) {
      const startedAt = timestampMilliseconds(decodeHistoryEvent(startEvent).eventTime);
      const executionExpiration = startAttributes?.workflowExecutionExpirationTime
        ? timestampMilliseconds(startAttributes.workflowExecutionExpirationTime)
        : durationMilliseconds(startAttributes?.workflowExecutionTimeout) > 0
          ? startedAt + durationMilliseconds(startAttributes?.workflowExecutionTimeout)
          : 0;
      const runTimeout = effectiveWorkflowRunTimeout(
        startAttributes?.workflowRunTimeout,
        startAttributes?.workflowExecutionTimeout,
      );
      const runTimeoutDeadline = workflowRunTimeoutDeadline(
        startedAt,
        runTimeout,
        durationMilliseconds(startAttributes?.firstWorkflowTaskBackoff),
        executionExpiration,
      );
      if (runTimeoutDeadline !== undefined) addTask({
        ...key,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: 1,
        timeoutType: 'workflow-run',
        availableAt: runTimeoutDeadline,
      });
      if (executionExpiration > 0) addTask({
        ...key,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: 1,
        timeoutType: 'workflow-execution',
        availableAt: executionExpiration,
      });

      const synthetic = record.workflowType === syntheticWorkflowTypes.standaloneActivity ||
        record.workflowType === syntheticWorkflowTypes.internalNexusHttp ||
        record.workflowType === syntheticWorkflowTypes.standaloneNexusOperation;
      if (!synthetic) {
        const firstWorkflowTaskBackoffMs = durationMilliseconds(startAttributes?.firstWorkflowTaskBackoff);
        if (!firstWorkflowTaskScheduledEvent && firstWorkflowTaskBackoffMs > 0) {
          addTask(workflowStartDelayTask(key, startedAt + firstWorkflowTaskBackoffMs));
        }
        if (workflowTaskState === 'scheduled') {
          const scheduled = latestWorkflowTaskScheduledEvent;
          if (scheduled) {
            const attributes = eventAttributes(scheduled, 'workflowTaskScheduledEventAttributes');
            const scheduledEventId = historyEventId(scheduled);
            const taskAttempt = Math.max(0, Number(attributes?.attempt ?? 1) - 1);
            const scheduledAt = timestampMilliseconds(decodeHistoryEvent(scheduled).eventTime);
            const sessionBinding = this.host.workflowSessionBinding(record, history);
            const firstTaskBackoff = firstWorkflowTaskScheduledEvent &&
              historyEventId(firstWorkflowTaskScheduledEvent) === historyEventId(scheduled)
              ? durationMilliseconds(startAttributes?.firstWorkflowTaskBackoff)
              : 0;
            addTask({
              ...key,
              kind: 'workflow',
              // An unset sticky queue is '' and an unset event task queue name is '': fall through both.
              taskQueue: sessionBinding?.workerQueue || record.stickyTaskQueue ||
                String(attributes?.taskQueue?.name || record.taskQueue),
              scheduledEventId,
              attempt: taskAttempt,
              availableAt: firstTaskBackoff > 0
                ? Math.max(Date.now(), startedAt + firstTaskBackoff)
                : Date.now(),
            });
            if (record.stickyTaskQueue && !sessionBinding && record.stickyScheduleToStartTimeoutMs > 0) addTask({
              ...key,
              kind: 'timeout',
              taskQueue: '',
              scheduledEventId,
              timeoutType: 'workflow-sticky-schedule-to-start',
              availableAt: scheduledAt + record.stickyScheduleToStartTimeoutMs,
              attempt: taskAttempt,
            });
          }
        } else if (workflowTaskState === 'started') {
          const started = latestWorkflowTaskStartedEvent;
          if (started) {
            const scheduledEventId = latestWorkflowTaskStartedScheduledEventId;
            const scheduled = latestWorkflowTaskStartedScheduledEvent ?? history.find(data =>
              historyEventId(data) === scheduledEventId &&
              historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED);
            const timeoutMs = durationMilliseconds(scheduled
              ? eventAttributes(scheduled, 'workflowTaskScheduledEventAttributes')?.startToCloseTimeout
              : this.host.workflowTaskTimeoutFromHistory(history));
            if (scheduledEventId > 0 && timeoutMs > 0) {
              // The attempt is on the scheduled event; WorkflowTaskStarted carries none.
              const attempt = Math.max(1, Number(
                (scheduled ? eventAttributes(scheduled, 'workflowTaskScheduledEventAttributes')?.attempt : undefined) ?? 1));
              addTask({
                ...key,
                kind: 'timeout',
                taskQueue: '',
                scheduledEventId,
                triggerEventId: historyEventId(started),
                triggerAttempt: attempt,
                timeoutType: 'workflow-task',
                availableAt: Math.ceil(timestampMilliseconds(decodeHistoryEvent(started).eventTime) + timeoutMs),
                attempt: Math.max(0, attempt - 1),
              });
            }
          }
        }
      }
    }

    if (pendingTimers) {
      for (const [scheduledEventId, availableAt] of pendingTimers) addTask({
        ...key,
        kind: 'timer',
        taskQueue: '',
        scheduledEventId,
        availableAt,
      });
    }

    if (running) {
      let executionOptionsData: Promise<Uint8Array | undefined> | undefined;
      const activityTasks = await mapLimit(activitySchedules, workflowTaskRefreshReadConcurrency, async scheduledEvent => {
        const scheduledEventId = historyEventId(scheduledEvent);
        const scheduled = eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes');
        if (!scheduled) return [];
        const latestStart = latestActivityStarts.get(scheduledEventId);
        const latestOutcome = latestActivityOutcomes.get(scheduledEventId);
        const startCount = activityStartCounts.get(scheduledEventId) ?? 0;
        const latestOutcomeType = latestOutcome ? historyEventType(latestOutcome) : undefined;
        const outcomeAttributes = latestOutcome ? activityOutcomeAttributes(latestOutcome) : undefined;
        const outcomeRetrying = (latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
          latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
          Number(outcomeAttributes?.retryState ?? 0) === RetryState.RETRY_STATE_IN_PROGRESS;
        if (latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
          latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
          ((latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
            latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) && !outcomeRetrying)) return [];

        const [executionState, pause] = await Promise.all([
          this.host.asyncStore.getActivityExecutionState(key, scheduledEventId),
          this.host.asyncStore.getActivityPause(key, scheduledEventId),
        ]);
        const activityRunning = executionState
          ? executionState.state === 'started'
          : Boolean(latestStart && (!latestOutcome || historyEventId(latestStart) > historyEventId(latestOutcome)));
        if (activityRunning) runningActivityIds.add(scheduledEventId);
        if (pause?.paused) return [];
        const retryScheduled = executionState
          ? executionState.state === 'scheduled' && Boolean(executionState.lastFailure)
          : outcomeRetrying;

        // Every unresolved, unpaused activity needs a lease or a queued task. Resetting
        // an attempt clears its last failure while keeping the activity scheduled.
        executionOptionsData ??= this.host.asyncStore.getActivityExecutionOptions(key);
        const options = await this.host.activityOptionsForAsync(
          record, scheduledEventId, scheduled, history, undefined, { executionOptionsData },
        );
        const scheduledAt = timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime);
        const activityTasks: NewTask[] = [];
        // ActivityTaskScheduled carries no attempt; only a start records one.
        const attempt = Math.max(1, Number(executionState?.attempt ??
          (latestStart ? eventAttributes(latestStart, 'activityTaskStartedEventAttributes')?.attempt : undefined) ??
          (retryScheduled ? startCount + 1 : 1)));
        const attemptAvailableAt = executionState?.nextAttemptScheduleTime ?? executionState?.currentAttemptScheduledTime ??
          (retryScheduled && latestOutcome
            ? timestampMilliseconds(decodeHistoryEvent(latestOutcome).eventTime) +
              this.host.activityRetryDelay(options.retryPolicy, Math.max(1, startCount),
                outcomeAttributes?.failure)
            : Math.max(record.startTime, scheduledAt) + durationMilliseconds(options.startDelay));
        const completedEventId = Number(scheduled.workflowTaskCompletedEventId ?? 0);
        const sessionQueue = scheduled.sessionOptions?.workflowSession
          ? workflowTaskSessionWorkerQueuesByCompletedEventId.get(completedEventId) : undefined;
        const taskQueue = sessionQueue ?? options.taskQueue?.name ?? record.taskQueue;
        if (!activityRunning) activityTasks.push({
          ...key,
          kind: 'activity',
          taskQueue,
          scheduledEventId,
          availableAt: attemptAvailableAt,
          attempt: Math.max(0, attempt - 1),
        });

        const scheduleToCloseMs = durationMilliseconds(options.scheduleToCloseTimeout);
        if (scheduleToCloseMs > 0) activityTasks.push({
          ...key,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId,
          timeoutType: 'activity-schedule-to-close',
          availableAt: activityScheduledAt(history, scheduledEvent) + (record.workflowType === standaloneActivityWorkflowType
            ? durationMilliseconds(options.startDelay) : 0) + scheduleToCloseMs,
        });
        if (!activityRunning) {
          const scheduleToStartMs = durationMilliseconds(options.scheduleToStartTimeout);
          if (scheduleToStartMs > 0) activityTasks.push({
            ...key,
            kind: 'timeout',
            taskQueue: '',
            scheduledEventId,
            timeoutType: 'activity-schedule-to-start',
            availableAt: attemptAvailableAt + scheduleToStartMs,
            attempt: Math.max(0, attempt - 1), triggerAttempt: Math.max(0, attempt - 1),
          });
        } else {
          const startedAt = executionState?.startedAt ??
            (latestStart ? timestampMilliseconds(decodeHistoryEvent(latestStart).eventTime) : Date.now());
          const startedEventId = latestStart ? historyEventId(latestStart) : undefined;
          const attemptIndex = Math.max(0, attempt - 1);
          const startToCloseMs = durationMilliseconds(options.startToCloseTimeout);
          if (startToCloseMs > 0) activityTasks.push({
            ...key,
            kind: 'timeout',
            taskQueue: '',
            scheduledEventId,
            ...(startedEventId === undefined ? {} : { triggerEventId: startedEventId }),
            timeoutType: 'activity-start-to-close',
            availableAt: startedAt + startToCloseMs,
            attempt: attemptIndex, triggerAttempt: attemptIndex,
          });
          const heartbeatTimeoutMs = durationMilliseconds(options.heartbeatTimeout);
          if (heartbeatTimeoutMs > 0) {
            const heartbeat = await this.host.asyncStore.getActivityHeartbeat(key, scheduledEventId);
            activityTasks.push({
              ...key,
              kind: 'timeout',
              taskQueue: '',
              scheduledEventId,
              ...(startedEventId === undefined ? {} : { triggerEventId: startedEventId }),
              timeoutType: 'activity-heartbeat',
              availableAt: Math.max(startedAt, heartbeat?.updatedAt ?? 0) + heartbeatTimeoutMs,
              attempt: attemptIndex, triggerAttempt: attemptIndex,
            });
          }
          const workerCommandTask = this.host.workerCommandTaskForActivity(record, scheduledEventId, executionState);
          if (workerCommandTask) activityTasks.push(workerCommandTask);
        }
        return activityTasks;
      });
      for (const activityTasksForSchedule of activityTasks) {
        for (const task of activityTasksForSchedule) addTask(task);
      }
    }

    for (const initiated of childInitiations) {
      const initiatedEventId = historyEventId(initiated);
      const hasOutcome = childInitiatedEventIdsWithOutcome.has(initiatedEventId);
      if (!hasOutcome) addTask({ ...key, kind: 'child-start', taskQueue: '', scheduledEventId: initiatedEventId });
    }

    if (open) {
      const externalActions = [
        { initiatedType: EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, taskKind: 'external-cancel' as const },
        { initiatedType: EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED, taskKind: 'external-signal' as const },
      ];
      for (const action of externalActions) {
        const resolvedEventIds = externalOutcomeInitiatedEventIds.get(action.initiatedType);
        for (const initiated of externalInitiationsByType.get(action.initiatedType) ?? []) {
          const initiatedEventId = historyEventId(initiated);
          if (!resolvedEventIds?.has(initiatedEventId)) {
            addTask({ ...key, kind: action.taskKind, taskQueue: '', scheduledEventId: initiatedEventId });
          }
        }
      }
    }

    for (const task of await this.host.nexus.pendingNexusOperationTasks(key, history, Date.now())) addTask(task);

    if (!open) {
      for (const task of [...this.host.childCloseTasks(record, history), ...this.host.parentCloseTasks(record, history)]) addTask(task);
    }
    // A started workflow task owns its token. A queued retry has no scheduled event to rebuild it from.
    const keepWorkflow = running && (workflowTaskState === 'started' || workflowTaskState === 'retry');
    const taskKinds = keepWorkflow ? workflowTaskRefreshKinds.filter(kind => kind !== 'workflow') : workflowTaskRefreshKinds;
    return { tasks, taskKinds, runningActivityIds };
  }

  private async refreshWorkflowExecutionTasks(record: WorkflowRecord): Promise<void> {
    await this.host.assertWorkflowShardOwnership(record);
    const key = this.host.key(record);
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const current = await this.host.asyncStore.getWorkflow(key);
      if (!current) throw new RpcError(status.NOT_FOUND,
        `Workflow execution ${key.workflowId}/${key.runId} was not found`);
      const history = await this.host.asyncStore.listHistory(key);
      // The lease holds a transient retry's start and deadline. Buffered outcomes already
      // resolve tasks even though they have not been written to history yet.
      const retry = current.transientWorkflowTask;
      const transient = retry
        ? (await this.host.asyncStore.getLeasedWorkflowTask(key, retry.scheduledEventId))?.transientHistory ?? []
        : [];
      if (retry && !transient.length) continue;
      const buffered = await this.host.asyncStore.listBufferedWorkflowEvents(key);
      const { tasks, taskKinds, runningActivityIds } = await this.workflowTasksFromHistory(
        current, transient.length || buffered.length ? history.concat(transient, buffered) : history,
      );
      if (await this.host.asyncStore.refreshHistoryTasks(key, tasks, current.nextEventId, taskKinds, {
        expectedStateTransitionCount: current.stateTransitionCount, runningActivityIds,
      })) return;
    }
    throw new RpcError(status.ABORTED,
      `Workflow ${key.workflowId}/${key.runId} changed repeatedly while its tasks were being refreshed`);
  }
}
