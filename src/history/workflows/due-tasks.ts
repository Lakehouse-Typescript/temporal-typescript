/**
 * Background processing of due History tasks: one pass over every namespace (processDueTimers) that leases and
 * handles timer, timeout, worker-command, child/parent-close, external-workflow, Nexus and callback tasks with a
 * per-namespace bound; timer firing; worker-command dispatch; workflow retention; and the workflow heartbeat
 * notification the service's store proxy triggers after an append.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * Writes the service's nexusExternalDispatches counter and workflowRetentionCursor; retention rejects
 * the queryWaiters of expired runs.
 *
 * Ordering: a handler that throws leaves its task leased, so it is retried after the lease expires. The exception is
 * a write conflict (WorkflowHistoryConflictError: the workflow's history changed between the handler's read and its
 * commit, for example a signal was appended): the commit wrote nothing and the task is still leased, so the handler
 * runs again at once, up to dueTaskConflictRetries times, and re-reads the workflow. Timeout and child/external tasks
 * are handed to other components through the host, so the service's own methods (and test overrides of them) are
 * what run.
 */
import { performance } from 'node:perf_hooks';
import { fingerprint32 as farmHashFingerprint32 } from 'farmhashjs';
import { status } from '@grpc/grpc-js';
import { workerCommandsProto } from '../../temporal-proto.js';
import { WorkflowHistoryConflictError, type LeasedTask, type NewTask, type NamespaceRecord, type WorkflowKey } from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import type { DispatchWorkerCommandResponse } from '../../matching/matching-rpc-types.js';
import type { WorkflowControlHistoryState } from '../history-read-cache.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  EventType,
  historyEvent,
  historyEventId,
  timestamp,
} from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import {
  historyEventType,
  isOpenWorkflow,
  taskTokenBytes,
  timestampMilliseconds,
} from '../workflow-service-helpers.js';
import { workflowTimeSkippingState } from '../time-skipping/time-skipping-service.js';
import { nexusExternalTaskLeaseMs } from '../nexus/nexus-http.js';
import { CHASM_DELETE_EXECUTION_TASK_TYPE_ID } from '../../chasm/registry.js';
import {
  dueTaskBatchLimit,
  workflowHeartbeatNotificationBufferedInputMetrics,
  workflowHeartbeatNotificationMetricEventType,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/**
 * How many times a due task whose commit lost a write race (WorkflowHistoryConflictError) is handled again at once
 * before it is left leased until its lease expires.
 */
const dueTaskConflictRetries = 3;
const maximumWorkerCommandAttempts = 30;

function workflowHeartbeatNotificationBufferedInputMetricsFromSummary(
  historyState: WorkflowControlHistoryState,
  appendedInputEvents: readonly Uint8Array[],
): ReturnType<typeof workflowHeartbeatNotificationBufferedInputMetrics> | undefined {
  const startedEventId = historyState.lastWorkflowTaskStartedEventId;
  if (startedEventId === undefined) return [];
  const taskIsStarted = historyState.workflowTaskState === 'started';
  const closedEventId = historyState.lastWorkflowTaskClosedEventId;
  if (taskIsStarted) {
    if (closedEventId !== undefined && closedEventId > startedEventId) return undefined;
  } else if (closedEventId === undefined || closedEventId <= startedEventId) {
    return undefined;
  }

  const metrics: ReturnType<typeof workflowHeartbeatNotificationBufferedInputMetrics> = [];
  for (const event of appendedInputEvents) {
    const eventId = historyEventId(event);
    if (eventId <= startedEventId) return undefined;
    const belongsToLatestTask = taskIsStarted || eventId < closedEventId!;
    if (!belongsToLatestTask) {
      if (eventId === closedEventId) return undefined;
      continue;
    }
    const firstInputEventId = historyState.workflowTaskFirstInputEventId;
    if (firstInputEventId === undefined || firstInputEventId <= startedEventId ||
      (!taskIsStarted && firstInputEventId >= closedEventId!)) return undefined;
    const eventType = historyEventType(event);
    metrics.push({
      eventType: workflowHeartbeatNotificationMetricEventType(eventType),
      estimatedFirstInput: eventId === firstInputEventId,
      ...(eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
        ? { operation: 'workflow_context' } : {}),
    });
  }
  return metrics;
}

/** Members of TemporalWorkflowService that DueTaskProcessor uses; see WorkflowServiceHost. */
export type DueTaskProcessorHost = Pick<WorkflowServiceHost,
  | 'archival' | 'asyncStore' | 'autoResetPointsLimitForNamespace' | 'callbacks' | 'key' | 'matchingClient'
  | 'nextWorkflowTask' | 'nexus' | 'nexusExternalDispatches' | 'processChildCloseTask' | 'processChildStartTask'
  | 'processExternalWorkflowTask' | 'processParentCloseTask' | 'processTimeoutTask' | 'prometheusMetrics'
  | 'queryWaiters' | 'requireNamespaceByIdAsync' | 'searchAttributeValueSizeLimitForNamespace'
  | 'timeSkipping' | 'workflowExecutionInfo' | 'workflowRetentionCursor'
  | 'workflowControlHistoryState'
  | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowTaskScheduledEvent'
  | 'workflowTaskTimeoutFromHistory' | 'workflowWrites'
>;

export class DueTaskProcessor {
  constructor(private readonly host: DueTaskProcessorHost) {}

  private tryReserveNexusExternalDispatch(): (() => void) | undefined {
    if (this.host.nexusExternalDispatches >= 8) return undefined;
    this.host.nexusExternalDispatches++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.host.nexusExternalDispatches--;
    };
  }

  async maybeDispatchWorkflowHeartbeatNotification(
    key: WorkflowKey,
    appendedInputEvents: readonly Uint8Array[],
  ): Promise<void> {
    if (!this.host.prometheusMetrics && !this.host.matchingClient) return;
    const historyState = await this.host.workflowControlHistoryState(key, '');
    if (!this.host.prometheusMetrics && historyState.workflowTaskState !== 'started') return;
    const workflow = await this.host.asyncStore.getWorkflow(key);
    if (!workflow || workflow.status !== 'running') return;
    const namespace = await this.host.requireNamespaceByIdAsync(key.namespaceId);
    const summaryMetrics = workflowHeartbeatNotificationBufferedInputMetricsFromSummary(
      historyState, appendedInputEvents,
    );
    const metrics = summaryMetrics ?? workflowHeartbeatNotificationBufferedInputMetrics(
      await this.host.asyncStore.listHistory(key), appendedInputEvents,
    );
    for (const metric of metrics) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationBufferedInput(
        namespace.name,
        metric.eventType,
        metric.estimatedFirstInput,
        metric.operation,
      );
    }
    if (historyState.workflowTaskState !== 'started') return;

    const rolloutPercent = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowHeartbeatNotificationRolloutPercentForNamespace(namespace.name);
    if (rolloutPercent <= 0) return;
    if (rolloutPercent < 100) {
      const threshold = Math.floor(rolloutPercent / 100 * 0xffff_ffff);
      const fingerprint = farmHashFingerprint32(`${namespace.name}\0${key.workflowId}`) >>> 0;
      if (fingerprint >= threshold) return;
    }

    const scheduledEventId = historyState.workflowTaskScheduledEventId ?? 0;
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) return;
    const firstInputEvent = appendedInputEvents.find(data =>
      historyEventId(data) === historyState.workflowTaskFirstInputEventId);
    if (!firstInputEvent) return;

    const triggerEventType = workflowHeartbeatNotificationMetricEventType(historyEventType(firstInputEvent));
    const workerControlTaskQueue = historyState.workflowTaskWorkerControlTaskQueue ?? '';
    if (!workerControlTaskQueue) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'whn_not_supported',
      );
      return;
    }
    if (!this.host.matchingClient) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'internal_error',
      );
      return;
    }

    let task: LeasedTask | undefined;
    try {
      task = await this.host.asyncStore.getLeasedWorkflowTask(key, scheduledEventId);
    } catch (error) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'whn_build_error',
      );
      console.warn(`Workflow heartbeat notification task lookup failed for ${key.workflowId}`, error);
      return;
    }
    if (!task) return;
    if (!task.taskToken) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'whn_build_error',
      );
      return;
    }
    let requestPayload: Uint8Array;
    try {
      requestPayload = workerCommandsProto.ExecuteCommandsRequest.encode({
        commands: [{
          workflowHeartbeatNotification: {
            taskToken: taskTokenBytes(task.taskToken),
            execution: { workflowId: key.workflowId, runId: key.runId },
          },
        }],
      }).finish();
    } catch (error) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'internal_error',
      );
      console.warn(`Workflow heartbeat notification encoding failed for ${key.workflowId}`, error);
      return;
    }
    const timeoutMs = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowHeartbeatNotificationDispatchTimeoutMsForNamespace(namespace.name);
    const dispatchStartedAt = performance.now();
    let result: DispatchWorkerCommandResponse;
    try {
      result = await this.host.matchingClient.dispatchWorkerCommand(key.namespaceId, workerControlTaskQueue, {
        variant: 'startOperation',
        startOperation: {
          service: 'temporal.api.nexusservices.workerservice.v1.WorkerService',
          operation: 'ExecuteCommands',
          payload: {
            metadata: { encoding: Buffer.from('binary/protobuf') },
            data: requestPayload,
          },
        },
      }, timeoutMs);
    } catch (error) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationDispatchLatency(
        namespace.name, triggerEventType, performance.now() - dispatchStartedAt,
      );
      const resultType = error && typeof error === 'object' &&
        Number((error as { code?: unknown }).code) === status.DEADLINE_EXCEEDED
        ? 'dispatch_timeout' : 'dispatch_error';
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(namespace.name, triggerEventType, resultType);
      console.warn(`Workflow heartbeat notification dispatch failed for ${key.workflowId}`, error);
      return;
    }
    this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationDispatchLatency(
      namespace.name, triggerEventType, performance.now() - dispatchStartedAt,
    );
    if (result.timedOut === true) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'dispatch_timeout',
      );
      return;
    }
    if (result.failureJson) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'worker_error',
      );
      console.warn(`Workflow heartbeat notification was rejected for ${key.workflowId}`, result.failureJson);
      return;
    }

    const responsePayload = result.responsePayload instanceof Uint8Array
      ? result.responsePayload : new Uint8Array();
    let response: { results: unknown[] };
    try {
      response = workerCommandsProto.ExecuteCommandsResponse.decode(responsePayload);
    } catch (error) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'invalid_response',
      );
      console.warn(`Workflow heartbeat notification response could not be decoded for ${key.workflowId}`, error);
      return;
    }
    const commandResult = response.results.length === 1
      ? response.results[0] as { workflowHeartbeatNotification?: { outcome?: unknown } } | undefined
      : undefined;
    const heartbeatResult = commandResult?.workflowHeartbeatNotification;
    const outcome = Number(heartbeatResult?.outcome ?? -1);
    const outcomeResults: Record<number, string> = {
      0: 'OUTCOME_UNSPECIFIED',
      1: 'OUTCOME_ACCEPTED',
      2: 'OUTCOME_TASK_TOKEN_MISMATCH',
    };
    const resultType = outcomeResults[outcome];
    if (!heartbeatResult || resultType === undefined) {
      this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(
        namespace.name, triggerEventType, 'invalid_response',
      );
      console.warn(`Workflow heartbeat notification response was invalid for ${key.workflowId}`);
      return;
    }
    this.host.prometheusMetrics?.recordWorkflowHeartbeatNotificationResult(namespace.name, triggerEventType, resultType);
  }

  /**
   * One pass of the History background processors: timers, timeouts, worker commands, child and
   * external-workflow tasks, Nexus dispatches and callbacks, for every namespace.
   *
   * Failures are isolated: an error in one task is logged and the pass moves on (the task stays
   * leased and is retried when its lease expires), and an error in one namespace does not stop the
   * others. A write conflict is not a failure: the task is handled again at once (see handleDueTask). Each kind is bounded per namespace per pass so one busy namespace cannot starve the
   * rest; whatever is left is picked up by the next pass.
   */
  async processDueTimers(options: {
    skipInternalTransferTasks?: boolean;
    skipTimerAndTimeoutTasks?: boolean;
    shouldStop?: () => boolean;
  } = {}): Promise<number> {
    let processed = 0;
    const shouldStop = options.shouldStop ?? (() => false);
    if (shouldStop()) return 0;
    const skippedTimes = new Map<string, Set<number>>();
    await this.host.timeSkipping.advanceDueWorkflows();
    for (const namespace of await this.host.asyncStore.listNamespaces()) {
      if (shouldStop()) break;
      try {
        processed += await this.processDueNamespaceTasks(namespace, skippedTimes,
          !options.skipInternalTransferTasks, !options.skipTimerAndTimeoutTasks, shouldStop);
      } catch (error) {
        console.error(`Background task pass failed for namespace ${namespace.name}`, error);
      }
    }
    if (!shouldStop() && await this.host.asyncStore.isHistoryClusterLeader()) {
      await this.host.timeSkipping.advanceTestServiceSleepTargetIfIdle();
    }
    return processed;
  }

  private async processDueNamespaceTasks(
    namespace: NamespaceRecord,
    skippedTimes: Map<string, Set<number>>,
    processInternalTransferTasks = true,
    processTimerAndTimeoutTasks = true,
    shouldStop: () => boolean = () => false,
  ): Promise<number> {
    let processed = 0;
    // Timers and timeouts change only their own workflow, so they take its turn in the process's per-workflow write
    // order (WorkflowWriteSerializer) instead of losing commits to a signal burst. Child, parent and external tasks
    // act on a second workflow and stay outside it, so two workflows never wait on each other.
    if (processTimerAndTimeoutTasks) {
      processed += await this.drainDueTasks(namespace, 'timer', 'temporal-timer-processor', 30_000,
        task => this.host.workflowWrites.run(task, () => this.fireTimerTask(task, skippedTimes)),
        { shouldStop });
      processed += await this.drainDueTasks(namespace, 'timeout', 'temporal-timeout-processor', 30_000,
        task => this.host.workflowWrites.run(task, () => this.host.processTimeoutTask(task)),
        { shouldStop });
    }
    processed += await this.processDueWorkerCommandTasks(namespace.id, shouldStop);
    if (processInternalTransferTasks) {
      for (const kind of ['child-start', 'child-close', 'parent-close', 'external-signal', 'external-cancel'] as const) {
        processed += await this.drainDueTasks(namespace, kind, 'temporal-child-processor', 30_000, task => {
          if (kind === 'child-start') return this.host.processChildStartTask(task);
          if (kind === 'child-close') return this.host.processChildCloseTask(task);
          if (kind === 'parent-close') return this.host.processParentCloseTask(task);
          return this.host.processExternalWorkflowTask(task);
        }, { shouldStop });
      }
    }
    for (const kind of ['nexus-external', 'nexus-external-cancel', 'nexus-http-callback'] as const) {
      processed += await this.drainDueTasks(namespace, kind, 'temporal-nexus-http-processor', nexusExternalTaskLeaseMs(),
        async task => {
          if (kind === 'nexus-http-callback') await this.host.nexus.processNexusHttpCallbackTask(task);
          else await this.host.nexus.processExternalNexusTask(task);
        }, {
          canLease: () => this.host.nexusExternalDispatches < 8,
          // A Nexus handler calls out over HTTP before it commits, so it is not re-run at once on a conflict.
          retryConflicts: false,
          reserveSlot: () => this.tryReserveNexusExternalDispatch(),
          shouldStop,
        });
    }
    if (!shouldStop()) processed += await this.host.callbacks.processDueCallbackDeliveries(namespace, dueTaskBatchLimit);
    return processed;
  }

  /**
   * Leases and handles due tasks of one kind for one namespace, at most `dueTaskBatchLimit` per
   * call. A task whose handler throws is logged and left leased, so it is retried after its lease
   * expires instead of being leased again in a tight loop; a write conflict is retried at once
   * (see handleDueTask) unless `retryConflicts` is false.
   */
  private async drainDueTasks(
    namespace: NamespaceRecord,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number,
    handle: (task: LeasedTask) => Promise<void>,
    options: {
      canLease?: () => boolean;
      retryConflicts?: boolean;
      reserveSlot?: () => (() => void) | undefined;
      shouldStop?: () => boolean;
    } = {},
  ): Promise<number> {
    const { canLease = () => true, retryConflicts = true, reserveSlot, shouldStop = () => false } = options;
    let processed = 0;
    while (processed < dueTaskBatchLimit && !shouldStop() && canLease()) {
      const releaseSlot = reserveSlot?.();
      if (reserveSlot && !releaseSlot) break;
      try {
        const task = await this.host.asyncStore.leaseTask(namespace.id, '', kind, owner, leaseMs, shouldStop);
        if (!task) break;
        processed++;
        await this.handleDueTask(namespace, kind, task, handle, retryConflicts ? dueTaskConflictRetries : 0);
      } finally {
        releaseSlot?.();
      }
    }
    return processed;
  }

  /**
   * Runs the handler of one leased task. A WorkflowHistoryConflictError means the workflow changed
   * between the handler's read and its commit, typically because a signal or another task's events
   * were appended. The failed commit wrote nothing and the task is still leased, so the handler runs
   * again at once and re-reads the workflow, up to `conflictRetries` times; waiting for the lease to
   * expire would fire the timer or timeout up to a lease (30 s) late. Any other error, or a conflict
   * that persists, leaves the task leased until its lease expires.
   */
  private async handleDueTask(
    namespace: NamespaceRecord,
    kind: NewTask['kind'],
    task: LeasedTask,
    handle: (task: LeasedTask) => Promise<void>,
    conflictRetries: number,
  ): Promise<void> {
    const description = `${kind} task for ${namespace.name}/${task.workflowId}/${task.runId} (event ${task.scheduledEventId})`;
    for (let attempt = 0; ; attempt++) {
      try {
        await handle(task);
        return;
      } catch (error) {
        if (!(error instanceof WorkflowHistoryConflictError)) {
          console.error(`Failed to process ${description}; it will be retried when its lease expires`, error);
          return;
        }
        if (attempt >= conflictRetries) {
          console.warn(`The ${description} conflicted with concurrent writes to the workflow ` +
            `${attempt + 1} time(s); it will be retried when its lease expires`, error);
          return;
        }
        console.debug(`The ${description} conflicted with a concurrent write to the workflow; handling it again`);
      }
    }
  }

  /** Appends TimerFired (and a workflow task when none is pending) for a due timer task. */
  private async fireTimerTask(task: LeasedTask, skippedTimes: Map<string, Set<number>>): Promise<void> {
    const key = this.host.key(task);
    const record = await this.host.asyncStore.getWorkflow(key);
    if (!record || !isOpenWorkflow(record.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const history = await this.host.asyncStore.listHistory(key);
    const indexed = history[task.scheduledEventId - 1];
    const startIndex = indexed && historyEventId(indexed) === task.scheduledEventId
      ? task.scheduledEventId - 1
      : history.findIndex(data => historyEventId(data) === task.scheduledEventId);
    const started = startIndex < 0 ? undefined : decodeHistoryEvent(history[startIndex]!);
    const timer = started?.timerStartedEventAttributes;
    if (!started || !timer) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    // A cancellation or firing must follow its own TimerStarted, even if a timer ID was reused.
    for (let index = startIndex + 1; index < history.length; index++) {
      const data = history[index]!;
      const type = historyEventType(data);
      if (type !== EventType.EVENT_TYPE_TIMER_CANCELED && type !== EventType.EVENT_TYPE_TIMER_FIRED) continue;
      const event = decodeHistoryEvent(data);
      const outcome = type === EventType.EVENT_TYPE_TIMER_CANCELED
        ? event.timerCanceledEventAttributes : event.timerFiredEventAttributes;
      if (Number(outcome?.startedEventId) === task.scheduledEventId) {
        await this.host.asyncStore.completeTask(task.taskToken);
        return;
      }
    }
    const timerDeadline = timestampMilliseconds(started.eventTime) + durationMilliseconds(timer.startToFireTimeout);
    const wallClockTime = Date.now();
    const testServiceState = await this.host.asyncStore.getTestServiceTimeSkippingState(wallClockTime);
    const serverTime = testServiceState?.enabled ? testServiceState.currentTime : wallClockTime;
    const firingTime = Math.max(wallClockTime, serverTime, timerDeadline);
    const workflowKey = JSON.stringify(key);
    const skippedForWorkflow = skippedTimes.get(workflowKey) ?? new Set<number>();
    const events: Uint8Array[] = [];
    // Wall-clock timers need neither the virtual clock nor a full decode of the time-skipping configuration.
    const skipsTime = timerDeadline > serverTime && timerDeadline > record.startTime &&
      !skippedForWorkflow.has(timerDeadline) &&
      timerDeadline > timestampMilliseconds(decodeHistoryEvent(history[history.length - 1]!).eventTime) &&
      !history.some(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED &&
        timestampMilliseconds(decodeHistoryEvent(data).workflowExecutionTimeSkippingTransitionedEventAttributes?.targetTime) === timerDeadline);
    if (skipsTime) {
      const timeSkipping = workflowTimeSkippingState(record, history);
      const reachedFastForwardTarget = timeSkipping.config?.enabled === true &&
        timeSkipping.fastForwardTargetTime !== undefined &&
        timerDeadline >= timeSkipping.fastForwardTargetTime;
      events.push(historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
        'workflowExecutionTimeSkippingTransitionedEventAttributes', {
          targetTime: timestamp(timerDeadline),
          disabledAfterFastForward: reachedFastForwardTarget,
          wallClockTime: timestamp(wallClockTime),
        }, firingTime, { workerMayIgnore: true }));
    }
    const timerFiredEventId = record.nextEventId + events.length;
    events.push(historyEvent(timerFiredEventId, EventType.EVENT_TYPE_TIMER_FIRED, 'timerFiredEventAttributes', {
      timerId: timer.timerId ?? '',
      startedEventId: task.scheduledEventId,
    }, firingTime));
    // A transient retry owns the workflow even though its start is not yet in persisted History.
    const eventId = record.nextEventId + events.length;
    const tasks = this.host.nextWorkflowTask(record, history, key, eventId);
    if (tasks.length) {
      events.push(await this.host.workflowTaskScheduledEvent(eventId, record, 1, this.host.workflowTaskTimeoutFromHistory(history), firingTime));
      tasks[0]!.availableAt = wallClockTime;
    }
    // A conflicting commit throws and is handled again against the new history (handleDueTask), so the skipped
    // time is only recorded once the commit that skips it has succeeded.
    if (!await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, key, events, {
      newTasks: tasks,
    })) {
      // Lost race: the timer task is no longer leased (it was canceled, or the run closed or was reset), so
      // whatever completed it owns the timer now.
      console.debug(`Timer task for ${key.workflowId}/${key.runId} (event ${task.scheduledEventId}) ` +
        'was completed concurrently and did not fire');
      return;
    }
    if (skipsTime) {
      skippedForWorkflow.add(timerDeadline);
      skippedTimes.set(workflowKey, skippedForWorkflow);
    }
  }

  async processCassandraTimerTask(task: LeasedTask): Promise<void> {
    if (task.kind !== 'timer' && task.kind !== 'timeout') {
      throw new TypeError(`Unsupported Cassandra timer task kind: ${task.kind}`);
    }
    const namespace = await this.host.asyncStore.getNamespaceById(task.namespaceId);
    if (!namespace) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    await this.handleDueTask(namespace, task.kind, task, () => this.host.workflowWrites.run(task, () =>
      task.kind === 'timer' ? this.fireTimerTask(task, new Map()) : this.host.processTimeoutTask(task)), dueTaskConflictRetries);
  }

  private async processDueWorkerCommandTasks(namespaceId: string, shouldStop: () => boolean): Promise<number> {
    let processed = 0;
    while (processed < dueTaskBatchLimit && !shouldStop()) {
      let batchTaskQueue: string | undefined;
      const entries: Array<{ task: LeasedTask; command: Record<string, unknown> }> = [];
      let leasedCount = 0;
      for (let index = 0; index < 50 && processed < dueTaskBatchLimit && !shouldStop(); index++) {
        const task = await this.host.asyncStore.leaseTask(namespaceId, batchTaskQueue ?? '', 'worker-command',
          'temporal-worker-command-processor', 15_000, shouldStop);
        if (!task) break;
        leasedCount++;
        processed++;
        if (task.attempt > maximumWorkerCommandAttempts) {
          await this.host.asyncStore.completeTask(task.taskToken);
          continue;
        }
        let taskQueue = task.taskQueue;
        let workerTaskToken = task.workerCommandTaskToken;
        if (!taskQueue || !workerTaskToken) {
          const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(task), task.scheduledEventId);
          if (executionState?.state === 'started') {
            taskQueue ||= executionState.workerControlTaskQueue ?? '';
            workerTaskToken ||= executionState.workerTaskToken ?? '';
          }
        }
        if (!taskQueue || !workerTaskToken) {
          await this.host.asyncStore.completeTask(task.taskToken);
          continue;
        }
        if (batchTaskQueue === undefined) batchTaskQueue = taskQueue;
        if (taskQueue !== batchTaskQueue) {
          throw new Error('Worker command lease returned a task from a different queue');
        }
        entries.push({
          task,
          command: { cancelActivity: { taskToken: taskTokenBytes(workerTaskToken) } },
        });
      }
      if (leasedCount === 0) break;
      if (!batchTaskQueue || entries.length === 0) continue;
      const taskQueue = batchTaskQueue;
      const commands = entries.map(entry => entry.command);
      const completeAtAttemptLimit = async (): Promise<void> => {
        await Promise.all(entries
          .filter(entry => entry.task.attempt >= maximumWorkerCommandAttempts)
          .map(entry => this.host.asyncStore.completeTask(entry.task.taskToken)));
      };
      try {
        const requestPayload = workerCommandsProto.ExecuteCommandsRequest.encode({ commands }).finish();
        const result = this.host.matchingClient
          ? await this.host.matchingClient.dispatchWorkerCommand(namespaceId, taskQueue, {
              variant: 'startOperation',
              startOperation: {
                service: 'temporal.api.nexusservices.workerservice.v1.WorkerService',
                operation: 'ExecuteCommands',
                payload: {
                  metadata: { encoding: Buffer.from('binary/protobuf') },
                  data: requestPayload,
                },
              },
            }, 5_000)
          : { timedOut: true };
        if (result.timedOut) {
          // A missing poller is transient; keep the task leased for another attempt until the cap is reached.
          await completeAtAttemptLimit();
          continue;
        }
        if (result.failureJson) {
          console.warn(`Worker command was rejected by the worker on ${taskQueue}`, result.failureJson);
          await Promise.all(entries.map(entry => this.host.asyncStore.completeTask(entry.task.taskToken)));
          continue;
        }
        const responsePayload = result.responsePayload instanceof Uint8Array
          ? result.responsePayload : new Uint8Array();
        let response: { results: unknown[] };
        try {
          response = workerCommandsProto.ExecuteCommandsResponse.decode(responsePayload);
        } catch (error) {
          console.warn(`Worker command response from ${taskQueue} could not be decoded`, error);
          await completeAtAttemptLimit();
          continue;
        }
        const responseHasCancellationResultForEveryCommand = response.results.length === entries.length &&
          response.results.every(result => {
            if (!result || typeof result !== 'object') return false;
            const cancelActivity = (result as { cancelActivity?: unknown }).cancelActivity;
            return cancelActivity !== null && typeof cancelActivity === 'object' && !Array.isArray(cancelActivity);
          });
        if (!responseHasCancellationResultForEveryCommand) {
          console.warn(`Worker command response from ${taskQueue} did not acknowledge all cancellation commands ` +
            `(expected ${entries.length} results, received ${response.results.length}); retrying until the attempt cap`);
          await completeAtAttemptLimit();
          continue;
        }
        await Promise.all(entries.map(entry => this.host.asyncStore.completeTask(entry.task.taskToken)));
      } catch (error) {
        await completeAtAttemptLimit();
        console.error(`Worker command dispatch to ${taskQueue} failed`, error);
      }
    }
    return processed;
  }

  async processDueWorkflowRetention(now: number, limit: number): Promise<number> {
    let result: Awaited<ReturnType<NativeAsyncEventStore['processDueWorkflowRetention']>>;
    let archiveFailure: AggregateError | undefined;
    let candidates = await this.host.asyncStore.listDueWorkflowRetention(now, limit, this.host.workflowRetentionCursor);
    if (candidates.length === 0 && this.host.workflowRetentionCursor) {
      this.host.workflowRetentionCursor = undefined;
      candidates = await this.host.asyncStore.listDueWorkflowRetention(now, limit);
    }
    if (candidates.length > 0) this.host.workflowRetentionCursor = candidates.at(-1);
    const archivedKeys: WorkflowKey[] = [];
    const archiveFailures: unknown[] = [];
    for (const key of candidates) {
      const namespace = await this.host.asyncStore.getNamespaceById(key.namespaceId);
      if (!namespace) continue;
      const historyEnabled = this.host.archival.archivalEnabled(namespace.historyArchivalState, namespace.historyArchivalUri,
        'TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY');
      const visibilityEnabled = this.host.archival.archivalEnabled(namespace.visibilityArchivalState, namespace.visibilityArchivalUri,
        'TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY');
      if (!historyEnabled && !visibilityEnabled) {
        archivedKeys.push(key);
        continue;
      }
      const archived = await this.host.asyncStore.getArchivedWorkflow(key, visibilityEnabled);
      if (!archived) {
        if (await this.host.asyncStore.getWorkflow(key)) {
          archiveFailures.push(new Error(`Workflow ${key.workflowId}/${key.runId} has no archived history record`));
        }
        continue;
      }
      try {
        if (historyEnabled) {
          const archiver = this.host.archival.historyArchiverForNamespace(namespace);
          const eventCount = archived.workflow.nextEventId - 1;
          if (!Number.isSafeInteger(eventCount) || eventCount < 0) {
            throw new RangeError('Archived workflow History event count is invalid');
          }
          if (!visibilityEnabled && archiver.archiveFrom) {
            await archiver.archiveFrom(
              key,
              archived.workflow,
              eventCount,
              (afterEventId, pageSize) => this.host.asyncStore.listHistoryPage(key, afterEventId, pageSize, true),
            );
          } else {
            const history = visibilityEnabled
              ? archived.history
              : await this.host.archival.readArchivedWorkflowHistory(key, eventCount);
            await archiver.archive(key, archived.workflow, history);
          }
        }
        if (visibilityEnabled) {
          const searchAttributes = await this.host.archival.archivedSearchAttributes(
            namespace.id, archived.history, archived.workflow.reportedProblems, key,
          );
          await this.host.archival.visibilityArchiverForNamespace(namespace).archive(
            key,
            archived.workflow,
            this.host.workflowExecutionInfo(
              archived.workflow,
              archived.history,
              undefined,
              this.host.searchAttributeValueSizeLimitForNamespace(namespace.name),
              this.host.autoResetPointsLimitForNamespace(namespace.name),
              namespace.customSearchAttributeAliases,
            ),
            searchAttributes,
          );
        }
        archivedKeys.push(key);
      } catch (error) {
        archiveFailures.push(error);
      }
    }
    if (candidates.length > 0) {
      result = await this.host.asyncStore.processDueWorkflowRetention(now, limit, archivedKeys);
      if (archiveFailures.length > 0) {
        archiveFailure = new AggregateError(archiveFailures,
          'Workflow archival failed; retention will retry on the next pass');
      }
      await this.host.asyncStore.scheduleChasmRetentionDeletions(now, limit, CHASM_DELETE_EXECUTION_TASK_TYPE_ID);
    } else {
      [result] = await Promise.all([
        this.host.asyncStore.processDueWorkflowRetention(now, limit),
        this.host.asyncStore.scheduleChasmRetentionDeletions(now, limit, CHASM_DELETE_EXECUTION_TASK_TYPE_ID),
      ]);
    }
    if (archiveFailure) throw archiveFailure;
    for (const queryId of result.expiredQueryIds) {
      const waiter = this.host.queryWaiters.get(queryId);
      if (!waiter) continue;
      waiter.timeout.clear();
      this.host.queryWaiters.delete(queryId);
      waiter.reject(new RpcError(status.NOT_FOUND, 'Workflow execution expired'));
    }
    return result.deletedExecutionCount;
  }
}
