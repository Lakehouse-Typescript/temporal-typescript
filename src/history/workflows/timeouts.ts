/**
 * Timeout tasks: workflow run/execution timeouts (including retry and cron successors), workflow-task
 * schedule-to-start, start-to-close and sticky timeouts, activity timeouts and retries, and the construction of
 * activity timeout tasks.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: runs on leased timeout tasks from the due-task pass; an activity timeout acts only if the activity is
 * still on the attempt the task was created for (activityTimeoutCreatedAttempt), which fences a timeout racing
 * with a completion. A commit that moves an activity to its next attempt replaces all of the activity's timeout
 * tasks in the same transaction (replaceActivityTimeoutsForScheduledEventId, re-adding the schedule-to-close
 * timeout), so of two concurrent transitions from attempt N (a worker failure and a timeout, or two timeouts) only
 * the first commits; the other finds its task completed and its commit reports `false`, which is a lost race.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import { ActivityTimeoutConflictError, deferredActivityTimeoutAt, WorkflowBufferedEventsConflictError } from '../../domain.js';
import type { CompleteTaskOptions } from '../../persistence/store.js';
import type {
  ActivityExecutionStateRecord,
  ActivityPauseRecord,
  LeasedTask,
  NewTask,
  WorkflowRecord,
  WorkflowTaskCompletionMutation,
} from '../../domain.js';
import {
  activityOutcomeAttributes,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  historyEventsWithIds,
  workflowTaskHistorySnapshot,
} from '../events.js';
import { historyEventType, isOpenWorkflow, timestampMilliseconds } from '../workflow-service-helpers.js';
import {
  RetryState,
  TimeoutType,
  activityTimeoutCreatedAttempt,
  closedActivityScheduledEventIds,
  historyState,
  standaloneActivityWorkflowType,
  timeoutTypeEnumValues,
  workflowStartDelayDeadline,
  workflowStartDelayTask,
  WorkflowActivityHistoryIndex,
  activityScheduledAt,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import type { EffectiveActivityOptions } from './activity-state.js';

/**
 * The schedule-to-close timeout task of an activity (none when it has no schedule-to-close timeout). A commit that
 * replaces the activity's timeout tasks (replaceActivityTimeoutsForScheduledEventId) re-adds it, because its deadline
 * spans every attempt.
 */
export function activityScheduleToCloseTimeoutTasks(
  record: WorkflowRecord,
  scheduledEventId: number,
  scheduledAt: number | undefined,
  scheduleToCloseTimeout: Parameters<typeof durationMilliseconds>[0],
  startDelay?: Parameters<typeof durationMilliseconds>[0],
): NewTask[] {
  const scheduleToCloseMs = durationMilliseconds(scheduleToCloseTimeout);
  if (scheduleToCloseMs <= 0) return [];
  const scheduleTime = record.workflowType === standaloneActivityWorkflowType
    ? record.startTime
    : scheduledAt ?? record.startTime;
  return [{
    namespaceId: record.namespaceId,
    workflowId: record.workflowId,
    runId: record.runId,
    kind: 'timeout',
    taskQueue: '',
    scheduledEventId,
    timeoutType: 'activity-schedule-to-close',
    availableAt: scheduleTime + (record.workflowType === standaloneActivityWorkflowType
      ? durationMilliseconds(startDelay) : 0) + scheduleToCloseMs,
  }];
}

export function deferPausedActivityTimeouts(tasks: NewTask[], pause: ActivityPauseRecord | undefined): void {
  if (!pause?.paused) return;
  const deferredAt = deferredActivityTimeoutAt(pause);
  for (const task of tasks) {
    if (task.kind === 'timeout' && task.timeoutType?.startsWith('activity-')) task.availableAt = deferredAt;
  }
}

/**
 * Logs a timeout commit that reported `false`: the timeout task was no longer leased because a concurrent
 * transition (a worker response, another timeout, a reset or the workflow closing) completed it first. That
 * transition owns the activity or workflow task now, so the timeout has nothing left to do.
 */
function timeoutLostRace(task: LeasedTask, action: string): void {
  console.debug(`Timeout task ${task.timeoutType ?? ''} for ${task.namespaceId}/${task.workflowId}/${task.runId} ` +
    `(event ${task.scheduledEventId}) lost a race and was not applied: ${action}`);
}

/** Members of TemporalWorkflowService that TimeoutProcessor uses; see WorkflowServiceHost. */
export type TimeoutProcessorHost = Pick<WorkflowServiceHost,
  | 'activityOptionsForAsync'
  | 'activityPauseRequested' | 'activityRetryDelay' | 'activityRetryPlan' | 'activitySessionWorkerQueue'
  | 'activityStartedEventFromExecutionState' | 'applyStandaloneActivityResetAsync' | 'asyncStore'
  | 'childCloseTasks' | 'clearPendingActivityResetMutation' | 'key'
  | 'nextWorkflowTask' | 'nexus' | 'parentCloseTasks' | 'processSessionWorkerLossTimeout'
  | 'reportedProblemsForWorkflowTask' | 'reserveWorkflowBusinessIdReuse' | 'scheduledActivityExecutionState'
  | 'sessionWorkerActivityState' | 'sessionWorkerHeartbeatTimeoutMs' | 'workflowActivityResetTasksAsync'
  | 'workflowCloseActivityWorkerCommandTasks' | 'workflowCronSuccessor' | 'workflowEventTime'
  | 'workflowRetryPlan' | 'workflowRules' | 'workflowSessionBinding'
  | 'workflowTaskAttemptsSinceLastSuccessAfterProblem' | 'workflowTaskCompletionPagination'
  | 'workflowTaskScheduledEvent' | 'workflowTaskScheduledEventFromHistory' | 'workflowTaskSessionInfo' | 'workflowTaskTimeoutFromHistory'
>;

export class TimeoutProcessor {
  constructor(private readonly host: TimeoutProcessorHost) {}

  async processTimeoutTask(task: LeasedTask): Promise<void> {
    for (let attempt = 0; ; attempt += 1) {
      try {
        return await this.processTimeoutTaskOnce(task);
      } catch (error) {
        if (attempt >= 3 || !(error instanceof WorkflowBufferedEventsConflictError ||
          error instanceof ActivityTimeoutConflictError)) throw error;
      }
    }
  }

  private async processTimeoutTaskOnce(task: LeasedTask): Promise<void> {
    const key = this.host.key(task);
    const record = await this.host.asyncStore.getWorkflow(key);
    const history = record ? await this.host.asyncStore.listHistory(key) : [];
    if (!record || !isOpenWorkflow(record.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      this.host.workflowTaskCompletionPagination.clearWorkflow(task.namespaceId, task.workflowId, task.runId);
      return;
    }
    if (task.timeoutType === 'workflow-start-delay') {
      const deadline = workflowStartDelayDeadline(history);
      if (deadline === undefined || record.status === 'paused') {
        await this.host.asyncStore.completeTask(task.taskToken);
        return;
      }
      const wallClockTime = Date.now();
      const timeSkippingState = await this.host.asyncStore.getTestServiceTimeSkippingState(wallClockTime);
      const serverTime = timeSkippingState?.enabled
        ? Math.max(wallClockTime, timeSkippingState.currentTime)
        : wallClockTime;
      if (serverTime < deadline) {
        const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, key, [], {
          newTasks: [workflowStartDelayTask(key, deadline)],
        });
        if (!saved) timeoutLostRace(task, 'rescheduling the delayed first Workflow Task');
        return;
      }
      const scheduledEventId = record.nextEventId;
      const scheduledEvent = await this.host.workflowTaskScheduledEvent(
        scheduledEventId,
        record,
        1,
        this.host.workflowTaskTimeoutFromHistory(history),
        Math.max(serverTime, this.host.workflowEventTime(record, history)),
      );
      const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, key, [scheduledEvent], {
        newTasks: [{
          ...key,
          kind: 'workflow',
          taskQueue: record.stickyTaskQueue || record.taskQueue,
          scheduledEventId,
          availableAt: wallClockTime,
        }],
      });
      if (!saved) timeoutLostRace(task, 'scheduling the delayed first Workflow Task');
      return;
    }
    if (task.timeoutType === 'workflow-sticky-schedule-to-start') {
      let fallbackRecord: WorkflowRecord | undefined = record;
      let fallbackHistory = history;
      for (let retry = 0; retry < 5; retry++) {
        if (!fallbackRecord || !isOpenWorkflow(fallbackRecord.status)) {
          await this.host.asyncStore.completeTask(task.taskToken);
          return;
        }
        const latestStarted = workflowTaskHistorySnapshot(fallbackHistory, {
          includeLatestStartedAttempt: false,
        }).latestStartedEvent;
        const sessionInfo = latestStarted
          ? eventAttributes(latestStarted, 'workflowTaskStartedEventAttributes')?.sessionInfo
          : undefined;
        if (sessionInfo?.workerQueue && fallbackRecord.stickyTaskQueue === sessionInfo.workerQueue) {
          await this.host.asyncStore.completeTask(task.taskToken);
          return;
        }
        const eventTime = this.host.workflowEventTime(fallbackRecord, fallbackHistory);
        const retryScheduledEventId = fallbackRecord.nextEventId + 1;
        const events = [
          historyEvent(fallbackRecord.nextEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
            'workflowTaskTimedOutEventAttributes', {
              scheduledEventId: task.scheduledEventId,
              startedEventId: 0,
              timeoutType: TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START,
            }, eventTime),
          await this.host.workflowTaskScheduledEvent(retryScheduledEventId, { ...fallbackRecord, stickyTaskQueue: '' }, 1,
            this.host.workflowTaskTimeoutFromHistory(fallbackHistory), eventTime),
        ];
        const result = await this.host.asyncStore.fallbackStickyWorkflowTask(
          task.taskToken,
          key,
          task.scheduledEventId,
          fallbackRecord.nextEventId,
          events,
          {
            ...key,
            kind: 'workflow',
            taskQueue: fallbackRecord.taskQueue,
            scheduledEventId: retryScheduledEventId,
            // The persisted WORKFLOW_TASK_SCHEDULED is attempt 1; leasing counts that attempt.
            attempt: 0,
          },
        );
        if (result === 'retry') {
          fallbackRecord = await this.host.asyncStore.getWorkflow(key);
          fallbackHistory = fallbackRecord ? await this.host.asyncStore.listHistory(key) : [];
          continue;
        }
        if (result === 'stale') await this.host.asyncStore.completeTask(task.taskToken);
        return;
      }
      if (!await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, key, [], {
        newTasks: [{
          ...key,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: task.scheduledEventId,
          timeoutType: 'workflow-sticky-schedule-to-start',
          availableAt: Date.now() + 100,
          attempt: task.attempt,
        }],
      })) timeoutLostRace(task, 'deferring the sticky fallback');
      return;
    }
    if (task.timeoutType === 'session-worker-loss') {
      await this.host.processSessionWorkerLossTimeout(task, record, history);
      return;
    }
    if (task.timeoutType === 'activity-schedule-to-start') {
      const activityPaused = record.workflowType === standaloneActivityWorkflowType
        ? this.host.activityPauseRequested(history)
        : (await this.host.asyncStore.getActivityPause(key, task.scheduledEventId))?.paused;
      if (activityPaused) {
        await this.host.asyncStore.completeTask(task.taskToken);
        return;
      }
    }
    if (task.timeoutType === 'workflow-run' || task.timeoutType === 'workflow-execution') {
      const startedEvent = history.find(event => historyEventId(event) === 1);
      const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
      const expiration = started?.workflowExecutionExpirationTime;
      const canContinue = task.timeoutType === 'workflow-run' &&
        (!expiration || timestampMilliseconds(expiration) > Date.now());
      const failure = {
        message: 'workflow timeout',
        timeoutFailureInfo: { timeoutType: TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE },
      };
      const retryPlan = canContinue ? await this.host.workflowRetryPlan(record, failure) : undefined;
      const successorWorkflow = retryPlan?.successor ?? (canContinue
        ? await this.host.workflowCronSuccessor(record, history, { failure })
        : undefined);
      const bufferedWorkflowEvents = await this.host.asyncStore.listBufferedWorkflowEvents(key);
      const timeoutEventId = record.nextEventId + bufferedWorkflowEvents.length;
      const bufferedEvents = historyEventsWithIds(bufferedWorkflowEvents, record.nextEventId);
      const event = historyEvent(timeoutEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, 'workflowExecutionTimedOutEventAttributes', {
        retryState: retryPlan?.retryState ?? RetryState.RETRY_STATE_TIMEOUT,
        newExecutionRunId: successorWorkflow?.runId ?? '',
      });
      const closeTasks = [
        ...await this.host.workflowCloseActivityWorkerCommandTasks(record, history),
        // As when a completion closes the run: a successor takes over reporting to the parent, not the children.
        ...(successorWorkflow ? [] : this.host.childCloseTasks(record, history)),
        ...this.host.parentCloseTasks(record, history.concat(bufferedEvents)),
      ];
      const businessIdReuseReservation = successorWorkflow
        ? await this.host.reserveWorkflowBusinessIdReuse(record.namespaceId, record.workflowId)
        : undefined;
      try {
        const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, key,
          [...bufferedEvents, event], {
          newTasks: closeTasks,
          status: 'timed-out',
          successorWorkflow,
          expectedBufferedWorkflowEvents: bufferedWorkflowEvents,
          clearBufferedWorkflowEvents: bufferedWorkflowEvents.length > 0,
        });
        if (saved) businessIdReuseReservation?.commit();
      } finally {
        businessIdReuseReservation?.release();
      }
      this.host.workflowTaskCompletionPagination.clearWorkflow(task.namespaceId, task.workflowId, task.runId);
      return;
    }

    if (task.timeoutType === 'workflow-task') {
      const taskHistory = workflowTaskHistorySnapshot(history);
      const latestStarted = taskHistory.latestStartedEvent;
      const transientWorkflowTask = record.transientWorkflowTask;
      const transientAttempt = transientWorkflowTask?.scheduledEventId === task.scheduledEventId &&
        transientWorkflowTask.startedEventId === task.triggerEventId &&
        !history.some(data => historyEventId(data) === transientWorkflowTask.startedEventId &&
          historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED);
      const currentAttempt = transientAttempt
        ? transientWorkflowTask!.attempt
        : taskHistory.latestStartedAttempt ?? 1;
      if (!transientAttempt && (
        taskHistory.workflowTaskState !== 'started' ||
        !latestStarted ||
        historyEventId(latestStarted) !== task.triggerEventId
      ) || (task.triggerAttempt ?? task.attempt) !== currentAttempt) {
        await this.host.asyncStore.completeTask(task.taskToken);
        this.host.workflowTaskCompletionPagination.clearWorkflowTask({
          ...task,
          attempt: Number(task.triggerAttempt ?? task.attempt + 1),
        });
        return;
      }
      const pendingBufferedEvents = await this.host.asyncStore.listBufferedWorkflowEvents(key);
      // As when an attempt fails (respondWorkflowTaskFailed): a transient attempt's events are written only if input was
      // buffered behind it, which a new task must see.
      const transientHistory = transientAttempt && pendingBufferedEvents.length > 0
        ? (await this.host.asyncStore.getLeasedWorkflowTask(key, task.scheduledEventId))?.transientHistory ?? [] : [];
      const retryTransientAttempt = transientAttempt && transientHistory.length === 0;
      // Input can only follow the attempt's events; without them it stays buffered for the retry.
      const bufferedWorkflowEvents = retryTransientAttempt ? [] : pendingBufferedEvents;
      const timedOutEventId = transientHistory.length > 0 ? transientWorkflowTask!.startedEventId + 1 : record.nextEventId;
      const events = retryTransientAttempt ? [] : [...transientHistory, historyEvent(timedOutEventId,
        EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, 'workflowTaskTimedOutEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          startedEventId: task.triggerEventId ?? 0,
          timeoutType: TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
        })];
      events.push(...historyEventsWithIds(bufferedWorkflowEvents, timedOutEventId + 1));
      let scheduledEventId = retryTransientAttempt ? task.scheduledEventId : record.nextEventId + 1;
      const scheduleNewAttempt = record.status === 'running' && bufferedWorkflowEvents.length > 0;
      const tasks: NewTask[] = [];
      const startedEventId = transientAttempt
        ? transientWorkflowTask!.startedEventId
        : historyEventId(latestStarted!);
      const sessionInfo = this.host.workflowTaskSessionInfo(history, startedEventId) ??
        this.host.workflowSessionBinding(record, history);
      const multiSession = Boolean(sessionInfo?.workerQueue && !sessionInfo.exclusiveWorker);
      const now = Date.now();
      const sessionStartTime = latestStarted
        ? timestampMilliseconds(decodeHistoryEvent(latestStarted).eventTime)
        : now;
      const workerState = multiSession
        ? await this.host.sessionWorkerActivityState(record, sessionInfo!, sessionStartTime, now)
        : undefined;
      const releaseMultiSession = Boolean(multiSession && workerState &&
        (workerState.workerIsShuttingDown || now - workerState.lastActivityAt >= this.host.sessionWorkerHeartbeatTimeoutMs));
      const clearStickyTaskQueue = Boolean(record.stickyTaskQueue && !sessionInfo) || releaseMultiSession;
      const taskQueue = sessionInfo?.workerQueue && !releaseMultiSession
        ? String(sessionInfo.workerQueue)
        : record.taskQueue;
      const stickyTaskQueueUpdate = clearStickyTaskQueue
        ? null
        : sessionInfo?.workerQueue
          ? { taskQueue: String(sessionInfo.workerQueue), scheduleToStartTimeoutMs: 0 }
          : undefined;
      if (scheduleNewAttempt) {
        scheduledEventId = timedOutEventId + 1 + bufferedWorkflowEvents.length;
        events.push(await this.host.workflowTaskScheduledEvent(
          scheduledEventId,
          clearStickyTaskQueue ? { ...record, stickyTaskQueue: '' } : record,
          1,
          this.host.workflowTaskTimeoutFromHistory(history),
        ));
      }
      if (record.status === 'running') {
        // Leasing counts an attempt: store the timed-out attempt so the retry is delivered as the next.
        tasks.push({ ...key, kind: 'workflow', taskQueue, scheduledEventId,
          attempt: scheduleNewAttempt ? 0 : clearStickyTaskQueue ? 1 : currentAttempt });
        if (multiSession && !releaseMultiSession && workerState) tasks.push({
          ...key,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: 0,
          triggerEventId: startedEventId,
          timeoutType: 'session-worker-loss',
          availableAt: Math.max(now + 1_000, workerState.lastActivityAt + this.host.sessionWorkerHeartbeatTimeoutMs),
        });
      }
      const attemptsSinceLastSuccess = this.host.workflowTaskAttemptsSinceLastSuccessAfterProblem(
        record, currentAttempt, !clearStickyTaskQueue,
      );
      const reportedProblemsUpdate = await this.host.reportedProblemsForWorkflowTask(
        record.namespaceId,
        attemptsSinceLastSuccess,
        'WorkflowTaskTimedOut',
        'WorkflowTaskTimedOutCause',
        timeoutTypeEnumValues,
        TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
      );
      const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, key, events, {
        newTasks: tasks,
        invalidateTasks: {
          kind: 'workflow', scheduledEventId: task.scheduledEventId,
          startedEventId: task.triggerEventId ?? 0, attempt: currentAttempt,
        },
        stickyTaskQueueUpdate,
        reportedProblemsUpdate,
        workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
        expectedBufferedWorkflowEvents: pendingBufferedEvents,
        clearBufferedWorkflowEvents: bufferedWorkflowEvents.length > 0,
      });
      // Lost race: whatever completed this timeout task resolved the timed-out attempt, so its paginated
      // completion state is dropped either way, as for a stale timeout above.
      if (!saved) timeoutLostRace(task, 'workflow task timeout');
      this.host.workflowTaskCompletionPagination.clearWorkflowTask({ ...task, attempt: currentAttempt });
      return;
    }

    if (
      task.timeoutType === 'activity-start-to-close' ||
      task.timeoutType === 'activity-heartbeat' ||
      task.timeoutType === 'activity-schedule-to-start' ||
      task.timeoutType === 'activity-schedule-to-close'
    ) {
      await this.processActivityTimeout(task, record, history);
      return;
    }
    if (task.timeoutType?.startsWith('nexus-')) {
      await this.host.nexus.processNexusTimeout(task, record, history);
      return;
    }
    await this.host.asyncStore.completeTask(task.taskToken);
  }

  async processActivityTimeout(
    task: LeasedTask & { workerHeartbeatLeaseTimeoutMs?: number },
    record: WorkflowRecord,
    history: Uint8Array[],
  ): Promise<void> {
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const scheduledEvent = activityHistoryIndex.scheduledEvent(task.scheduledEventId);
    const scheduled = activityHistoryIndex.scheduledAttributes(task.scheduledEventId);
    if (!scheduled) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const recordedSessionWorkerQueue = this.host.activitySessionWorkerQueue(history, scheduled);
    const boundSessionWorkerQueue = this.host.workflowSessionBinding(record, history)?.workerQueue as string | undefined;
    const sessionWorkerQueue = scheduled.sessionOptions?.workflowSession
      ? boundSessionWorkerQueue ?? recordedSessionWorkerQueue
      : undefined;
    const standalone = record.workflowType === standaloneActivityWorkflowType;
    if (standalone && !isOpenWorkflow(record.status)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const executionState = await this.host.asyncStore.getActivityExecutionState(this.host.key(record), task.scheduledEventId);
    // A previous server can leave a deadline queued after an outcome, even with retained worker metadata.
    // Until the running workflow task finishes, that outcome is only visible in the buffer.
    if (executionState?.state !== 'started' && (record.transientWorkflowTask || historyState(history) === 'started') &&
      closedActivityScheduledEventIds(await this.host.asyncStore.listBufferedWorkflowEvents(this.host.key(record)))
        .has(task.scheduledEventId)) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const options = await this.host.activityOptionsForAsync(record, task.scheduledEventId, scheduled, history);
    const timeoutValue = task.timeoutType === 'activity-schedule-to-close'
      ? options.scheduleToCloseTimeout
      : task.timeoutType === 'activity-schedule-to-start'
        ? options.scheduleToStartTimeout
        : task.timeoutType === 'activity-start-to-close'
          ? options.startToCloseTimeout
          : task.timeoutType === 'activity-heartbeat'
            ? options.heartbeatTimeout
            : undefined;
    const timeoutMs = task.workerHeartbeatLeaseTimeoutMs ?? durationMilliseconds(timeoutValue);
    if (timeoutMs <= 0) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    // Leasing increments a task's attempt on every backend, so the activity attempt this timeout
    // belongs to is the attempt it was created with (0-based), pinned in triggerAttempt.
    const createdAttempt = activityTimeoutCreatedAttempt(task);
    if (task.timeoutType === 'activity-schedule-to-start' &&
      (activityHistoryIndex.hasActivityAttemptResolutionAfter(task.scheduledEventId, task.triggerEventId ?? 0) ||
        Boolean(executionState && (executionState.attempt > createdAttempt + 1 ||
          executionState.state === 'started' && executionState.attempt >= createdAttempt + 1)))) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const scheduleTime = activityScheduledAt(history, scheduledEvent!);
    const historicalStarted = activityHistoryIndex.latestActivityStart(task.scheduledEventId);
    const timeoutAttempt = executionState?.attempt ?? createdAttempt + 1;
    const executionStateMatchesTimeout = Boolean(executionState &&
      (task.timeoutType === 'activity-schedule-to-close' || executionState.attempt === createdAttempt + 1));
    const startedAt = executionStateMatchesTimeout && executionState?.state === 'started'
      ? executionState.startedAt ?? scheduleTime
      : historicalStarted ? timestampMilliseconds(decodeHistoryEvent(historicalStarted).eventTime) : scheduleTime;
    const attemptStarted = executionState
      ? executionStateMatchesTimeout && executionState.state === 'started'
      : activityHistoryIndex.isAttemptRunning(task.scheduledEventId);
    if ((task.timeoutType === 'activity-start-to-close' || task.timeoutType === 'activity-heartbeat') && !attemptStarted) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const heartbeat = await this.host.asyncStore.getActivityHeartbeat(record, task.scheduledEventId);
    const computedDeadline = task.workerHeartbeatLeaseTimeoutMs !== undefined
      ? 0
      : task.timeoutType === 'activity-schedule-to-close'
      ? scheduleTime + timeoutMs
      : task.timeoutType === 'activity-heartbeat'
        ? Math.max(startedAt, heartbeat?.updatedAt ?? 0) + timeoutMs
        : task.timeoutType === 'activity-start-to-close'
          ? startedAt + timeoutMs
          : this.activityAttemptScheduleToStartDeadline(record, activityHistoryIndex, scheduledEvent!, task, options);
    const deadline = Math.max(computedDeadline, task.availableAt ?? 0);
    if (deadline > Date.now()) {
      if (!await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, record, [], {
        newTasks: [{
          ...this.host.key(record), kind: 'timeout', taskQueue: '',
          scheduledEventId: task.scheduledEventId,
          ...(task.triggerEventId !== undefined ? { triggerEventId: task.triggerEventId } : {}),
          timeoutType: task.timeoutType!,
          availableAt: deadline,
          attempt: createdAttempt, triggerAttempt: createdAttempt,
          ...(task.resetAttempt ? { resetAttempt: true } : {}),
        }],
      })) timeoutLostRace(task, 'deferring the timeout to its deadline');
      return;
    }
    const latestAttemptOutcome = activityHistoryIndex.latestActivityOutcome(task.scheduledEventId);
    const latestOutcomeType = latestAttemptOutcome ? historyEventType(latestAttemptOutcome) : undefined;
    const latestOutcomeAttributes = latestAttemptOutcome ? activityOutcomeAttributes(latestAttemptOutcome) : undefined;
    // A failure or timeout that does not retry closes the activity, so none of its other timeouts
    // (for example a schedule-to-start due in the same pass as schedule-to-close) may fire again.
    const resolved = latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
      latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
      (latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
        Number(latestOutcomeAttributes?.retryState ?? 0) !== RetryState.RETRY_STATE_IN_PROGRESS ||
      (task.timeoutType === 'activity-start-to-close' || task.timeoutType === 'activity-heartbeat') &&
        latestOutcomeType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED &&
        Number(latestOutcomeAttributes?.startedEventId ?? 0) === task.triggerEventId;
    if (resolved) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }

    const latestStarted = historicalStarted;
    if (task.timeoutType === 'activity-start-to-close' || task.timeoutType === 'activity-heartbeat') {
      const timeoutAttemptIsCurrent = executionState
        ? attemptStarted && executionStateMatchesTimeout
        : Boolean(latestStarted && activityHistoryIndex.isAttemptRunning(task.scheduledEventId) &&
          historyEventId(latestStarted) === task.triggerEventId);
      if (!timeoutAttemptIsCurrent) {
        await this.host.asyncStore.completeTask(task.taskToken);
        return;
      }
    }

    // Deferred starts and heartbeats leave both the event ID and the timeout lease unchanged.
    // Recheck the relevant activity field at commit so a competing worker write wins.
    let activityTimeoutCheck: CompleteTaskOptions['activityTimeoutCheck'];
    if (task.workerHeartbeatLeaseTimeoutMs === undefined) {
      if (task.timeoutType === 'activity-heartbeat') {
        activityTimeoutCheck = { kind: 'heartbeat', updatedAt: heartbeat?.updatedAt };
      } else if (!attemptStarted) {
        activityTimeoutCheck = { kind: 'unstarted' };
      }
    }

    const timeoutEnum = task.timeoutType === 'activity-start-to-close'
      ? TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE
      : task.timeoutType === 'activity-heartbeat'
        ? TimeoutType.TIMEOUT_TYPE_HEARTBEAT
      : task.timeoutType === 'activity-schedule-to-start'
        ? TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START
        : TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE;
    const timeoutName = task.timeoutType === 'activity-start-to-close'
      ? 'StartToClose'
      : task.timeoutType === 'activity-heartbeat'
        ? 'Heartbeat'
        : task.timeoutType === 'activity-schedule-to-start'
          ? 'ScheduleToStart'
          : 'ScheduleToClose';
    const retryPolicy = options.retryPolicy;
    const currentAttemptRunning = task.timeoutType === 'activity-start-to-close' || task.timeoutType === 'activity-heartbeat'
      ? attemptStarted
      : executionState?.state === 'started' || activityHistoryIndex.isAttemptRunning(task.scheduledEventId);
    const startedEvent = executionState?.state === 'started' && executionStateMatchesTimeout
      ? this.host.activityStartedEventFromExecutionState(executionState, record.nextEventId)
      : undefined;
    const startedEventId = startedEvent ? record.nextEventId
      : !executionState && latestStarted && activityHistoryIndex.isAttemptRunning(task.scheduledEventId)
        ? historyEventId(latestStarted) : 0;
    const terminalEventId = record.nextEventId + (startedEvent ? 1 : 0);
    const eventStartedEventId = task.timeoutType === 'activity-schedule-to-start' ||
      task.timeoutType === 'activity-schedule-to-close' && !currentAttemptRunning
      ? 0 : startedEventId;
    const previousAttemptEvent = activityHistoryIndex.latestActivityFailureOrTimeout(task.scheduledEventId);
    const previousAttemptAttributes = previousAttemptEvent
      ? eventAttributes(previousAttemptEvent, historyEventType(previousAttemptEvent) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
        ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes')
      : undefined;
    const previousFailure = executionState?.lastFailure ?? previousAttemptAttributes?.failure as Record<string, unknown> | undefined;
    const cancelRequested = activityHistoryIndex.hasCancelRequest(task.scheduledEventId);
    const heartbeatDetails = heartbeat?.details?.length
      ? temporal.api.common.v1.Payloads.decode(heartbeat.details)
      : undefined;
    const timeoutFailure: Temporal.api.failure.v1.IFailure = {
      message: `activity ${timeoutName} timeout`,
      timeoutFailureInfo: {
        timeoutType: timeoutEnum,
        ...(heartbeatDetails ? { lastHeartbeatDetails: heartbeatDetails } : {}),
      },
      ...(previousFailure ? { cause: previousFailure } : {}),
    };
    const timeoutDecisionTime = Date.now();
    const scheduleToCloseTimeout = durationMilliseconds(options.scheduleToCloseTimeout);
    const retryExpirationTime = scheduleToCloseTimeout > 0 ? scheduleTime + scheduleToCloseTimeout : undefined;
    const retryPlan = this.host.activityRetryPlan(
      retryPolicy,
      timeoutAttempt,
      timeoutFailure,
      cancelRequested,
      timeoutDecisionTime,
      retryExpirationTime,
    );
    const retryState = retryPlan.retryState;
    const canRetry = retryState === RetryState.RETRY_STATE_IN_PROGRESS;
    const eventFailure: Temporal.api.failure.v1.IFailure = retryState === RetryState.RETRY_STATE_TIMEOUT &&
      task.timeoutType !== 'activity-schedule-to-start'
      ? {
        ...timeoutFailure,
        message: 'Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying',
        timeoutFailureInfo: {
          ...timeoutFailure.timeoutFailureInfo,
          timeoutType: TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
        },
      }
      : timeoutFailure;
    const event = historyEvent(terminalEventId, EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, 'activityTaskTimedOutEventAttributes', {
      failure: eventFailure,
      scheduledEventId: task.scheduledEventId,
      startedEventId: eventStartedEventId,
      retryState,
    });

    if (!cancelRequested && task.timeoutType !== 'activity-schedule-to-close') {
      const pendingReset = await this.host.asyncStore.getActivityExecutionRequestData(
        this.host.key(record), 'reset-pending', String(task.scheduledEventId),
      );
      if (pendingReset) {
        let resetHandled = false;
        if (standalone) {
          await this.host.applyStandaloneActivityResetAsync(record, history, task.scheduledEventId, pendingReset,
            [...(startedEvent ? [startedEvent] : []), event]);
          resetHandled = true;
        } else if (isOpenWorkflow(record.status)) {
          const resetPlan = await this.host.workflowActivityResetTasksAsync(record, history, task.scheduledEventId,
            pendingReset, record.nextEventId, true);
          const retryTasks = resetPlan.tasks;
          const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, record, [], {
            activityTimeoutCheck,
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
          if (!saved) {
            timeoutLostRace(task, 'pending activity reset');
            return;
          }
          resetHandled = true;
        }
        if (!resetHandled) {
          await this.host.asyncStore.clearActivityExecutionRequestData(this.host.key(record), 'reset-pending', String(task.scheduledEventId));
        }
        if (resetHandled) return;
      }
    }

    const retryRuleMutation: WorkflowTaskCompletionMutation = {};
    if (canRetry && !standalone && isOpenWorkflow(record.status)) {
      await this.host.workflowRules.applyActivityStartRulesAsync(record.namespaceId, {
        scheduledEventId: task.scheduledEventId,
        attempt: timeoutAttempt,
        availableAt: retryPlan.retryAt,
      }, record, undefined, {
        activityStatus: currentAttemptRunning ? 'Started' : 'Scheduled',
        backoffInterval: Math.max(0, retryPlan.retryAt - timeoutDecisionTime),
      }, retryRuleMutation, history);
    }
    if (canRetry) {
      const lastAttemptCompleteTime = timeoutDecisionTime;
      const retryAvailableAt = retryPlan.retryAt;
      const retryTasks: NewTask[] = [{
        ...this.host.key(record), kind: 'activity', taskQueue: sessionWorkerQueue ?? options.taskQueue?.name ?? task.taskQueue,
        scheduledEventId: task.scheduledEventId,
        availableAt: retryAvailableAt,
        attempt: timeoutAttempt,
      }];
      const scheduleToStartMs = durationMilliseconds(options.scheduleToStartTimeout);
      if (scheduleToStartMs > 0) retryTasks.push({
        ...this.host.key(record), kind: 'timeout', taskQueue: '',
        scheduledEventId: task.scheduledEventId,
        triggerEventId: record.nextEventId,
        timeoutType: 'activity-schedule-to-start',
        availableAt: retryAvailableAt + scheduleToStartMs,
        attempt: timeoutAttempt, triggerAttempt: timeoutAttempt,
      });
      retryTasks.push(...activityScheduleToCloseTimeoutTasks(record, task.scheduledEventId, scheduleTime,
        options.scheduleToCloseTimeout, options.startDelay));
      // This commit appends no events, so the optimistic nextEventId check cannot fence it. Instead it replaces all
      // of the activity's timeout tasks (this one included) and completes the leased attempt: a worker response
      // or another timeout for the same attempt that commits later finds its task gone, and one that committed
      // first already completed this task, so this commit reports `false`.
      const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, record, [], {
        activityTimeoutCheck,
        newTasks: retryTasks,
        status: standalone && this.host.activityPauseRequested(history) ? 'paused' : undefined,
        invalidateTasks: { kind: 'activity', scheduledEventId: task.scheduledEventId, startedEventId: 0 },
        queryCompletions: [],
        replaceActivityTimeoutsForScheduledEventId: task.scheduledEventId,
        activityExecutionStateUpdate: {
          ...this.host.key(record),
          scheduledEventId: task.scheduledEventId,
          attempt: timeoutAttempt + 1,
          state: 'scheduled',
          lastFailure: { ...timeoutFailure },
          ...(executionState?.identity ? { lastWorkerIdentity: executionState.identity } : {}),
          lastAttemptCompleteTime,
          currentAttemptScheduledTime: retryAvailableAt,
          nextAttemptScheduleTime: retryAvailableAt,
        },
        mutation: retryRuleMutation,
      });
      if (!saved) timeoutLostRace(task, `retry of attempt ${timeoutAttempt}`);
      return;
    }

    const tasks = this.host.nextWorkflowTask(record, history, record, terminalEventId + 1);
    const events = tasks.length
      ? [...(startedEvent ? [startedEvent] : []), event,
        await this.host.workflowTaskScheduledEventFromHistory(terminalEventId + 1, record, history)]
      : [...(startedEvent ? [startedEvent] : []), event];
    const invalidation = task.timeoutType === 'activity-schedule-to-start' || task.timeoutType === 'activity-schedule-to-close'
      ? { kind: 'activity' as const, scheduledEventId: task.scheduledEventId, includeQueued: true }
      : executionState?.state === 'started'
        ? { kind: 'activity' as const, scheduledEventId: task.scheduledEventId, startedEventId: 0 }
        : latestStarted ? { kind: 'activity' as const, scheduledEventId: task.scheduledEventId, startedEventId } : undefined;
    const saved = await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, record, events, {
      activityTimeoutCheck,
      newTasks: tasks,
      status: standalone ? 'timed-out' : undefined,
      invalidateTasks: invalidation,
      // Retire queued and already leased deadlines atomically, even when the timeout event is buffered.
      replaceActivityTimeoutsForScheduledEventId: task.scheduledEventId,
      queryCompletions: [],
      activityExecutionStateUpdate: null,
      mutation: task.timeoutType === 'activity-schedule-to-close'
        ? this.host.clearPendingActivityResetMutation(task.scheduledEventId)
        : undefined,
    });
    if (!saved) timeoutLostRace(task, `timing out attempt ${timeoutAttempt}`);
  }

  private activityAttemptScheduleToStartDeadline(
    record: WorkflowRecord,
    activityHistoryIndex: WorkflowActivityHistoryIndex,
    scheduledEvent: Uint8Array,
    task: LeasedTask,
    options: EffectiveActivityOptions,
  ): number {
    if (task.resetAttempt) return task.availableAt ?? Date.now();
    const trigger = task.triggerEventId === undefined
      ? undefined
      : activityHistoryIndex.activityFailureOrTimeoutEvent(task.scheduledEventId, task.triggerEventId);
    if (trigger && (historyEventType(trigger) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
      historyEventType(trigger) === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT)) {
      const triggerTime = timestampMilliseconds(decodeHistoryEvent(trigger).eventTime);
      const attemptsBeforeRetry = activityHistoryIndex.activityStartCountBefore(task.scheduledEventId, task.triggerEventId!);
      const triggerAttributes = eventAttributes(trigger, historyEventType(trigger) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
        ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes');
      return triggerTime + this.host.activityRetryDelay(options.retryPolicy, Math.max(1, attemptsBeforeRetry), triggerAttributes?.failure) +
        durationMilliseconds(options.scheduleToStartTimeout);
    }
    const scheduledAt = timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime);
    return Math.max(record.startTime, scheduledAt) + durationMilliseconds(options.startDelay) +
      durationMilliseconds(options.scheduleToStartTimeout);
  }

  async activityTimeoutTasksAsync(
    record: WorkflowRecord,
    history: Uint8Array[],
    scheduledEventId: number,
    scheduled: Temporal.api.history.v1.IActivityTaskScheduledEventAttributes,
    now: number,
    stateOverride?: {
      pause: ActivityPauseRecord | undefined;
      executionState?: ActivityExecutionStateRecord | undefined;
      scheduleToStartBaseAt?: number | undefined;
    },
    optionsOverride?: EffectiveActivityOptions,
  ): Promise<NewTask[]> {
    const key = this.host.key(record);
    const [storedOptions, pause, executionState] = await Promise.all([
      optionsOverride ?? this.host.activityOptionsForAsync(record, scheduledEventId, scheduled, history),
      stateOverride === undefined ? this.host.asyncStore.getActivityPause(key, scheduledEventId) : stateOverride.pause,
      stateOverride?.executionState === undefined
        ? this.host.asyncStore.getActivityExecutionState(key, scheduledEventId)
        : stateOverride.executionState,
    ]);
    const activityHistoryIndex = new WorkflowActivityHistoryIndex(history);
    const latestStarted = executionState ? undefined : activityHistoryIndex.latestActivityStart(scheduledEventId);
    const activityRunning = executionState
      ? executionState.state === 'started'
      : Boolean(latestStarted && activityHistoryIndex.isAttemptRunning(scheduledEventId));
    const heartbeat = activityRunning && durationMilliseconds(storedOptions.heartbeatTimeout) > 0
      ? await this.host.asyncStore.getActivityHeartbeat(key, scheduledEventId)
      : undefined;
    return this.activityTimeoutTasksFromOptions(record, activityHistoryIndex, scheduledEventId, now, storedOptions, pause,
      executionState, stateOverride?.scheduleToStartBaseAt, heartbeat?.updatedAt);
  }

  private activityTimeoutTasksFromOptions(
    record: WorkflowRecord,
    activityHistoryIndex: WorkflowActivityHistoryIndex,
    scheduledEventId: number,
    now: number,
    options: EffectiveActivityOptions,
    pause: ActivityPauseRecord | undefined,
    executionState?: ActivityExecutionStateRecord,
    scheduleToStartBaseAt?: number,
    heartbeatUpdatedAt?: number,
  ): NewTask[] {
    const key = this.host.key(record);
    const tasks: NewTask[] = activityScheduleToCloseTimeoutTasks(record, scheduledEventId,
      activityHistoryIndex.scheduledAt(scheduledEventId), options.scheduleToCloseTimeout, options.startDelay);
    const latestStarted = executionState ? undefined : activityHistoryIndex.latestActivityStart(scheduledEventId);
    const attempt = Math.max(0, executionState
      ? executionState.attempt - 1
      : Number(latestStarted ? eventAttributes(latestStarted, 'activityTaskStartedEventAttributes')?.attempt ?? 1 : 1) - 1);
    const timeoutAttempt = pause?.resetAttempts ? 0 : attempt;
    const activityRunning = executionState
      ? executionState.state === 'started'
      : Boolean(latestStarted && activityHistoryIndex.isAttemptRunning(scheduledEventId));
    if (activityRunning) {
      const startedAt = executionState?.startedAt ??
        (latestStarted ? timestampMilliseconds(decodeHistoryEvent(latestStarted).eventTime) : now);
      const startToCloseMs = durationMilliseconds(options.startToCloseTimeout);
      const heartbeatMs = durationMilliseconds(options.heartbeatTimeout);
      if (startToCloseMs > 0) tasks.push({
        ...key,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId,
        ...(!executionState && latestStarted ? { triggerEventId: historyEventId(latestStarted) } : {}),
        timeoutType: 'activity-start-to-close',
        availableAt: Math.max(now, startedAt + startToCloseMs),
        attempt: timeoutAttempt, triggerAttempt: timeoutAttempt,
      });
      if (heartbeatMs > 0) tasks.push({
        ...key,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId,
        ...(!executionState && latestStarted ? { triggerEventId: historyEventId(latestStarted) } : {}),
        timeoutType: 'activity-heartbeat',
        availableAt: Math.max(now, Math.max(startedAt, heartbeatUpdatedAt ?? 0) + heartbeatMs),
        attempt: timeoutAttempt, triggerAttempt: timeoutAttempt,
      });
    } else {
      const scheduleToStartMs = durationMilliseconds(options.scheduleToStartTimeout);
      const activityPaused = Boolean(pause?.paused ||
        record.workflowType === standaloneActivityWorkflowType && activityHistoryIndex.workflowExecutionPauseRequested());
      if (scheduleToStartMs > 0 && !activityPaused) {
        const retryTrigger = executionState ? undefined : activityHistoryIndex.latestActivityFailureOrTimeout(scheduledEventId);
        const pendingStarted = executionState ? undefined : latestStarted;
        const pendingAttempt = pendingStarted
          ? Number(eventAttributes(pendingStarted, 'activityTaskStartedEventAttributes')?.attempt ?? 0)
          : executionState ? Math.max(0, executionState.attempt - 1) : 0;
        tasks.push({
          ...key,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId,
          ...(!executionState && retryTrigger ? { triggerEventId: historyEventId(retryTrigger) } : {}),
          timeoutType: 'activity-schedule-to-start',
          availableAt: (scheduleToStartBaseAt ?? Math.max(now, executionState?.nextAttemptScheduleTime ?? now)) + scheduleToStartMs,
          attempt: pause?.resetAttempts ? 0 : pendingAttempt, triggerAttempt: pause?.resetAttempts ? 0 : pendingAttempt,
          resetAttempt: Boolean(pause?.resetAttempts),
        });
      }
    }
    deferPausedActivityTimeouts(tasks, pause);
    return tasks;
  }
}

