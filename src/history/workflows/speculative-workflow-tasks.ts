/**
 * Speculative workflow tasks (Updates on a workflow with no pending task): enqueue, lease, release, fail, time out
 * and materialize them as persisted tasks.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * Mutates the service's speculativeWorkflowTasks, speculativeWorkflowTaskLeases and
 * speculativeWorkflowTaskLeaseTimers maps.
 *
 * Ordering: speculative tasks exist only in this process's memory, so the code relies on shard routing sending a
 * workflow's requests here, and checks shard ownership before persisting a failure.
 */
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import {
  HistoryShardOwnershipLostError,
  SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT_MS,
  type LeasedTask,
  type NewTask,
  type SpeculativeWorkflowTask,
  type WorkflowKey,
} from '../../domain.js';
import type { AsyncTaskEligibility, NativeAsyncEventStore } from '../../persistence/store.js';
import { durationMilliseconds, eventAttributes, EventType, historyEvent, historyEventId } from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { workflowHistoryShardId } from '../history-shards.js';
import { workflowUpdateEntriesForWorkflow } from '../workflow-update-state.js';
import {
  type SpeculativeWorkflowTaskQueueItem,
  TimeoutType,
  historyState,
  timeoutTypeEnumValues,
  workflowTaskFailedCauseEnumValues,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that SpeculativeWorkflowTasks uses; see WorkflowServiceHost. */
export type SpeculativeWorkflowTasksHost = Pick<WorkflowServiceHost,
  | 'assertWorkflowShardOwnership' | 'asyncStore' | 'clusterRuntimeInfo' | 'key' | 'matchingClient'
  | 'pendingWorkflowUpdateMessages' | 'reportedProblemsForWorkflowTask' | 'speculativeWorkflowTaskLeaseTimers'
  | 'speculativeWorkflowTaskLeaseTokensByWorkflow' | 'speculativeWorkflowTaskLeases' | 'speculativeWorkflowTasks'
  | 'workflowExecutionKey'
  | 'workflowTaskAttemptsSinceLastSuccessAfterProblem' | 'workflowTaskScheduledEvent' | 'workflowTaskScheduledEventFromHistory'
  | 'workflowTaskTimeoutFromHistory' | 'workflowUpdates'
>;

export class SpeculativeWorkflowTasks {
  private closed = false;
  private readonly timerRuns = new Set<Promise<void>>();

  constructor(private readonly host: SpeculativeWorkflowTasksHost) {}

  enqueueSpeculativeWorkflowTask(key: WorkflowKey, taskQueue: string, attempt = 1): void {
    if (this.closed) return;
    const workflowKey = this.host.workflowExecutionKey(key);
    if (!this.host.speculativeWorkflowTasks.has(workflowKey)) {
      const queued: SpeculativeWorkflowTaskQueueItem = { key, taskQueue, createdAt: Date.now(), attempt };
      this.host.speculativeWorkflowTasks.set(workflowKey, queued);
      queued.scheduleToStartTimer = setTimeout(() => {
        delete queued.scheduleToStartTimer;
        this.trackTimerRun(this.materializeSpeculativeWorkflowTask(workflowKey, queued),
          'Could not materialize an undelivered speculative workflow task');
      }, SPECULATIVE_WORKFLOW_TASK_SCHEDULE_TO_START_TIMEOUT_MS);
      queued.scheduleToStartTimer.unref();
      if (this.host.matchingClient) {
        const task: SpeculativeWorkflowTask = { ...key, taskQueue, createdAt: queued.createdAt, attempt };
        void this.host.matchingClient.addSpeculativeWorkflowTask(task).catch(error => {
          console.warn('Speculative workflow task could not reach Matching; it will be persisted after its schedule-to-start timeout', error);
        });
      }
    }
  }

  private armSpeculativeWorkflowTaskLeaseTimeout(taskToken: string, task: LeasedTask): void {
    if (this.closed || this.host.speculativeWorkflowTaskLeases.get(taskToken) !== task) return;
    const previous = this.host.speculativeWorkflowTaskLeaseTimers.get(taskToken);
    if (previous) clearTimeout(previous);
    const remainingMs = Math.max(0, task.leaseUntil - Date.now());
    const timer = setTimeout(() => {
      if (this.host.speculativeWorkflowTaskLeaseTimers.get(taskToken) === timer) {
        this.host.speculativeWorkflowTaskLeaseTimers.delete(taskToken);
      }
      if (this.closed) return;
      if (task.leaseUntil > Date.now()) {
        this.armSpeculativeWorkflowTaskLeaseTimeout(taskToken, task);
        return;
      }
      this.trackTimerRun(this.timeoutSpeculativeWorkflowTask(taskToken, task),
        'Could not time out a speculative workflow task');
    }, Math.min(remainingMs, 2_147_483_647));
    timer.unref();
    this.host.speculativeWorkflowTaskLeaseTimers.set(taskToken, timer);
  }

  takeSpeculativeWorkflowTask(
    taskToken: string,
    expectedTask?: LeasedTask,
    allowExpired = false,
  ): LeasedTask | undefined {
    const task = this.host.speculativeWorkflowTaskLeases.get(taskToken);
    if (!task || (expectedTask && task !== expectedTask) || (!allowExpired && task.leaseUntil <= Date.now())) return undefined;
    this.untrackSpeculativeWorkflowTaskLease(taskToken);
    const timer = this.host.speculativeWorkflowTaskLeaseTimers.get(taskToken);
    if (timer) clearTimeout(timer);
    this.host.speculativeWorkflowTaskLeaseTimers.delete(taskToken);
    return task;
  }

  restoreSpeculativeWorkflowTaskLease(taskToken: string, task: LeasedTask): void {
    const restored = { ...task, leaseUntil: Math.max(task.leaseUntil, Date.now() + 1_000) };
    this.trackSpeculativeWorkflowTaskLease(taskToken, restored);
    this.armSpeculativeWorkflowTaskLeaseTimeout(taskToken, restored);
  }

  async failSpeculativeWorkflowTask(
    taskToken: string,
    expectedTask: LeasedTask,
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskFailedRequest>,
  ): Promise<void> {
    if (expectedTask.leaseUntil <= Date.now()) {
      await this.timeoutSpeculativeWorkflowTask(taskToken, expectedTask);
      throw new RpcError(status.NOT_FOUND, 'Workflow task token is unknown or expired');
    }
    const task = this.takeSpeculativeWorkflowTask(taskToken, expectedTask);
    if (!task) throw new RpcError(status.NOT_FOUND, 'Workflow task token is unknown or expired');
    try {
      await this.persistSpeculativeWorkflowTaskFailure(task, {
        eventType: 'failed',
        request,
      });
    } catch (error) {
      this.restoreSpeculativeWorkflowTaskLease(taskToken, task);
      throw error;
    }
  }

  private async timeoutSpeculativeWorkflowTask(taskToken: string, expectedTask: LeasedTask): Promise<void> {
    if (expectedTask.leaseUntil > Date.now()) {
      this.armSpeculativeWorkflowTaskLeaseTimeout(taskToken, expectedTask);
      return;
    }
    const task = this.takeSpeculativeWorkflowTask(taskToken, expectedTask, true);
    if (!task) return;
    try {
      await this.persistSpeculativeWorkflowTaskFailure(task, { eventType: 'timed-out' });
    } catch (error) {
      console.error('Could not persist speculative workflow task timeout; retrying its lease transition', error);
      this.restoreSpeculativeWorkflowTaskLease(taskToken, task);
    }
  }

  private async persistSpeculativeWorkflowTaskFailure(
    task: LeasedTask,
    outcome:
      | { eventType: 'failed'; request: ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskFailedRequest> }
      | { eventType: 'timed-out' },
  ): Promise<void> {
    const key = this.host.key(task);
    const workflow = await this.host.asyncStore.getWorkflow(key);
    if (!workflow || workflow.status !== 'running') {
      this.clearWorkflowUpdateDelivery(key, task.taskToken);
      return;
    }
    await this.host.assertWorkflowShardOwnership(workflow);
    const history = await this.host.asyncStore.listHistory(key);
    const hasQueuedWorkflowTask = await this.host.asyncStore.hasQueuedWorkflowTask(key);
    const historyHeadIsUnchanged = workflow.nextEventId === task.scheduledEventId && historyState(history) === 'none';
    const canPersistTransientEvents = historyHeadIsUnchanged && !hasQueuedWorkflowTask;
    let events: Uint8Array[] = [];
    let scheduledEventId = task.scheduledEventId;
    let nextAttempt = task.attempt + 1;
    const retryingTransientWorkflowTask = task.attempt > 1 && canPersistTransientEvents;

    if (!retryingTransientWorkflowTask && task.attempt === 1 && canPersistTransientEvents) {
      const [scheduledEvent, startedEvent] = task.transientHistory ?? [];
      const startedEventId = startedEvent ? historyEventId(startedEvent) : 0;
      if (!scheduledEvent || !startedEvent || historyEventId(scheduledEvent) !== task.scheduledEventId ||
        startedEventId !== task.scheduledEventId + 1) {
        throw new Error('Speculative workflow task has an invalid transient history suffix');
      }
      const outcomeEvent = outcome.eventType === 'timed-out'
        ? historyEvent(startedEventId + 1, EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
          'workflowTaskTimedOutEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            startedEventId,
            timeoutType: TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
          })
        : historyEvent(startedEventId + 1, EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED,
          'workflowTaskFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            startedEventId,
            cause: outcome.request.cause ?? 0,
            failure: outcome.request.failure,
            identity: outcome.request.identity ?? '',
            binaryChecksum: outcome.request.binaryChecksum ?? '',
            // RespondWorkflowTaskFailed carries the worker's build ID as workerVersion (not workerVersionStamp).
            workerVersion: outcome.request.workerVersion,
          });
      events = [scheduledEvent, startedEvent, outcomeEvent];
      scheduledEventId = startedEventId + 2;
    } else if (!retryingTransientWorkflowTask && historyState(history) === 'none' && !hasQueuedWorkflowTask) {
      scheduledEventId = workflow.nextEventId;
      events = [await this.host.workflowTaskScheduledEventFromHistory(scheduledEventId, workflow, history)];
      nextAttempt = 1;
    } else if (!retryingTransientWorkflowTask) {
      this.clearWorkflowUpdateDelivery(key, task.taskToken);
      return;
    }

    const newTasks: NewTask[] = workflow.status === 'running' ? [{
      ...key,
      kind: 'workflow',
      taskQueue: workflow.taskQueue,
      scheduledEventId,
      // Leasing counts an attempt, so the task is stored one below the attempt it is delivered as.
      attempt: nextAttempt - 1,
    }] : [];
    const attemptsSinceLastSuccess = this.host.workflowTaskAttemptsSinceLastSuccessAfterProblem(workflow, task.attempt);
    const reportedProblemsUpdate = outcome.eventType === 'timed-out'
      ? await this.host.reportedProblemsForWorkflowTask(
        workflow.namespaceId,
        attemptsSinceLastSuccess,
        'WorkflowTaskTimedOut',
        'WorkflowTaskTimedOutCause',
        timeoutTypeEnumValues,
        TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
      )
      : await this.host.reportedProblemsForWorkflowTask(
        workflow.namespaceId,
        attemptsSinceLastSuccess,
        'WorkflowTaskFailed',
        'WorkflowTaskFailedCause',
        workflowTaskFailedCauseEnumValues,
        outcome.request.cause ?? 0,
      );
    await this.host.asyncStore.completeSpeculativeWorkflowTaskAndAppendHistory(key, events, {
      newTasks,
      reportedProblemsUpdate,
      workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
    });
    this.clearWorkflowUpdateDelivery(key, task.taskToken);
  }

  private async materializeSpeculativeWorkflowTask(
    workflowKey: string,
    queued: SpeculativeWorkflowTaskQueueItem,
  ): Promise<void> {
    if (this.closed || this.host.speculativeWorkflowTasks.get(workflowKey) !== queued || queued.materializing) return;
    queued.materializing = true;
    try {
      const workflow = await this.host.asyncStore.getWorkflow(queued.key);
      if (this.closed || this.host.speculativeWorkflowTasks.get(workflowKey) !== queued ||
        !workflow || workflow.status !== 'running') {
        this.removeSpeculativeWorkflowTask(workflowKey, queued);
        return;
      }
      const history = await this.host.asyncStore.listHistory(queued.key);
      if (this.closed || this.host.speculativeWorkflowTasks.get(workflowKey) !== queued ||
        historyState(history) !== 'none' || await this.host.asyncStore.hasQueuedWorkflowTask(queued.key)) {
        this.removeSpeculativeWorkflowTask(workflowKey, queued);
        return;
      }
      const scheduledEventId = workflow.nextEventId;
      const scheduledEvent = await this.host.workflowTaskScheduledEventFromHistory(
        scheduledEventId, workflow, history, queued.attempt,
      );
      if (this.closed || this.host.speculativeWorkflowTasks.get(workflowKey) !== queued) {
        this.removeSpeculativeWorkflowTask(workflowKey, queued);
        return;
      }
      await this.host.asyncStore.appendHistory(queued.key, [scheduledEvent], [{
        ...queued.key,
        kind: 'workflow',
        taskQueue: workflow.taskQueue,
        scheduledEventId,
        // Leasing counts an attempt, so the task is stored one below its scheduled event's attempt.
        attempt: Math.max(0, queued.attempt - 1),
      }]);
      this.removeSpeculativeWorkflowTask(workflowKey, queued);
    } catch (error) {
      if (error instanceof HistoryShardOwnershipLostError) {
        this.removeSpeculativeWorkflowTask(workflowKey, queued);
        return;
      }
      queued.materializing = false;
      if (!queued.materializationFailureLogged) {
        queued.materializationFailureLogged = true;
        console.error('Could not materialize an undelivered speculative workflow task', error);
      }
      if (!this.closed && this.host.speculativeWorkflowTasks.get(workflowKey) === queued) {
        queued.scheduleToStartTimer = setTimeout(() => {
          delete queued.scheduleToStartTimer;
          this.trackTimerRun(this.materializeSpeculativeWorkflowTask(workflowKey, queued),
            'Could not materialize an undelivered speculative workflow task');
        }, 250);
        queued.scheduleToStartTimer.unref();
      }
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const [workflowKey, queued] of this.host.speculativeWorkflowTasks) {
      this.removeSpeculativeWorkflowTask(workflowKey, queued);
    }
    for (const timer of this.host.speculativeWorkflowTaskLeaseTimers.values()) clearTimeout(timer);
    this.host.speculativeWorkflowTaskLeaseTimers.clear();
    await Promise.allSettled([...this.timerRuns]);
  }

  private trackTimerRun(run: Promise<void>, message: string): void {
    const tracked = run.catch(error => { console.error(message, error); });
    this.timerRuns.add(tracked);
    void tracked.then(() => { this.timerRuns.delete(tracked); });
  }

  removeSpeculativeWorkflowTask(workflowKey: string, queued: SpeculativeWorkflowTaskQueueItem): void {
    if (this.host.speculativeWorkflowTasks.get(workflowKey) !== queued) return;
    if (queued.scheduleToStartTimer) clearTimeout(queued.scheduleToStartTimer);
    this.host.speculativeWorkflowTasks.delete(workflowKey);
  }

  speculativeWorkflowTaskFor(key: WorkflowKey): LeasedTask | undefined {
    const executionKey = this.host.workflowExecutionKey(key);
    const tokens = this.host.speculativeWorkflowTaskLeaseTokensByWorkflow.get(executionKey);
    if (!tokens) return undefined;
    for (const taskToken of tokens) {
      const task = this.host.speculativeWorkflowTaskLeases.get(taskToken);
      if (task && task.namespaceId === key.namespaceId && task.workflowId === key.workflowId && task.runId === key.runId) {
        return task;
      }
      tokens.delete(taskToken);
    }
    if (tokens.size === 0) this.host.speculativeWorkflowTaskLeaseTokensByWorkflow.delete(executionKey);
    return undefined;
  }

  async leaseSpeculativeWorkflowTask(
    namespaceId: string,
    taskQueue: string,
    owner: string,
    canLease?: AsyncTaskEligibility,
    onlyWorkflow?: WorkflowKey,
  ): Promise<Awaited<ReturnType<NativeAsyncEventStore['leaseTaskAndAppendHistory']>>> {
    if (this.closed) return undefined;
    const now = Date.now();
    for (const [token, task] of this.host.speculativeWorkflowTaskLeases) {
      if (task.leaseUntil > now) continue;
      await this.timeoutSpeculativeWorkflowTask(token, task);
    }

    for (const [workflowKey, queued] of this.host.speculativeWorkflowTasks) {
      if (queued.key.namespaceId !== namespaceId || queued.taskQueue !== taskQueue) continue;
      if (onlyWorkflow && workflowKey !== this.host.workflowExecutionKey(onlyWorkflow)) continue;
      if (queued.materializing) continue;
      const workflow = await this.host.asyncStore.getWorkflow(queued.key);
      if (!workflow || workflow.status !== 'running') {
        this.removeSpeculativeWorkflowTask(workflowKey, queued);
        continue;
      }
      if (this.closed) return undefined;
      const history = await this.host.asyncStore.listHistory(queued.key);
      if (this.closed || historyState(history) !== 'none' || await this.host.asyncStore.hasQueuedWorkflowTask(queued.key)) {
        this.removeSpeculativeWorkflowTask(workflowKey, queued);
        continue;
      }
      const taskToken = Buffer.from(JSON.stringify({
        type: 'speculative-workflow-task',
        ...queued.key,
        nonce: randomUUID(),
      })).toString('base64url');
      const scheduledEventId = workflow.nextEventId;
      const startedEventId = scheduledEventId + 1;
      const scheduledEvent = await this.host.workflowTaskScheduledEvent(
        scheduledEventId, workflow, queued.attempt, this.host.workflowTaskTimeoutFromHistory(history), queued.createdAt,
      );
      const timeoutMs = Math.ceil(durationMilliseconds(
        eventAttributes(scheduledEvent, 'workflowTaskScheduledEventAttributes')?.startToCloseTimeout,
      ));
      const startedEvent = historyEvent(startedEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
        'workflowTaskStartedEventAttributes', {
          scheduledEventId,
          identity: owner,
          requestId: randomUUID(),
        }, now);
      const task: LeasedTask = {
        id: randomUUID(),
        ...queued.key,
        kind: 'workflow',
        taskQueue: queued.taskQueue,
        scheduledEventId,
        availableAt: queued.createdAt,
        taskToken,
        leaseOwner: owner,
        leaseUntil: now + Math.max(1_000, timeoutMs || 60_000),
        attempt: queued.attempt,
        startedEventId: workflow.nextEventId - 1,
        versioningRevisionNumber: workflow.versioningRevisionNumber ?? 0,
        speculative: true,
        transientHistory: [scheduledEvent, startedEvent],
      };
      if (canLease && !await canLease(task, workflow)) continue;
      if (this.closed || queued.materializing || this.host.speculativeWorkflowTasks.get(workflowKey) !== queued) continue;
      this.removeSpeculativeWorkflowTask(workflowKey, queued);
      this.trackSpeculativeWorkflowTaskLease(taskToken, task);
      const messages = this.host.pendingWorkflowUpdateMessages(queued.key, history, taskToken, startedEventId - 1);
      if (messages.length === 0) {
        this.untrackSpeculativeWorkflowTaskLease(taskToken);
        continue;
      }
      this.armSpeculativeWorkflowTaskLeaseTimeout(taskToken, task);
      return { task, workflow, eventId: startedEventId, eventData: startedEvent };
    }
    return undefined;
  }

  private trackSpeculativeWorkflowTaskLease(taskToken: string, task: LeasedTask): void {
    const previous = this.host.speculativeWorkflowTaskLeases.get(taskToken);
    if (previous && this.host.workflowExecutionKey(previous) !== this.host.workflowExecutionKey(task)) {
      this.removeSpeculativeWorkflowTaskLeaseIndex(taskToken, previous);
    }
    this.host.speculativeWorkflowTaskLeases.set(taskToken, task);
    const executionKey = this.host.workflowExecutionKey(task);
    const tokens = this.host.speculativeWorkflowTaskLeaseTokensByWorkflow.get(executionKey) ?? new Set<string>();
    tokens.add(taskToken);
    this.host.speculativeWorkflowTaskLeaseTokensByWorkflow.set(executionKey, tokens);
  }

  private untrackSpeculativeWorkflowTaskLease(taskToken: string): void {
    const task = this.host.speculativeWorkflowTaskLeases.get(taskToken);
    if (!task) return;
    this.host.speculativeWorkflowTaskLeases.delete(taskToken);
    this.removeSpeculativeWorkflowTaskLeaseIndex(taskToken, task);
  }

  private removeSpeculativeWorkflowTaskLeaseIndex(taskToken: string, task: LeasedTask): void {
    const executionKey = this.host.workflowExecutionKey(task);
    const tokens = this.host.speculativeWorkflowTaskLeaseTokensByWorkflow.get(executionKey);
    tokens?.delete(taskToken);
    if (tokens?.size === 0) this.host.speculativeWorkflowTaskLeaseTokensByWorkflow.delete(executionKey);
  }

  async releaseSpeculativeWorkflowTask(taskToken: string, requeue: boolean): Promise<void> {
    const task = this.takeSpeculativeWorkflowTask(taskToken);
    if (!task) return;
    const key = this.host.key(task);
    this.clearWorkflowUpdateDelivery(key, taskToken);
    const workflow = await this.host.asyncStore.getWorkflow(key);
    if (requeue && workflow?.status === 'running' && historyState(await this.host.asyncStore.listHistory(key)) === 'none') {
      this.enqueueSpeculativeWorkflowTask(key, task.taskQueue, task.attempt + 1);
    }
  }

  clearWorkflowUpdateDelivery(key: WorkflowKey, taskToken: string): void {
    for (const [storageKey, state] of workflowUpdateEntriesForWorkflow(this.host.workflowUpdates, key)) {
      if (state.sentTaskToken !== taskToken) continue;
      if (state.rejection && (state.waiters ?? 0) === 0) {
        this.host.workflowUpdates.delete(storageKey);
        continue;
      }
      if (state.stage >= temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED &&
        !state.rejection) {
        this.host.workflowUpdates.delete(storageKey);
        continue;
      }
      const { sentTaskToken: _sentTaskToken, sentSequencingEventId: _sentSequencingEventId, ...remaining } = state;
      this.host.workflowUpdates.set(storageKey, remaining);
    }
  }

  async routeSpeculativeWorkflowTaskToken(token: string): Promise<void> {
    let key: WorkflowKey;
    try {
      const decoded = JSON.parse(Buffer.from(token, 'base64url').toString('utf8')) as Record<string, unknown>;
      if (decoded.type !== 'speculative-workflow-task' || typeof decoded.namespaceId !== 'string' ||
        typeof decoded.workflowId !== 'string' || typeof decoded.runId !== 'string' || typeof decoded.nonce !== 'string') return;
      key = { namespaceId: decoded.namespaceId, workflowId: decoded.workflowId, runId: decoded.runId };
    } catch {
      return;
    }
    const workflow = await this.host.asyncStore.getWorkflow(key);
    const shardId = workflow?.historyShardId ?? workflowHistoryShardId(
      key.namespaceId,
      key.workflowId,
      this.host.clusterRuntimeInfo.historyShardCount,
    );
    if (!await this.host.asyncStore.ownsHistoryShard(shardId)) throw new HistoryShardOwnershipLostError(shardId);
  }
}
