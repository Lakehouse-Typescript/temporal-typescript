/**
 * Workflow task completion: RespondWorkflowTaskCompleted (commands, messages, paginated completions, sticky queues,
 * eager activities, close and successor runs) and RespondWorkflowTaskFailed, plus the reported-problems search
 * attribute.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: a completion is computed from a read of history and committed with the leased task; a commit that loses
 * a race with a concurrent append (WorkflowHistoryConflictError) is recomputed up to three times, except for
 * speculative and paginated completions. Activity-only conflicts are handled before releasing the page buffer.
 *
 * Phases: respondWorkflowTaskCompletedOnce resolves the task, checks pagination, answers query tasks and merges
 * pages; completeWorkflowTask then classifies the task, drafts its events, applies its commands and messages,
 * schedules follow-up tasks, commits, and does the post-commit work. The values passed between the phases, and the
 * computations over them that need no service state, are in ./workflow-task-completion-model.ts.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import {
  WorkflowHistoryConflictError,
  type LeasedTask,
  type NewTask,
  type WorkflowRecord,
  type WorkflowStart,
  type WorkflowStatus,
} from '../../domain.js';
import type { WorkflowQueryCompletion, WorkflowStickyQueueUpdate } from '../../persistence/store.js';
import { ActivityStateConflictError } from '../../persistence/activity-commit.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  EventType,
  historyEvent,
  historyEventId,
  historyEventsWithIds,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import {
  indexWorkflowUpdateHistory,
  workflowProtocolMessageTypeUrl,
  type WorkflowUpdateHistoryIndex,
} from '../workflow-update-protocol.js';
import {
  historyEventType,
  isOpenWorkflow,
  required,
  taskTokenString,
  timestampMilliseconds,
} from '../workflow-service-helpers.js';
import type { BusinessIdReuseReservation } from '../business-id-reuse-limiter.js';
import {
  WorkflowTaskCompletionBufferLostError,
  WorkflowTaskCompletionBufferSizeExceededError,
  WorkflowTaskCompletionInvalidPageError,
  type WorkflowExecutionLimits,
  type WorkflowTaskCompletionPaginationSettings,
} from '../workflow-task-completion-pagination.js';
import {
  CommandType,
  TimeoutType,
  WorkflowTaskFailedCause,
  enumSymbolForValue,
  historyState,
  PendingActivityIndex,
  PendingTimerStartedEventIndex,
  resetWorkflowTaskAttemptCauses,
  timeoutTypeEnumValues,
  validateWorkflowCommandSequence,
  workflowShouldWakeAfter,
  workflowTaskCommandFailure,
  workflowTaskFailedCauseEnumValues,
  truncateWorkflowFailure,
  workflowPayloadSizeExceedsLimit,
  WorkflowActivityHistoryIndex,
  type WorkflowActivityCancellationState,
  closedActivityScheduledEventIds,
  type WorkerDeploymentTarget,
} from './workflow-service-support.js';
import {
  cancelledActivityScheduledEventId,
  completesOnlyWithUpdateRejections,
  completingWorkerDeployment,
  completionTaskInvalidations,
  eagerActivitySchedule,
  indexProtocolMessages,
  isTransientWorkflowTask,
  releaseOnce,
  unpersistedWorkflowTaskEvents,
  workflowTaskCompletedEvent,
  workflowTaskCompletionEventIds,
  workflowTaskStartPersisted,
  type AppliedCompletionCommands,
  type CompletingWorkerDeployment,
  type CompletionFollowUp,
  type CompletionOutcome,
  type CompletionRecordUpdates,
  type CompletionRollback,
  type FinalCompletionCommands,
  type LeasedWorkflowTask,
  type RespondWorkflowTaskCompletedRequest,
  type WorkflowCommand,
  type WorkflowProtocolMessage,
  type WorkflowTaskCompletionContext,
  type WorkflowTaskCompletionDraft,
  type WorkflowTaskCompletionInput,
} from './workflow-task-completion-model.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowTaskCompletion uses; see WorkflowServiceHost. */
export type WorkflowTaskCompletionHost = Pick<WorkflowServiceHost,
  | 'applyCommand' | 'applyWorkflowUpdateMessages' | 'assertRequestTaskNamespace'
  | 'assertWorkerVersioningWorkflowApisEnabled' | 'asyncStore' | 'childCloseTasks'
  | 'clearWorkflowUpdateDelivery' | 'commitWorkflowUpdateStates' | 'completeQueryTask'
  | 'discardUnacceptedWorkflowUpdates' | 'discardWorkflowUpdateCallbackDeliveries'
  | 'eagerActivityTaskResponses' | 'enableTestServiceTimeSkipping' | 'enqueueSpeculativeWorkflowTask'
  | 'failSpeculativeWorkflowTask' | 'hasUnprocessedWorkflowUpdateForTask'
  | 'hasWorkflowUpdateAfterStartedTask' | 'key' | 'parentCloseTasks' | 'prometheusMetrics'
  | 'rejectUnprocessedWorkflowUpdates' | 'releaseSpeculativeWorkflowTask' | 'reserveWorkflowBusinessIdReuse'
  | 'restoreSpeculativeWorkflowTaskLease' | 'restoreWorkflowUpdates' | 'returnWorkflowTaskForCompletedWorker'
  | 'resolveWorkflowQueryCompletions'
  | 'routeSpeculativeWorkflowTaskToken' | 'sameWorkerDeploymentTarget' | 'sessionWorkerHeartbeatTimeoutMs'
  | 'snapshotWorkflowUpdates' | 'speculativeWorkflowTaskLeases' | 'takeSpeculativeWorkflowTask'
  | 'workerDeploymentTargetFromValue' | 'workflowCloseActivityWorkerCommandTasks' | 'workflowCronSuccessor'
  | 'workflowRetryPlan' | 'workflowSessionActivityScheduledEventIds' | 'workflowSessionBinding'
  | 'workflowTaskCompletionPagination' | 'workflowTaskCompletionPaginationConfigProvider'
  | 'workflowTaskHistoryView' | 'workflowTaskScheduledEvent' | 'workflowTaskScheduledEventFromHistory' | 'workflowTaskSessionInfo'
  | 'workflowTaskTimeoutFromHistory'
  | 'workflowVersioningState' | 'workflowWrites'
>;

class WorkflowTaskTerminatedByCommandError extends Error {}

export class WorkflowTaskCompletion {
  constructor(private readonly host: WorkflowTaskCompletionHost) {}

  /**
   * Completes a workflow task, recomputing the completion when history changed between reading
   * the workflow and committing (typically a signal or cancel request that arrived while the
   * worker was running the task). The failed commit wrote nothing and left the task leased, and
   * command processing before the commit only reads, so the completion is rebuilt against the new
   * history: the new event is kept and a follow-up workflow task is scheduled for it. Paginated and
   * speculative completions keep their retry state only inside completeLeasedWorkflowTask.
   */
  async respondWorkflowTaskCompleted(request: ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskCompletedRequest>): Promise<unknown> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const retryable = !this.host.speculativeWorkflowTaskLeases.has(token) &&
      !request.intermediatePage && Number(request.pageNumber ?? 0) === 0 &&
      !this.host.workflowTaskCompletionPagination.hasBuffer(token);
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.respondWorkflowTaskCompletedOnce(request);
      } catch (error) {
        if (!retryable || attempt >= 3 || !(error instanceof WorkflowHistoryConflictError) ||
          error instanceof ActivityStateConflictError) throw error;
      }
    }
  }

  /**
   * One attempt at RespondWorkflowTaskCompleted, in phases: resolve the leased task and check the request's
   * pagination fields; answer a query task; load the open workflow; buffer an intermediate page, or merge the final
   * page into the command list; then complete the workflow task (completeWorkflowTask). However the completion
   * ends, the task's pagination state is cleared and a merged page buffer released.
   */
  private async respondWorkflowTaskCompletedOnce(request: RespondWorkflowTaskCompletedRequest): Promise<unknown> {
    this.host.assertWorkerVersioningWorkflowApisEnabled(
      String(request.namespace ?? ''), request.workerVersionStamp,
    );
    const lease = await this.resolveLeasedWorkflowTask(request);
    const paginationSettings = await this.validateCompletionPagination(request, lease);
    if (lease.task.kind === 'workflow-query') return this.answerQueryTask(request, lease);
    // From loading the run through the commit, one cycle at a time per workflow in this process (see
    // WorkflowWriteSerializer), so a signal arriving mid-completion waits instead of conflicting with the commit.
    return this.host.workflowWrites.run(lease.task, () => this.completeLeasedWorkflowTask(request, lease, paginationSettings));
  }

  private async completeLeasedWorkflowTask(
    request: RespondWorkflowTaskCompletedRequest,
    lease: LeasedWorkflowTask,
    paginationSettings: WorkflowTaskCompletionPaginationSettings,
  ): Promise<unknown> {
    let record = await this.loadOpenWorkflowForCompletion(request, lease);
    if (request.intermediatePage) {
      await this.bufferIntermediateCompletionPage(request, lease, record, paginationSettings);
      return {};
    }
    const finalCommands = this.mergeFinalCompletionPage(request, lease.task);
    try {
      // A changed activity attempt leaves History untouched. Retry before releasing merged
      // pages, while the commands and any restored speculative lease are still available.
      for (let attempt = 0; ; attempt++) {
        const bufferedWorkflowEvents = lease.speculativeTask
          ? [] : await this.host.asyncStore.listBufferedWorkflowEvents(this.host.key(record));
        try {
          return await this.completeWorkflowTask({
            request, ...lease, record, paginationSettings, bufferedWorkflowEvents, ...finalCommands,
          });
        } catch (error) {
          if (!(error instanceof ActivityStateConflictError) || attempt >= 3) throw error;
          // Rollback installs a new lease object with a renewed deadline. Claiming checks identity.
          if (lease.speculativeTask) lease = await this.resolveLeasedWorkflowTask(request);
          record = await this.loadOpenWorkflowForCompletion(request, lease);
        }
      }
    } finally {
      this.host.workflowTaskCompletionPagination.clearWorkflowTask(lease.task);
      finalCommands.releasePageBuffer();
    }
  }

  /**
   * Resolves the request's task token to its leased workflow or query task (a persisted task, or a speculative one
   * held in memory) and checks that the request names the task's namespace. Unknown tokens are NOT_FOUND.
   */
  private async resolveLeasedWorkflowTask(
    request: Pick<RespondWorkflowTaskCompletedRequest, 'namespace' | 'taskToken'>,
  ): Promise<LeasedWorkflowTask> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const speculativeTask = this.host.speculativeWorkflowTaskLeases.get(token);
    const task = await this.host.asyncStore.getTaskByToken(token) ?? speculativeTask;
    if (!task) await this.host.routeSpeculativeWorkflowTaskToken(token);
    if (!task || (task.kind !== 'workflow' && task.kind !== 'workflow-query')) {
      this.host.workflowTaskCompletionPagination.clearByToken(token);
      throw new RpcError(status.NOT_FOUND, 'Workflow task token is unknown or expired');
    }
    await this.host.assertRequestTaskNamespace(request, task);
    return { token, task, speculativeTask };
  }

  /**
   * Checks the request's pagination fields and returns the namespace's pagination settings. Pages need pagination
   * enabled (or a buffer already in flight for the task), must be well formed, and cannot complete a query task.
   */
  private async validateCompletionPagination(
    request: RespondWorkflowTaskCompletedRequest,
    { token, task }: LeasedWorkflowTask,
  ): Promise<WorkflowTaskCompletionPaginationSettings> {
    const taskNamespace = await this.host.asyncStore.getNamespaceById(task.namespaceId);
    const paginationSettings = this.host.workflowTaskCompletionPagination.settingsForNamespace(
      taskNamespace?.name ?? task.namespaceId,
    );
    const paginationRequested = Boolean(request.intermediatePage) || Number(request.pageNumber ?? 0) > 0;
    const paginationInFlight = this.host.workflowTaskCompletionPagination.hasBuffer(token);
    if (paginationRequested && !paginationSettings.enabled && !paginationInFlight) {
      throw new RpcError(status.FAILED_PRECONDITION, 'workflow task completion pagination is disabled');
    }
    if (paginationSettings.enabled || paginationInFlight) {
      try {
        this.host.workflowTaskCompletionPagination.validatePageRequest(request);
      } catch (error) {
        throw this.workflowTaskCompletionPaginationRpcError(error);
      }
    }
    if (task.kind === 'workflow-query' && paginationRequested) {
      throw new RpcError(status.INVALID_ARGUMENT, 'workflow task completion pagination cannot be used for query tasks');
    }
    return paginationSettings;
  }

  /** Completes a query task with the worker's result for its query, or requeues the query when there is none. */
  private async answerQueryTask(
    request: RespondWorkflowTaskCompletedRequest,
    { token, task }: LeasedWorkflowTask,
  ): Promise<unknown> {
    if (!task.queryId) throw new RpcError(status.INTERNAL, 'Query task has no query identifier');
    const result = request.queryResults?.[task.queryId];
    if (!result) {
      if (!await this.host.asyncStore.requeueWorkflowQuery(token)) throw new RpcError(status.NOT_FOUND, 'Query task token was completed by another worker');
      return {};
    }
    const completion: WorkflowQueryCompletion = {
      queryId: task.queryId,
      resultData: temporal.api.query.v1.WorkflowQueryResult.encode({
        resultType: Number(result.resultType ?? 0),
        answer: result.answer ?? null,
        errorMessage: result.errorMessage ?? '',
        failure: result.failure ?? null,
      }).finish(),
    };
    await this.host.completeQueryTask(token, task, completion);
    return {};
  }

  /**
   * Loads the task's workflow, which must exist and be open. A task whose workflow closed meanwhile is completed (or
   * its speculative lease released) before the request fails with NOT_FOUND. A paused workflow cannot be forced to
   * create a new workflow task.
   */
  private async loadOpenWorkflowForCompletion(
    request: RespondWorkflowTaskCompletedRequest,
    { token, task, speculativeTask }: LeasedWorkflowTask,
  ): Promise<WorkflowRecord> {
    const record = await this.host.asyncStore.getWorkflow(task);
    if (!record) {
      this.host.workflowTaskCompletionPagination.clearByToken(token);
      throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    }
    if (!isOpenWorkflow(record.status)) {
      if (speculativeTask) await this.host.releaseSpeculativeWorkflowTask(token, false);
      else await this.host.asyncStore.completeTask(token);
      this.host.workflowTaskCompletionPagination.clearWorkflowTask(task);
      throw new RpcError(status.NOT_FOUND, 'Workflow execution closed before the task completed');
    }
    if (record.status === 'paused' && request.forceCreateNewWorkflowTask === true) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'Workflow is paused and force create new workflow task is not allowed.');
    }
    return record;
  }

  /**
   * Buffers an intermediate page of commands until the final page arrives. A page that overflows the buffer is
   * INVALID_ARGUMENT; on a first attempt the overflow also fails the task and terminates the workflow.
   */
  private async bufferIntermediateCompletionPage(
    request: RespondWorkflowTaskCompletedRequest,
    { token, task, speculativeTask }: LeasedWorkflowTask,
    record: WorkflowRecord,
    paginationSettings: WorkflowTaskCompletionPaginationSettings,
  ): Promise<void> {
    try {
      this.host.workflowTaskCompletionPagination.appendIntermediatePage(task, request, paginationSettings);
    } catch (error) {
      if (error instanceof WorkflowTaskCompletionBufferSizeExceededError) {
        if (task.attempt > 1) throw new RpcError(status.INVALID_ARGUMENT, error.message);
        await this.failWorkflowTaskAndTerminate(
          token, task, request, speculativeTask, record,
          WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_REQUEST_TOO_LARGE,
          'workflow task completion buffer size exceeds the per-workflow limit',
        );
        throw new RpcError(status.INVALID_ARGUMENT, error.message);
      }
      throw this.workflowTaskCompletionPaginationRpcError(error);
    }
  }

  /**
   * The command list to apply: for a final page (pageNumber > 0), the buffered pages' commands followed by the
   * page's own, together with the release of the merged buffer; otherwise just the request's commands.
   */
  private mergeFinalCompletionPage(request: RespondWorkflowTaskCompletedRequest, task: LeasedTask): FinalCompletionCommands {
    let commands = request.commands ?? [];
    let release: (() => void) | undefined;
    if (Number(request.pageNumber ?? 0) > 0) {
      try {
        const merged = this.host.workflowTaskCompletionPagination.mergeFinalPage(task, request);
        commands = [...merged.commands, ...commands];
        release = merged.release;
      } catch (error) {
        throw this.workflowTaskCompletionPaginationRpcError(error);
      }
    }
    return { commands, releasePageBuffer: releaseOnce(release) };
  }

  /**
   * Completes a workflow task with its final command list. A speculative task overtaken by new input is discarded;
   * otherwise the task is classified (classifyCompletion), its events drafted (startCompletionDraft), its commands
   * applied and committed (applyAndCommitCompletion), and the post-commit work done (finishCommittedCompletion).
   * When the completion fails before it commits, the update state and a claimed speculative lease are rolled back,
   * unless the server already persisted an outcome for the task.
   */
  private async completeWorkflowTask(input: WorkflowTaskCompletionInput): Promise<unknown> {
    const { token, task, speculativeTask, record } = input;
    validateWorkflowCommandSequence(input.commands);
    const versioningRevisionNumber = Number(task.versioningRevisionNumber ?? record.versioningRevisionNumber ?? 0);
    record.versioningRevisionNumber = versioningRevisionNumber;
    const currentHistory = await this.host.workflowTaskHistoryView(task);
    if (speculativeTask && workflowShouldWakeAfter(currentHistory, task.startedEventId ?? 0)) {
      return this.discardSpeculativeTaskOvertakenByInput(token, speculativeTask, record, currentHistory);
    }
    const ctx = this.classifyCompletion(input, currentHistory, versioningRevisionNumber);
    const draft = await this.startCompletionDraft(ctx);
    const rollback: CompletionRollback = {
      updateStateSnapshot: this.host.snapshotWorkflowUpdates(this.host.key(record)),
      speculativeTaskClaimed: false,
      outcomePersisted: false,
    };
    let outcome: CompletionOutcome;
    try {
      outcome = await this.applyAndCommitCompletion(ctx, draft, rollback);
    } catch (error) {
      if (error instanceof WorkflowTaskTerminatedByCommandError) return {};
      if (!rollback.outcomePersisted) {
        this.host.restoreWorkflowUpdates(this.host.key(record), rollback.updateStateSnapshot);
        if (speculativeTask && rollback.speculativeTaskClaimed) {
          this.host.restoreSpeculativeWorkflowTaskLease(token, speculativeTask);
        }
      }
      throw error;
    }
    if (!outcome.committed) return outcome.response;
    return this.finishCommittedCompletion(ctx, draft, outcome);
  }

  /**
   * A speculative task whose workflow received new input while it ran is dropped instead of completed (none of its
   * events were written), and a normal workflow task is scheduled for the input unless one is already pending in
   * history or queued. That task delivers the updates again.
   *
   * The worker gets NOT_FOUND, as from Temporal when it has lost a speculative task: its cached workflow has already
   * run the updates, so it must evict that state and replay. A successful response would leave it ahead of history.
   */
  private async discardSpeculativeTaskOvertakenByInput(
    token: string,
    speculativeTask: LeasedTask,
    record: WorkflowRecord,
    currentHistory: readonly Uint8Array[],
  ): Promise<never> {
    if (!this.host.takeSpeculativeWorkflowTask(token, speculativeTask)) {
      throw new RpcError(status.NOT_FOUND, 'Workflow task token is unknown or expired');
    }
    const key = this.host.key(record);
    this.host.clearWorkflowUpdateDelivery(key, token);
    if (historyState(currentHistory) === 'none' && !await this.host.asyncStore.hasQueuedWorkflowTask(key)) {
      const scheduledEventId = record.nextEventId;
      const scheduled = await this.host.workflowTaskScheduledEventFromHistory(scheduledEventId, record, currentHistory);
      await this.host.asyncStore.appendHistory(key, [scheduled], [{
        ...key,
        kind: 'workflow',
        taskQueue: record.taskQueue,
        scheduledEventId,
      }]);
    }
    throw new RpcError(status.NOT_FOUND, 'Workflow task not found: new workflow input arrived while it ran');
  }

  /**
   * Classifies the task being completed (speculative, transient or normal; see isTransientWorkflowTask) and derives
   * what stays fixed for the rest of the completion: the event ids, the task's session, and the worker-versioning
   * facts about the completing worker (its deployment target, the one-time override target, and whether it ends
   * the workflow's versioning transition).
   */
  private classifyCompletion(
    input: WorkflowTaskCompletionInput,
    currentHistory: readonly Uint8Array[],
    versioningRevisionNumber: number,
  ): WorkflowTaskCompletionContext {
    const { request, task, speculativeTask, record } = input;
    const transientTask = isTransientWorkflowTask(task, speculativeTask, currentHistory);
    const eventIds = workflowTaskCompletionEventIds(task, speculativeTask, record, transientTask);
    const taskHistory = transientTask ? [...currentHistory, ...(task.transientHistory ?? [])] : currentHistory;
    const oneTimeOverrideTarget = this.host.workerDeploymentTargetFromValue(
      this.host.workflowVersioningState(taskHistory).versioningOverride?.oneTime?.targetDeploymentVersion,
    );
    const sessionInfo = speculativeTask
      ? undefined
      : this.host.workflowTaskSessionInfo(taskHistory, eventIds.startedEventId);
    const workerDeployment = completingWorkerDeployment(request);
    const completedWorkerTarget = workerDeployment.versioned
      ? this.host.workerDeploymentTargetFromValue({
        deploymentName: workerDeployment.options?.deploymentName,
        buildId: workerDeployment.options?.buildId,
      })
      : undefined;
    const endsTransition = this.endsVersioningTransition(record, workerDeployment, completedWorkerTarget);
    return {
      ...input,
      ...eventIds,
      currentHistory,
      transientTask,
      sessionInfo,
      versioningRevisionNumber,
      versioningTransition: endsTransition ? { active: false } : undefined,
      workerDeployment,
      oneTimeOverrideTarget,
      completedWorkerTarget,
    };
  }

  /**
   * Whether the completion ends the workflow's active versioning transition: the completing worker runs the
   * transition's target version or, for a transition to unversioned workers, is itself unversioned.
   */
  private endsVersioningTransition(
    record: WorkflowRecord,
    workerDeployment: CompletingWorkerDeployment,
    completedWorkerTarget: WorkerDeploymentTarget | undefined,
  ): boolean {
    if (!record.versioningTransitionActive) return false;
    if (record.versioningTransitionTarget) {
      return Boolean(completedWorkerTarget && this.host.sameWorkerDeploymentTarget(
        record.versioningTransitionTarget, completedWorkerTarget,
      ));
    }
    return !workerDeployment.versioned;
  }

  /**
   * Starts the draft of what the completion writes: WORKFLOW_TASK_COMPLETED, preceded by the task's own SCHEDULED
   * and STARTED events when those are not persisted (speculative and transient tasks), and the timeout tasks the
   * completion invalidates.
   */
  private async startCompletionDraft(ctx: WorkflowTaskCompletionContext): Promise<WorkflowTaskCompletionDraft> {
    const { request, task, record } = ctx;
    const completedEvent = workflowTaskCompletedEvent(request, ctx, ctx.workerDeployment);
    let events: Uint8Array[];
    if (ctx.speculativeTask) {
      events = [
        await this.host.workflowTaskScheduledEventFromHistory(
          ctx.completedScheduledEventId, record, ctx.currentHistory, task.attempt,
        ),
        historyEvent(ctx.startedEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
          scheduledEventId: ctx.completedScheduledEventId,
          identity: request.identity ?? '',
          requestId: randomUUID(),
          attempt: task.attempt,
        }),
        completedEvent,
      ];
    } else if (ctx.transientTask) {
      events = [...(task.transientHistory ?? []), completedEvent];
    } else {
      events = [completedEvent];
    }
    return {
      events,
      newTasks: [],
      taskInvalidations: completionTaskInvalidations(ctx),
      eagerActivitySchedules: [],
      eagerActivityCancelScheduledEventIds: new Set<number>(),
      rejectedWorkflowUpdateIds: new Set<string>(),
    };
  }

  /**
   * Applies the completion to the draft and commits it: indexes the protocol messages, handles a workflow task
   * heartbeat, applies the commands and then the messages no command referenced, rejects a close that raced with
   * new input, schedules the follow-up tasks and the sticky queue, and finally either drops a no-op speculative
   * completion or commits. Runs inside completeWorkflowTask's rollback scope.
   */
  private async applyAndCommitCompletion(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    rollback: CompletionRollback,
  ): Promise<CompletionOutcome> {
    const { request, speculativeTask } = ctx;
    const protocolMessages = indexProtocolMessages(request);
    const noCommands = ctx.commands.length === 0 && protocolMessages.size === 0;
    const workflowTaskHeartbeatStartedAtUpdate = request.forceCreateNewWorkflowTask === true && noCommands
      ? await this.workflowTaskHeartbeatStartedAt(ctx, draft.events, rollback)
      : null;
    const applied = await this.applyCompletionCommands(ctx, draft, protocolMessages, rollback);
    if (!applied.finalStatus) this.applyUnreferencedProtocolMessages(ctx, draft, applied);
    if (this.closesWithUndeliveredInput(ctx, applied.finalStatus)) {
      // As in Temporal, the worker is told to replay with the new events.
      throw await this.failTaskWithUnhandledCommand(ctx, rollback);
    }
    draft.events.push(...historyEventsWithIds(
      this.undeliveredBufferedEvents(ctx), ctx.completionEventIdBase + draft.events.length,
    ));
    const followUp = await this.scheduleFollowUpTasks(ctx, draft, applied);
    const stickyTaskQueueUpdate = this.completionStickyTaskQueueUpdate(ctx, draft, applied.finalStatus);
    if (speculativeTask && this.isNoOpSpeculativeCompletion(ctx, draft, applied, followUp, noCommands)) {
      const response = await this.dropNoOpSpeculativeCompletion(ctx, speculativeTask, draft, followUp, rollback);
      return { committed: false, response };
    }
    await this.commitCompletion(ctx, draft, {
      finalStatus: applied.finalStatus,
      successorWorkflow: applied.successorWorkflow,
      stickyTaskQueueUpdate,
      workflowTaskHeartbeatStartedAtUpdate,
    }, rollback);
    return { committed: true, finalStatus: applied.finalStatus, followUp };
  }

  /**
   * For a workflow task heartbeat (forceCreateNewWorkflowTask with no commands or messages): returns when the
   * current run of heartbeats started (as recorded on the workflow, else the task's scheduled time, else now). Once
   * the run has lasted longer than the namespace's heartbeat timeout, the task is timed out instead
   * (timeOutHeartbeatingWorkflowTask) and the request fails.
   */
  private async workflowTaskHeartbeatStartedAt(
    ctx: WorkflowTaskCompletionContext,
    events: Uint8Array[],
    rollback: CompletionRollback,
  ): Promise<number> {
    const { task, record, currentHistory } = ctx;
    const scheduledEvent = [...currentHistory, ...(task.transientHistory ?? []), ...events].find(data =>
      historyEventId(data) === ctx.completedScheduledEventId &&
      historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
    );
    const now = await this.workflowTimeNow([
      ...currentHistory,
      ...(task.transientHistory ?? []),
      ...events,
    ]);
    const heartbeatStartedAt = record.workflowTaskHeartbeatStartedAt ?? (
      scheduledEvent ? timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime) : now
    );
    if (record.workflowTaskHeartbeatStartedAt !== undefined &&
      now - record.workflowTaskHeartbeatStartedAt > ctx.paginationSettings.workflowTaskHeartbeatTimeoutMs) {
      throw await this.timeOutHeartbeatingWorkflowTask(ctx, events, now, rollback);
    }
    return heartbeatStartedAt;
  }

  /**
   * Times out a workflow task whose heartbeats outlasted the heartbeat timeout: persists WORKFLOW_TASK_TIMED_OUT
   * (after the task's own unpersisted events) and a new attempt-1 workflow task on the normal queue, settles the
   * task's updates, and returns the NOT_FOUND error the worker gets.
   */
  private async timeOutHeartbeatingWorkflowTask(
    ctx: WorkflowTaskCompletionContext,
    events: Uint8Array[],
    now: number,
    rollback: CompletionRollback,
  ): Promise<RpcError> {
    const { token, task, speculativeTask, record, startedEventId, completedScheduledEventId } = ctx;
    const timeoutEventId = speculativeTask || ctx.transientTask ? startedEventId + 1 : record.nextEventId;
    const timeoutEvent = historyEvent(timeoutEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
      'workflowTaskTimedOutEventAttributes', {
        scheduledEventId: completedScheduledEventId,
        startedEventId,
        timeoutType: TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
      }, now);
    const bufferedEvents = speculativeTask ? [] : historyEventsWithIds(ctx.bufferedWorkflowEvents, timeoutEventId + 1);
    const nextScheduledEventId = timeoutEventId + bufferedEvents.length + 1;
    const timeoutEvents = [
      ...unpersistedWorkflowTaskEvents(ctx, events),
      timeoutEvent,
      ...bufferedEvents,
      await this.host.workflowTaskScheduledEvent(
        nextScheduledEventId,
        { ...record, stickyTaskQueue: '' },
        1,
        this.host.workflowTaskTimeoutFromHistory(ctx.currentHistory),
        now,
      ),
    ];
    const retryTask: NewTask = {
      ...this.host.key(record),
      kind: 'workflow',
      taskQueue: record.taskQueue,
      scheduledEventId: nextScheduledEventId,
      // The persisted WORKFLOW_TASK_SCHEDULED is attempt 1; leasing counts that attempt.
      attempt: 0,
    };
    const attemptsSinceLastSuccess = this.workflowTaskAttemptsSinceLastSuccessAfterProblem(record, task.attempt);
    const reportedProblemsUpdate = await this.reportedProblemsForWorkflowTask(
      record.namespaceId,
      attemptsSinceLastSuccess,
      'WorkflowTaskTimedOut',
      'WorkflowTaskTimedOutCause',
      timeoutTypeEnumValues,
      TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
    );
    let saved: boolean;
    if (speculativeTask) {
      this.claimSpeculativeTask(token, speculativeTask, rollback);
      saved = await this.host.asyncStore.completeSpeculativeWorkflowTaskAndAppendHistory(
        this.host.key(record),
        timeoutEvents,
        {
          newTasks: [retryTask],
          stickyTaskQueueUpdate: null,
          reportedProblemsUpdate,
          workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
          workflowTaskHeartbeatStartedAtUpdate: null,
        },
      );
    } else {
      saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, this.host.key(record), timeoutEvents, {
        newTasks: [retryTask],
        invalidateTasks: { kind: 'workflow', scheduledEventId: completedScheduledEventId, startedEventId, attempt: task.attempt },
        stickyTaskQueueUpdate: null,
        reportedProblemsUpdate,
        workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
        workflowTaskHeartbeatStartedAtUpdate: null,
        expectedBufferedWorkflowEvents: ctx.bufferedWorkflowEvents,
        clearBufferedWorkflowEvents: ctx.bufferedWorkflowEvents.length > 0,
      });
    }
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Workflow task token was completed by another worker');
    rollback.outcomePersisted = true;
    this.host.commitWorkflowUpdateStates(this.host.key(record));
    await this.host.rejectUnprocessedWorkflowUpdates(this.host.key(record), token);
    this.host.clearWorkflowUpdateDelivery(this.host.key(record), token);
    if (speculativeTask) await this.host.releaseSpeculativeWorkflowTask(token, false);
    this.host.workflowTaskCompletionPagination.clearWorkflowTask(task);
    return new RpcError(status.NOT_FOUND, 'Workflow task heartbeat timeout');
  }

  /**
   * Applies the completion's commands in order, adding their events, tasks, invalidations, eager activities and
   * rejected updates to the draft, and stops after a command that closes the workflow. A command the server rejects
   * fails the task (failTaskForRejectedCommand).
   */
  private async applyCompletionCommands(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    protocolMessages: Map<string, WorkflowProtocolMessage>,
    rollback: CompletionRollback,
  ): Promise<AppliedCompletionCommands> {
    const { request, record, currentHistory, sessionInfo } = ctx;
    let protocolHistory: Uint8Array[] | undefined;
    const getProtocolHistory = (): Uint8Array[] =>
      protocolHistory ??= [...currentHistory, ...draft.events];
    let pendingActivities: PendingActivityIndex | undefined;
    const isActivityIdPending = (activityId: string): boolean => {
      pendingActivities ??= new PendingActivityIndex(getProtocolHistory());
      return pendingActivities.has(activityId);
    };
    let cancellationHistory: WorkflowActivityHistoryIndex | undefined;
    let bufferedActivityCloses: Set<number> | undefined;
    const getActivityCancellationState = async (scheduledEventId: number): Promise<WorkflowActivityCancellationState> => {
      const index = cancellationHistory ??= new WorkflowActivityHistoryIndex(getProtocolHistory());
      if (!index.hasScheduledEvent(scheduledEventId)) {
        return { scheduled: false, cancelRequested: false, pending: false, isRunning: false };
      }
      if (index.hasCancelRequest(scheduledEventId)) {
        return { scheduled: true, cancelRequested: true, pending: false, isRunning: false };
      }
      bufferedActivityCloses ??= closedActivityScheduledEventIds(ctx.bufferedWorkflowEvents);
      if (bufferedActivityCloses.has(scheduledEventId)) {
        return { scheduled: true, cancelRequested: false, pending: false, isRunning: false, closeBuffered: true };
      }
      const key = this.host.key(record);
      const pause = await this.host.asyncStore.getActivityPause(key, scheduledEventId);
      if (!index.isPending(scheduledEventId, pause)) {
        return { scheduled: true, cancelRequested: false, pending: false, isRunning: false };
      }
      const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
      (draft.activityCancellationStates ??= new Map()).set(scheduledEventId, executionState);
      return {
        scheduled: true,
        cancelRequested: false,
        pending: true,
        isRunning: executionState ? executionState.state === 'started' : index.isAttemptRunning(scheduledEventId),
        ...(executionState ? { executionState } : {}),
      };
    };
    let workflowExecutionLimits: WorkflowExecutionLimits | undefined;
    const getWorkflowExecutionLimits = async (): Promise<WorkflowExecutionLimits> => {
      if (workflowExecutionLimits) return workflowExecutionLimits;
      const namespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
      if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${record.namespaceId} was not found`);
      workflowExecutionLimits = this.host.workflowTaskCompletionPaginationConfigProvider
        .workflowExecutionLimitsForNamespace(namespace.name);
      return workflowExecutionLimits;
    };
    let timerHistoryIndex: PendingTimerStartedEventIndex | undefined;
    const getPendingTimerStartedEventId = (timerId: string): number | undefined => {
      timerHistoryIndex ??= new PendingTimerStartedEventIndex(getProtocolHistory());
      return timerHistoryIndex.get(timerId);
    };
    const consumedProtocolMessageIds = new Set<string>();
    const initiatedChildWorkflowIds = new Set<string>();
    let finalStatus: WorkflowStatus | undefined;
    let successorWorkflow: WorkflowStart | undefined;
    for (const command of ctx.commands) {
      const closingStatus = command.commandType === CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION ? 'completed'
        : command.commandType === CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION ? 'failed'
          : command.commandType === CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION ? 'canceled'
            : command.commandType === CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION
              ? 'continued-as-new' : undefined;
      if (closingStatus && this.closesWithUndeliveredInput(ctx, closingStatus)) {
        throw await this.failTaskWithUnhandledCommand(ctx, rollback);
      }
      const cancelledActivityId = cancelledActivityScheduledEventId(command);
      if (cancelledActivityId !== undefined) draft.eagerActivityCancelScheduledEventIds.add(cancelledActivityId);
      const eventId = ctx.completionEventIdBase + draft.events.length;
      let applied: Awaited<ReturnType<WorkflowTaskCompletionHost['applyCommand']>>;
      try {
        applied = await this.host.applyCommand(command, eventId, ctx.completedEventId, record, {
          messages: protocolMessages,
          consumedMessageIds: consumedProtocolMessageIds,
          get history() { return getProtocolHistory(); },
          identity: String(request.identity ?? ''),
          getWorkflowExecutionLimits,
          updateSequencingEventId: ctx.startedEventId - 1,
          getWorkflowUpdateHistoryIndex: () => this.workflowUpdateHistoryIndex(ctx),
          getPendingTimerStartedEventId,
          isActivityIdPending,
          initiatedChildWorkflowIds,
          getActivityCancellationState,
          ...(sessionInfo ? { sessionInfo } : {}),
        });
      } catch (error) {
        throw await this.failTaskForRejectedCommand(ctx, command, error, rollback);
      }
      if (command.commandType === CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION) {
        const workflowId = command.startChildWorkflowExecutionCommandAttributes?.workflowId;
        if (workflowId) initiatedChildWorkflowIds.add(workflowId);
      }
      const eagerActivity = eagerActivitySchedule(command, applied.event, eventId, record);
      if (eagerActivity) draft.eagerActivitySchedules.push(eagerActivity);
      if (applied.successorWorkflow) successorWorkflow = applied.successorWorkflow;
      for (const updateId of applied.rejectedWorkflowUpdateIds ?? []) {
        draft.rejectedWorkflowUpdateIds.add(updateId);
      }
      if (command.commandType === CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION) {
        const failed = await this.workflowExecutionFailedEvent(ctx, draft.events, command, eventId);
        successorWorkflow = failed.successorWorkflow;
        applied.event = failed.event;
      }
      if (applied.events) {
        draft.events.push(...applied.events);
        protocolHistory?.push(...applied.events);
      }
      if (applied.event) {
        draft.events.push(applied.event);
        protocolHistory?.push(applied.event);
      }
      if (applied.tasks) draft.newTasks.push(...applied.tasks);
      if (applied.invalidateTasks) draft.taskInvalidations.push(...applied.invalidateTasks);
      if (applied.status) {
        finalStatus = applied.status;
        break;
      }
    }
    return { finalStatus, successorWorkflow, protocolMessages, consumedProtocolMessageIds };
  }

  /**
   * Rebuilds a FailWorkflowExecution command's WORKFLOW_EXECUTION_FAILED event with the retry state and the run that
   * continues the workflow (a retry, else a cron run), and returns that successor run too.
   */
  private async workflowExecutionFailedEvent(
    ctx: WorkflowTaskCompletionContext,
    events: Uint8Array[],
    command: WorkflowCommand,
    eventId: number,
  ): Promise<{ event: Uint8Array; successorWorkflow: WorkflowStart | undefined }> {
    const { record, currentHistory } = ctx;
    const failure = command.failWorkflowExecutionCommandAttributes?.failure;
    const retryPlan = await this.host.workflowRetryPlan(record, failure ?? undefined);
    const successorWorkflow = retryPlan.successor ?? await this.host.workflowCronSuccessor(record,
      [...currentHistory, ...events], { failure });
    const event = historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, 'workflowExecutionFailedEventAttributes', {
      failure,
      retryState: retryPlan.retryState,
      workflowTaskCompletedEventId: ctx.completedEventId,
      newExecutionRunId: successorWorkflow?.runId ?? '',
    });
    return { event, successorWorkflow };
  }

  /**
   * Turns an error from applyCommand into the error the worker gets. A command failure (workflowTaskCommandFailure)
   * fails the task on the worker's behalf, except that a retried task (attempt > 1) whose failure is not an
   * unhandled command only gets INVALID_ARGUMENT. Any other error is rethrown as is.
   */
  private async failTaskForRejectedCommand(
    ctx: WorkflowTaskCompletionContext,
    command: WorkflowCommand,
    error: unknown,
    rollback: CompletionRollback,
  ): Promise<RpcError> {
    const commandFailure = workflowTaskCommandFailure(command.commandType, error);
    if (!commandFailure) throw error;
    const unhandledCommand = commandFailure.cause ===
      WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND;
    if (ctx.task.attempt > 1 && !unhandledCommand) {
      return new RpcError(status.INVALID_ARGUMENT, commandFailure.message);
    }
    if (commandFailure.terminateWorkflow) {
      const failureMessage = `${enumSymbolForValue(workflowTaskFailedCauseEnumValues, commandFailure.cause)}: ${commandFailure.message}`;
      this.host.restoreWorkflowUpdates(this.host.key(ctx.record), rollback.updateStateSnapshot);
      await this.failWorkflowTaskAndTerminate(
        ctx.token, ctx.task, ctx.request, ctx.speculativeTask, ctx.record,
        commandFailure.cause, failureMessage, rollback,
      );
      throw new WorkflowTaskTerminatedByCommandError();
    }
    // As in Temporal, the worker learns that its completion was rejected.
    return this.failTaskOnWorkersBehalf(ctx, rollback, commandFailure.cause, {
      message: commandFailure.message,
      serverFailureInfo: { nonRetryable: false },
    }, unhandledCommand ? 'UnhandledCommand' : commandFailure.message);
  }

  /** Fails the task with UNHANDLED_COMMAND, so that the worker replays with the input it missed. */
  private failTaskWithUnhandledCommand(
    ctx: WorkflowTaskCompletionContext,
    rollback: CompletionRollback,
  ): Promise<RpcError> {
    return this.failTaskOnWorkersBehalf(
      ctx, rollback, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND, undefined, 'UnhandledCommand',
    );
  }

  /**
   * Fails the task on the worker's behalf (RespondWorkflowTaskFailed with the given cause and failure) after
   * restoring the update state the completion changed, and returns the INVALID_ARGUMENT error the worker gets. The
   * failure is then the task's persisted outcome, so the completion's rollback leaves the update state alone.
   */
  private async failTaskOnWorkersBehalf(
    ctx: WorkflowTaskCompletionContext,
    rollback: CompletionRollback,
    cause: number,
    failure: Temporal.api.failure.v1.IFailure | undefined,
    message: string,
  ): Promise<RpcError> {
    this.host.restoreWorkflowUpdates(this.host.key(ctx.record), rollback.updateStateSnapshot);
    // A completion carries its worker version as workerVersionStamp; a failure carries it as workerVersion.
    await this.respondWorkflowTaskFailed({
      ...ctx.request, cause, ...(failure ? { failure } : {}), workerVersion: ctx.request.workerVersionStamp,
    });
    rollback.outcomePersisted = true;
    return new RpcError(status.INVALID_ARGUMENT, message);
  }

  /**
   * As in Temporal, messages no PROTOCOL_MESSAGE command referenced (older SDKs send none) are processed after the
   * commands, in the order they were sent. Only called when no command closed the workflow.
   */
  private applyUnreferencedProtocolMessages(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    applied: AppliedCompletionCommands,
  ): void {
    if (applied.protocolMessages.size === applied.consumedProtocolMessageIds.size) return;
    const protocolHistory = [...ctx.currentHistory, ...draft.events];
    for (const [messageId, message] of applied.protocolMessages) {
      if (applied.consumedProtocolMessageIds.has(messageId)) continue;
      applied.consumedProtocolMessageIds.add(messageId);
      const updateApplication = this.host.applyWorkflowUpdateMessages(
        [message], protocolHistory, ctx.completionEventIdBase + draft.events.length,
        this.host.key(ctx.record),
        workflowProtocolMessageTypeUrl(message).includes('temporal.api.update.v1.')
          ? this.workflowUpdateHistoryIndex(ctx) : undefined,
        ctx.startedEventId - 1,
      );
      draft.events.push(...updateApplication.events);
      protocolHistory.push(...updateApplication.events);
      for (const updateId of updateApplication.rejectedUpdateIds) draft.rejectedWorkflowUpdateIds.add(updateId);
    }
  }

  /**
   * The buffered events the completion appends. As in Temporal (checkAndClearTimerFiredEvent), a buffered firing of a
   * timer that the worker cancels in this completion is dropped: the timer counts as cancelled.
   */
  private undeliveredBufferedEvents(ctx: WorkflowTaskCompletionContext): Uint8Array[] {
    if (ctx.bufferedWorkflowEvents.length === 0) return [];
    const cancelledTimerIds = new Set(ctx.commands.flatMap(command =>
      command.commandType === CommandType.COMMAND_TYPE_CANCEL_TIMER &&
        command.cancelTimerCommandAttributes?.timerId
        ? [String(command.cancelTimerCommandAttributes.timerId)]
        : []));
    return ctx.bufferedWorkflowEvents.filter(event => historyEventType(event) !== EventType.EVENT_TYPE_TIMER_FIRED ||
      !cancelledTimerIds.has(String(decodeHistoryEvent(event).timerFiredEventAttributes?.timerId ?? '')));
  }

  /**
   * Whether a normal (not speculative) task's completion closes the workflow although input the worker never saw
   * arrived after the task started. As in Temporal, such a close is rejected.
   */
  private closesWithUndeliveredInput(
    ctx: WorkflowTaskCompletionContext,
    finalStatus: WorkflowStatus | undefined,
  ): boolean {
    if (ctx.speculativeTask || !finalStatus) return false;
    return this.undeliveredBufferedEvents(ctx).length > 0 || workflowShouldWakeAfter(ctx.currentHistory, ctx.startedEventId);
  }

  /** Whether the history has a wake-up event (a signal, say) after the task started. */
  private inputArrivedAfterTaskStarted(
    ctx: WorkflowTaskCompletionContext,
    history: readonly Uint8Array[],
  ): boolean {
    return ctx.bufferedWorkflowEvents.length > 0 || workflowShouldWakeAfter(history, ctx.startedEventId);
  }

  private workflowUpdateHistoryIndex(ctx: WorkflowTaskCompletionContext): WorkflowUpdateHistoryIndex {
    if (!ctx.workflowUpdateHistoryIndex) {
      ctx.workflowUpdateHistoryIndex = indexWorkflowUpdateHistory(ctx.currentHistory);
    }
    return ctx.workflowUpdateHistoryIndex;
  }

  /**
   * Adds the tasks that follow the completion to the draft: a session worker-loss timer for a session task; a new
   * workflow task when input arrived while this one ran (or, for a speculative task whose only new input is an
   * update, a speculative follow-up after the commit) or when the worker forced one; and, when the workflow closed,
   * the child, parent and activity-worker close tasks.
   */
  private async scheduleFollowUpTasks(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    applied: AppliedCompletionCommands,
  ): Promise<CompletionFollowUp> {
    const { request, token, task, speculativeTask, record, currentHistory, sessionInfo, startedEventId } = ctx;
    const { finalStatus } = applied;
    if (!finalStatus && sessionInfo?.workerQueue && !sessionInfo.exclusiveWorker) {
      draft.newTasks.push({
        ...this.host.key(record),
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: 0,
        triggerEventId: startedEventId,
        timeoutType: 'session-worker-loss',
        availableAt: Date.now() + this.host.sessionWorkerHeartbeatTimeoutMs,
      });
    }

    // As in Temporal, the completion's sticky attributes (or session) set the queue of the next task.
    const completionStickyRecord: WorkflowRecord = {
      ...record,
      stickyTaskQueue: String(sessionInfo?.workerQueue || request.stickyAttributes?.workerTaskQueue?.name || ''),
    };
    // Both slices are in event ID order. Check the new events first, then just the persisted tail.
    const wakeAfter = speculativeTask ? task.startedEventId ?? 0 : startedEventId;
    const workflowWakeAfterStartedTask = workflowShouldWakeAfter(draft.events, wakeAfter) ||
      workflowShouldWakeAfter(currentHistory, wakeAfter);
    const updateWakeAfterStartedTask = this.host.hasWorkflowUpdateAfterStartedTask(
      this.host.key(record), startedEventId, token,
    );
    let enqueueSpeculativeFollowUp = false;
    if (record.status === 'running' && !finalStatus && (workflowWakeAfterStartedTask || updateWakeAfterStartedTask) &&
      !draft.newTasks.some(newTask => newTask.kind === 'workflow')) {
      if (speculativeTask && updateWakeAfterStartedTask && !workflowWakeAfterStartedTask) {
        enqueueSpeculativeFollowUp = true;
      } else {
        await this.scheduleNextWorkflowTask(ctx, draft, completionStickyRecord);
      }
    }
    if (record.status === 'running' && !finalStatus && request.forceCreateNewWorkflowTask === true &&
      !draft.newTasks.some(newTask => newTask.kind === 'workflow' && newTask.workflowId === record.workflowId &&
        newTask.runId === record.runId)) {
      await this.scheduleNextWorkflowTask(ctx, draft, completionStickyRecord);
    }

    if (finalStatus) {
      // The parent close policy applies to this run's children whenever it closes. This workflow's own parent hears
      // only from the last run: a continued, retried or cron run reports through its successor.
      if (finalStatus !== 'continued-as-new' && !applied.successorWorkflow) {
        draft.newTasks.push(...this.host.childCloseTasks(record, currentHistory));
      }
      draft.newTasks.push(...this.host.parentCloseTasks(record, currentHistory));
      draft.newTasks.push(...await this.host.workflowCloseActivityWorkerCommandTasks(record, currentHistory));
    }
    return { workflowWakeAfterStartedTask, updateWakeAfterStartedTask, enqueueSpeculativeFollowUp };
  }

  /** Appends WORKFLOW_TASK_SCHEDULED for the workflow's next task, and the task itself, to the draft. */
  private async scheduleNextWorkflowTask(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    completionStickyRecord: WorkflowRecord,
  ): Promise<void> {
    const scheduledEventId = ctx.completionEventIdBase + draft.events.length;
    draft.events.push(await this.host.workflowTaskScheduledEventFromHistory(
      scheduledEventId, completionStickyRecord, ctx.currentHistory,
    ));
    draft.newTasks.push({
      ...this.host.key(ctx.record),
      kind: 'workflow',
      taskQueue: ctx.record.taskQueue,
      scheduledEventId,
    });
  }

  /**
   * The sticky queue update to commit: cleared when the workflow closed (unless the task ran on an exclusive session
   * worker), otherwise taken from the completion's sticky attributes or the task's session.
   */
  private completionStickyTaskQueueUpdate(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    finalStatus: WorkflowStatus | undefined,
  ): WorkflowStickyQueueUpdate | null {
    if (finalStatus && !ctx.sessionInfo?.exclusiveWorker) return null;
    const hasSessionWorkerQueue = Boolean(ctx.sessionInfo?.workerQueue);
    return this.workflowStickyTaskQueueUpdate(ctx.request, ctx.sessionInfo,
      hasSessionWorkerQueue
        ? this.host.workflowSessionActivityScheduledEventIds([...ctx.currentHistory, ...draft.events])
        : undefined);
  }

  /**
   * Whether a speculative task's completion changed nothing: no commands or messages (or only update rejections),
   * no events beyond the task's own three, no tasks, invalidations, wake-ups or close, and no admitted update still
   * waiting on the task. As in Temporal, such a completion is dropped instead of written.
   */
  private isNoOpSpeculativeCompletion(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    applied: AppliedCompletionCommands,
    followUp: CompletionFollowUp,
    noCommands: boolean,
  ): boolean {
    const onlyUpdateRejectionMessages = completesOnlyWithUpdateRejections(
      ctx.commands, applied.protocolMessages, applied.consumedProtocolMessageIds,
    );
    return (noCommands || onlyUpdateRejectionMessages) && draft.events.length === 3 && draft.newTasks.length === 0 &&
      draft.taskInvalidations.length === 0 && !followUp.workflowWakeAfterStartedTask &&
      !followUp.updateWakeAfterStartedTask && !applied.finalStatus &&
      !this.host.hasUnprocessedWorkflowUpdateForTask(this.host.key(ctx.record), ctx.token);
  }

  /**
   * Drops a no-op speculative completion without writing anything: claims the task, rejects its unprocessed
   * updates, commits the update state and enqueues a speculative follow-up if one is due. The response's
   * resetHistoryEventId (the previous WORKFLOW_TASK_STARTED) tells the worker where to roll its history back to.
   */
  private async dropNoOpSpeculativeCompletion(
    ctx: WorkflowTaskCompletionContext,
    speculativeTask: LeasedTask,
    draft: WorkflowTaskCompletionDraft,
    followUp: CompletionFollowUp,
    rollback: CompletionRollback,
  ): Promise<{ resetHistoryEventId: number }> {
    const { token, task, record } = ctx;
    const resetHistoryEventId = await this.host.asyncStore.getPreviousWorkflowTaskStartedEventId(
      this.host.key(record), task.scheduledEventId,
    );
    this.claimSpeculativeTask(token, speculativeTask, rollback);
    await this.host.rejectUnprocessedWorkflowUpdates(this.host.key(record), token);
    await this.host.discardWorkflowUpdateCallbackDeliveries(this.host.key(record), [...draft.rejectedWorkflowUpdateIds]);
    this.host.clearWorkflowUpdateDelivery(this.host.key(record), token);
    this.host.commitWorkflowUpdateStates(this.host.key(record));
    if (followUp.enqueueSpeculativeFollowUp) {
      this.host.enqueueSpeculativeWorkflowTask(this.host.key(record), record.taskQueue, task.attempt + 1);
    }
    return { resetHistoryEventId };
  }

  /**
   * Takes the speculative task out of the in-memory lease table, so that no other request can complete it, and
   * records that a rollback must put it back. NOT_FOUND when another request took it first.
   */
  private claimSpeculativeTask(token: string, speculativeTask: LeasedTask, rollback: CompletionRollback): void {
    if (!this.host.takeSpeculativeWorkflowTask(token, speculativeTask)) {
      throw new RpcError(status.NOT_FOUND, 'Workflow task token is unknown or expired');
    }
    rollback.speculativeTaskClaimed = true;
  }

  /**
   * Commits the completion: writes the draft's events, tasks and invalidations and the record updates together with
   * the completed task in one store call (holding a business-ID reuse reservation for a successor run), then commits
   * the update state and releases the page buffer. A close that lost a commit race with new input fails the task
   * on the worker's behalf instead (inputArrivedDuringCommit).
   */
  private async commitCompletion(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    updates: CompletionRecordUpdates,
    rollback: CompletionRollback,
  ): Promise<void> {
    const { token, task, speculativeTask, record, versioningRevisionNumber, versioningTransition } = ctx;
    const { finalStatus, successorWorkflow, stickyTaskQueueUpdate, workflowTaskHeartbeatStartedAtUpdate } = updates;
    const reportedProblemsUpdate = await this.workflowTaskProblemThreshold(record.namespaceId) > 0 ? [] : undefined;
    const queryCompletions = await this.workflowTaskQueryCompletions(ctx);
    if (speculativeTask) this.claimSpeculativeTask(token, speculativeTask, rollback);
    const activityCondition = draft.activityCancellationStates && {
      nextEventId: record.nextEventId,
      stateTransitionCount: record.stateTransitionCount,
      attempts: draft.activityCancellationStates,
    };
    let saved: boolean;
    let successorReuseReservation: BusinessIdReuseReservation | undefined;
    try {
      if (successorWorkflow) {
        successorReuseReservation = await this.host.reserveWorkflowBusinessIdReuse(
          record.namespaceId, record.workflowId,
        );
      }
      if (speculativeTask) {
        saved = await this.host.asyncStore.completeSpeculativeWorkflowTaskAndAppendHistory(
          this.host.key(record),
          draft.events,
          {
            activityCondition,
            newTasks: draft.newTasks,
            status: finalStatus,
            successorWorkflow,
            stickyTaskQueueUpdate,
            invalidateTasks: draft.taskInvalidations,
            versioningRevisionNumber,
            versioningTransition,
            reportedProblemsUpdate,
            workflowTaskAttemptsSinceLastSuccessUpdate: 0,
            workflowTaskHeartbeatStartedAtUpdate,
          },
        );
      } else {
        saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, draft.events, {
          activityCondition,
          newTasks: draft.newTasks,
          status: finalStatus,
          invalidateTasks: draft.taskInvalidations,
          successorWorkflow,
          stickyTaskQueueUpdate,
          queryCompletions,
          versioningRevisionNumber,
          versioningTransition,
          reportedProblemsUpdate,
          workflowTaskAttemptsSinceLastSuccessUpdate: 0,
          workflowTaskHeartbeatStartedAtUpdate,
          expectedBufferedWorkflowEvents: ctx.bufferedWorkflowEvents,
          clearBufferedWorkflowEvents: ctx.bufferedWorkflowEvents.length > 0,
        });
      }
      if (saved) successorReuseReservation?.commit();
    } catch (error) {
      if (!speculativeTask && finalStatus && error instanceof WorkflowHistoryConflictError &&
        await this.inputArrivedDuringCommit(ctx)) {
        throw await this.failTaskWithUnhandledCommand(ctx, rollback);
      }
      throw error;
    } finally {
      successorReuseReservation?.release();
    }
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Workflow task token was completed by another worker');
    if (queryCompletions.length > 0) {
      await this.host.resolveWorkflowQueryCompletions(queryCompletions);
    }
    if (ctx.oneTimeOverrideTarget && ctx.completedWorkerTarget &&
      this.host.sameWorkerDeploymentTarget(ctx.oneTimeOverrideTarget, ctx.completedWorkerTarget)) {
      this.host.prometheusMetrics?.recordWorkerDeploymentOneTimeOverrideFulfilled();
    }
    this.host.commitWorkflowUpdateStates(this.host.key(record));
    this.host.workflowTaskCompletionPagination.clearWorkflowTask(task);
    ctx.releasePageBuffer();
  }

  private async workflowTaskQueryCompletions(
    ctx: WorkflowTaskCompletionContext,
  ): Promise<WorkflowQueryCompletion[]> {
    if (ctx.speculativeTask || ctx.task.kind !== 'workflow' || !ctx.request.queryResults) return [];
    const results = ctx.request.queryResults;
    const pendingQueries = await this.host.asyncStore.listPendingWorkflowQueries(this.host.key(ctx.record));
    const pendingQueryIds = new Set(pendingQueries.map(query => query.queryId));
    return Object.entries(results).flatMap(([queryId, result]) => {
      if (!pendingQueryIds.has(queryId) || !result) return [];
      return [{
        queryId,
        resultData: temporal.api.query.v1.WorkflowQueryResult.encode({
          resultType: Number(result.resultType ?? temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_UNSPECIFIED),
          answer: result.answer ?? null,
          errorMessage: result.errorMessage ?? '',
          failure: result.failure ?? null,
        }).finish(),
      }];
    });
  }

  /**
   * After a closing commit lost to a concurrent append: whether the workflow is still open and the append brought
   * input (a wake-up event) that arrived after the task started.
   */
  private async inputArrivedDuringCommit(ctx: WorkflowTaskCompletionContext): Promise<boolean> {
    const latestRecord = await this.host.asyncStore.getWorkflow(this.host.key(ctx.record));
    if (!latestRecord || !isOpenWorkflow(latestRecord.status)) return false;
    const latestHistory = await this.host.asyncStore.listHistory(this.host.key(ctx.record));
    if (this.inputArrivedAfterTaskStarted(ctx, latestHistory)) return true;
    return (await this.host.asyncStore.listBufferedWorkflowEvents(this.host.key(ctx.record))).length >
      ctx.bufferedWorkflowEvents.length;
  }

  /**
   * Post-commit work and the response: settles the task's update callbacks and deliveries (discarding the
   * unaccepted updates of a closed workflow), enqueues a speculative follow-up, releases the speculative lease, and
   * answers with the eagerly dispatched activities and, when the worker asked for it, its next workflow task.
   */
  private async finishCommittedCompletion(
    ctx: WorkflowTaskCompletionContext,
    draft: WorkflowTaskCompletionDraft,
    { finalStatus, followUp }: Extract<CompletionOutcome, { committed: true }>,
  ): Promise<unknown> {
    const { request, token, task, speculativeTask, record, sessionInfo } = ctx;
    await this.host.discardWorkflowUpdateCallbackDeliveries(this.host.key(record), [...draft.rejectedWorkflowUpdateIds]);
    await this.host.rejectUnprocessedWorkflowUpdates(this.host.key(record), token);
    this.host.clearWorkflowUpdateDelivery(this.host.key(record), token);
    if (finalStatus) this.host.discardUnacceptedWorkflowUpdates(this.host.key(record));
    if (followUp.enqueueSpeculativeFollowUp) {
      this.host.enqueueSpeculativeWorkflowTask(this.host.key(record), record.taskQueue, task.attempt + 1);
    }
    if (speculativeTask) await this.host.releaseSpeculativeWorkflowTask(token, false);
    const activityTasks = finalStatus ? [] : await this.host.eagerActivityTaskResponses(
      request, record, draft.eagerActivitySchedules, draft.eagerActivityCancelScheduledEventIds,
    );
    const nextWorkflowTask = draft.newTasks.find(newTask => newTask.kind === 'workflow' &&
      newTask.workflowId === record.workflowId && newTask.runId === record.runId);
    const workflowTask = request.returnNewWorkflowTask === true
      ? await this.host.returnWorkflowTaskForCompletedWorker(
        request, record, nextWorkflowTask?.scheduledEventId, sessionInfo,
      )
      : undefined;
    return {
      ...(workflowTask ? { workflowTask } : {}),
      ...(activityTasks.length ? { activityTasks } : {}),
    };
  }

  private workflowTaskCompletionPaginationRpcError(error: unknown): RpcError {
    if (error instanceof WorkflowTaskCompletionBufferLostError) {
      const detail = temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure.encode({}).finish();
      return new RpcError(status.UNAVAILABLE, error.message, [{
        typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure',
        value: detail,
      }]);
    }
    if (error instanceof WorkflowTaskCompletionInvalidPageError) {
      return new RpcError(status.INVALID_ARGUMENT, error.message);
    }
    if (error instanceof RpcError) return error;
    return error instanceof Error
      ? new RpcError(status.INTERNAL, error.message)
      : new RpcError(status.INTERNAL, 'workflow task completion pagination failed');
  }

  private async failWorkflowTaskAndTerminate(
    token: string,
    task: LeasedTask,
    request: RespondWorkflowTaskCompletedRequest,
    speculativeTask: LeasedTask | undefined,
    record: WorkflowRecord,
    failedCause: number,
    failureMessage: string,
    rollback?: CompletionRollback,
  ): Promise<void> {
    const key = this.host.key(record);
    const history = await this.host.asyncStore.listHistory(task);
    const transientTask = Boolean(speculativeTask) || (task.attempt > 1 &&
      Boolean(task.transientHistory?.length === 2) && !workflowTaskStartPersisted(task, history));
    const transientHistory = transientTask ? task.transientHistory ?? [] : [];
    const startedEventId = speculativeTask ? task.scheduledEventId + 1 : task.startedEventId ?? record.nextEventId - 1;
    const failedEventId = transientHistory.length > 0
      ? historyEventId(transientHistory[transientHistory.length - 1]!) + 1
      : record.nextEventId;
    const failure = {
      message: failureMessage,
      source: 'Server',
      serverFailureInfo: { nonRetryable: false },
      failureInfo: 'serverFailureInfo',
    };
    const bufferedWorkflowEvents = speculativeTask
      ? [] : await this.host.asyncStore.listBufferedWorkflowEvents(key);
    const bufferedEvents = historyEventsWithIds(bufferedWorkflowEvents, failedEventId + 1);
    const events = [
      ...transientHistory,
      historyEvent(failedEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED, 'workflowTaskFailedEventAttributes', {
        scheduledEventId: task.scheduledEventId,
        startedEventId,
        cause: failedCause,
        failure,
        identity: request.identity ?? '',
        binaryChecksum: request.binaryChecksum ?? '',
        workerVersion: request.workerVersionStamp,
      }),
      ...bufferedEvents,
      historyEvent(failedEventId + 1 + bufferedWorkflowEvents.length, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
        'workflowExecutionTerminatedEventAttributes', {
          reason: failureMessage,
          identity: 'history-service',
          cause: 0,
        }),
    ];
    const closeTasks = [
      ...await this.host.workflowCloseActivityWorkerCommandTasks(record, history),
      ...this.host.childCloseTasks(record, history),
      ...this.host.parentCloseTasks(record, history.concat(bufferedEvents)),
    ];
    const attemptsSinceLastSuccess = this.workflowTaskAttemptsSinceLastSuccessAfterProblem(record, task.attempt);
    const reportedProblemsUpdate = await this.reportedProblemsForWorkflowTask(
      record.namespaceId,
      attemptsSinceLastSuccess,
      'WorkflowTaskFailed',
      'WorkflowTaskFailedCause',
      workflowTaskFailedCauseEnumValues,
      failedCause,
    );

    if (speculativeTask) {
      if (!this.host.takeSpeculativeWorkflowTask(token, speculativeTask)) {
        throw new RpcError(status.NOT_FOUND, 'Workflow task token is unknown or expired');
      }
      try {
        const saved = await this.host.asyncStore.completeSpeculativeWorkflowTaskAndAppendHistory(key, events, {
          newTasks: closeTasks,
          status: 'terminated',
          stickyTaskQueueUpdate: null,
          reportedProblemsUpdate,
          workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
        });
        if (!saved) throw new RpcError(status.NOT_FOUND, 'Workflow task token was completed by another worker');
      } catch (error) {
        this.host.restoreSpeculativeWorkflowTaskLease(token, speculativeTask);
        throw error;
      }
    } else {
      const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, events, {
        newTasks: closeTasks,
        status: 'terminated',
        invalidateTasks: { kind: 'timeout', scheduledEventId: task.scheduledEventId, includeQueued: true },
        reportedProblemsUpdate,
        workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
        expectedBufferedWorkflowEvents: bufferedWorkflowEvents,
        clearBufferedWorkflowEvents: bufferedWorkflowEvents.length > 0,
      });
      if (!saved) throw new RpcError(status.NOT_FOUND, 'Workflow task token was completed by another worker');
    }

    if (rollback) rollback.outcomePersisted = true;
    this.host.workflowTaskCompletionPagination.clearWorkflowTask(task);
    await this.host.rejectUnprocessedWorkflowUpdates(key, token);
    this.host.clearWorkflowUpdateDelivery(key, token);
    this.host.discardUnacceptedWorkflowUpdates(key);
  }

  private workflowStickyTaskQueueUpdate(
    request: Pick<RespondWorkflowTaskCompletedRequest, 'stickyAttributes'>,
    sessionInfo?: Temporal.api.session.v1.ISessionInfo,
    sessionActivityScheduledEventIds?: number[],
  ): WorkflowStickyQueueUpdate | null {
    const attributes = request.stickyAttributes;
    const sessionWorkerQueue = String(sessionInfo?.workerQueue ?? '');
    if (sessionWorkerQueue) {
      const requestedQueue = String(attributes?.workerTaskQueue?.name ?? '');
      if (requestedQueue && requestedQueue !== sessionWorkerQueue) {
        throw new RpcError(status.INVALID_ARGUMENT, 'stickyAttributes.workerTaskQueue.name must match the session worker queue');
      }
      const scheduleToStartTimeout = attributes?.scheduleToStartTimeout;
      const rawTimeoutMs = scheduleToStartTimeout ? durationMilliseconds(scheduleToStartTimeout) : 5_000;
      if (!Number.isFinite(rawTimeoutMs) || rawTimeoutMs < 0 || rawTimeoutMs > Number.MAX_SAFE_INTEGER) {
        throw new RpcError(status.INVALID_ARGUMENT, 'stickyAttributes.scheduleToStartTimeout must be a nonnegative duration');
      }
      return {
        taskQueue: sessionWorkerQueue,
        scheduleToStartTimeoutMs: 0,
        ...(sessionActivityScheduledEventIds?.length ? { sessionActivityScheduledEventIds } : {}),
      };
    }
    if (!attributes) return null;
    const taskQueue = required(attributes.workerTaskQueue?.name, 'stickyAttributes.workerTaskQueue.name');
    const scheduleToStartTimeout = attributes.scheduleToStartTimeout;
    const rawTimeoutMs = scheduleToStartTimeout ? durationMilliseconds(scheduleToStartTimeout) : 5_000;
    if (!Number.isFinite(rawTimeoutMs) || rawTimeoutMs < 0 || rawTimeoutMs > Number.MAX_SAFE_INTEGER) {
      throw new RpcError(status.INVALID_ARGUMENT, 'stickyAttributes.scheduleToStartTimeout must be a nonnegative duration');
    }
    return { taskQueue, scheduleToStartTimeoutMs: Math.floor(rawTimeoutMs || 5_000) };
  }

  async respondWorkflowTaskFailed(request: ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskFailedRequest>): Promise<unknown> {
    for (let attempt = 0; ; attempt += 1) {
      try {
        return await this.respondWorkflowTaskFailedOnce(request);
      } catch (error) {
        if (!(error instanceof WorkflowHistoryConflictError) || attempt >= 3) throw error;
      }
    }
  }

  private async respondWorkflowTaskFailedOnce(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRespondWorkflowTaskFailedRequest>,
  ): Promise<unknown> {
    const { token, task, speculativeTask } = await this.resolveLeasedWorkflowTask(request);
    if (task.kind === 'workflow-query') {
      if (!await this.host.asyncStore.requeueWorkflowQuery(token)) throw new RpcError(status.NOT_FOUND, 'Query task token was completed by another worker');
      return {};
    }
    const failure = request.failure
      ? await this.normalizeWorkflowTaskFailure(task, request.failure)
      : request.failure;
    const normalizedRequest = failure === request.failure ? request : { ...request, failure };
    if (speculativeTask) {
      await this.host.failSpeculativeWorkflowTask(token, speculativeTask, normalizedRequest);
      this.host.workflowTaskCompletionPagination.clearWorkflowTask(task);
      return {};
    }
    const record = await this.host.asyncStore.getWorkflow(task);
    if (!record) {
      this.host.workflowTaskCompletionPagination.clearByToken(token);
      throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    }
    const history = await this.host.asyncStore.listHistory(task);
    const bufferedWorkflowEvents = await this.host.asyncStore.listBufferedWorkflowEvents(this.host.key(record));
    const startedEventId = task.startedEventId ?? record.nextEventId - 1;
    const transientStartedEventId = Number(task.startedEventId ?? task.scheduledEventId + 1);
    const transientAttempt = task.attempt > 1 && task.transientHistory?.length === 2 &&
      !history.some(data => historyEventId(data) === transientStartedEventId &&
        historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED);
    // A failed transient attempt leaves no trace in history and is retried. As in Temporal, input buffered behind it is
    // written and handed to a new, normal task; otherwise no attempt would ever see that input, and every attempt to
    // close the workflow would be rejected because of it. Unlike Temporal, the attempt's own events are written before
    // the input: the stores keep a started transient attempt's event IDs reserved, so events can only follow it.
    const transientHistory = transientAttempt && bufferedWorkflowEvents.length > 0 ? task.transientHistory ?? [] : [];
    const retryTransientAttempt = transientAttempt && transientHistory.length === 0;
    const failedEventId = transientHistory.length > 0 ? transientStartedEventId + 1 : record.nextEventId;
    const sessionInfo = this.host.workflowSessionBinding(record, history);
    const clearStickyTaskQueue = Boolean(record.stickyTaskQueue && !sessionInfo);
    const resetWorkflowTaskAttempt = resetWorkflowTaskAttemptCauses.has(Number(request.cause ?? 0));
    const taskQueue = sessionInfo?.workerQueue ? String(sessionInfo.workerQueue) : record.taskQueue;
    const events = retryTransientAttempt ? [] : [...transientHistory, historyEvent(failedEventId,
      EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED, 'workflowTaskFailedEventAttributes', {
        scheduledEventId: task.scheduledEventId,
        startedEventId,
        cause: request.cause ?? 0,
        failure,
        identity: request.identity ?? '',
        binaryChecksum: request.binaryChecksum ?? '',
        workerVersion: request.workerVersion,
      })];
    events.push(...historyEventsWithIds(bufferedWorkflowEvents, failedEventId + 1));
    const tasks: NewTask[] = [];
    // As in Temporal, buffered events that arrived while the task ran make the next task a normal
    // attempt-1 task with its own WORKFLOW_TASK_SCHEDULED rather than a transient retry.
    const newInputArrived = !retryTransientAttempt && record.status === 'running' &&
      (bufferedWorkflowEvents.length > 0 || workflowShouldWakeAfter(history, startedEventId));
    let nextScheduledEventId = record.nextEventId + 1;
    if (newInputArrived) {
      nextScheduledEventId = failedEventId + 1 + bufferedWorkflowEvents.length;
      events.push(await this.host.workflowTaskScheduledEvent(nextScheduledEventId,
        clearStickyTaskQueue ? { ...record, stickyTaskQueue: '' } : record, 1,
        this.host.workflowTaskTimeoutFromHistory(history)));
    }
    if (record.status === 'running') {
      const scheduledEventId = retryTransientAttempt ? task.scheduledEventId : nextScheduledEventId;
      // Leasing counts an attempt, so the retry is stored with the attempt that just failed and is
      // delivered as the next one. (A reset retry keeps its existing transient attempt-2 shape.)
      tasks.push({ ...this.host.key(record), kind: 'workflow', taskQueue, scheduledEventId,
        attempt: newInputArrived ? 0 : clearStickyTaskQueue || resetWorkflowTaskAttempt ? 1 : task.attempt });
      if (sessionInfo?.workerQueue && !sessionInfo.exclusiveWorker) tasks.push({
        ...this.host.key(record),
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: 0,
        triggerEventId: startedEventId,
        timeoutType: 'session-worker-loss',
        availableAt: Date.now() + this.host.sessionWorkerHeartbeatTimeoutMs,
      });
    }
    const attemptsSinceLastSuccess = this.workflowTaskAttemptsSinceLastSuccessAfterProblem(
      record, task.attempt, !clearStickyTaskQueue,
    );
    const reportedProblemsUpdate = await this.reportedProblemsForWorkflowTask(
      record.namespaceId,
      attemptsSinceLastSuccess,
      'WorkflowTaskFailed',
      'WorkflowTaskFailedCause',
      workflowTaskFailedCauseEnumValues,
      request.cause ?? 0,
    );
    const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, events, {
      newTasks: tasks,
      invalidateTasks: { kind: 'timeout', scheduledEventId: task.scheduledEventId, includeQueued: true },
      stickyTaskQueueUpdate: clearStickyTaskQueue ? null : undefined,
      reportedProblemsUpdate,
      workflowTaskAttemptsSinceLastSuccessUpdate: attemptsSinceLastSuccess,
      expectedBufferedWorkflowEvents: bufferedWorkflowEvents,
      clearBufferedWorkflowEvents: bufferedWorkflowEvents.length > 0,
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Workflow task token was completed by another worker');
    this.host.workflowTaskCompletionPagination.clearWorkflowTask(task);
    this.host.clearWorkflowUpdateDelivery(this.host.key(record), token);
    return {};
  }

  private async normalizeWorkflowTaskFailure(
    task: LeasedTask,
    failure: Temporal.api.failure.v1.IFailure,
  ): Promise<Temporal.api.failure.v1.IFailure> {
    const namespace = await this.host.asyncStore.getNamespaceById(task.namespaceId);
    if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${task.namespaceId} was not found`);
    const limits = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(namespace.name);
    const size = temporal.api.failure.v1.Failure.encode(failure).finish().byteLength;
    if (!workflowPayloadSizeExceedsLimit(
      size,
      limits.blobSizeLimitWarnBytes,
      limits.blobSizeLimitErrorBytes,
    )) return failure;
    return {
      message: 'Failure exceeds size limit.',
      serverFailureInfo: { nonRetryable: true },
      failureInfo: 'serverFailureInfo',
      cause: truncateWorkflowFailure(failure, limits.blobSizeLimitWarnBytes),
    };
  }

  private async workflowTaskProblemThreshold(namespaceId: string): Promise<number> {
    const namespace = await this.host.asyncStore.getNamespaceById(namespaceId);
    return namespace
      ? this.host.workflowTaskCompletionPaginationConfigProvider
        .numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute(namespace.name)
      : 0;
  }

  async reportedProblemsForWorkflowTask(
    namespaceId: string,
    attemptsSinceLastSuccess: number,
    category: 'WorkflowTaskFailed' | 'WorkflowTaskTimedOut',
    enumType: 'WorkflowTaskFailedCause' | 'WorkflowTaskTimedOutCause',
    enumValues: Record<string, number>,
    enumValue: unknown,
  ): Promise<string[] | undefined> {
    const threshold = await this.workflowTaskProblemThreshold(namespaceId);
    if (threshold === 0 || attemptsSinceLastSuccess < threshold) return undefined;
    return [
      `category=${category}`,
      `cause=${enumType}${enumSymbolForValue(enumValues, enumValue)}`,
    ];
  }

  workflowTaskAttemptsSinceLastSuccessAfterProblem(
    record: WorkflowRecord,
    taskAttempt: number,
    incrementFailureCount = true,
  ): number {
    const attemptsSinceLastSuccess = record.workflowTaskAttemptsSinceLastSuccess ?? 0;
    return incrementFailureCount
      ? Math.max(1, attemptsSinceLastSuccess + 1, taskAttempt)
      : attemptsSinceLastSuccess;
  }

  private async workflowTimeNow(history: Uint8Array[], wallClockTime = Date.now()): Promise<number> {
    const testServiceState = this.host.enableTestServiceTimeSkipping
      ? await this.host.asyncStore.getTestServiceTimeSkippingState(wallClockTime)
      : undefined;
    const latest = history.at(-1);
    const latestEventTime = latest ? timestampMilliseconds(decodeHistoryEvent(latest).eventTime) : 0;
    return Math.max(
      wallClockTime,
      testServiceState?.enabled ? testServiceState.currentTime : wallClockTime,
      latestEventTime,
    );
  }
}
