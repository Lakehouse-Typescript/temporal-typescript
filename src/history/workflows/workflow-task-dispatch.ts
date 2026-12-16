/**
 * Worker polls: PollWorkflowTaskQueue and PollNexusTaskQueue, workflow task poll responses (with the first history
 * page), WorkflowTaskStarted events, returning a new workflow task to a worker that completed one, long-poll waiting
 * and worker poll cancellation.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: the started event is built inside the store's task-start transaction, so the poll response matches what
 * was committed.
 */
import type { ForwardedPollFields } from '../../transport/internal-request-fields.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { LeasedTask, NewTask, WorkflowRecord, WorkflowVersioningTransitionUpdate } from '../../domain.js';
import type {
  AsyncTaskEligibility,
  AsyncTaskStartTransactionContext,
  NativeAsyncEventStore,
} from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  historyEventType,
  timestamp,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { required, taskTokenBytes } from '../workflow-service-helpers.js';
import { workerDeploymentPollOptions } from '../deployments/worker-deployment-records.js';
import { remapHistoryEventSearchAttributes } from '../../search-attribute-aliases.js';
import { completedWorkflowTaskStartedEventId } from '../../persistence/workflow-task-history.js';
import type { OnRpcCancelled } from '../../matching/matching-service.js';
import { toWorkflowTaskQueuePollResponseFromHistory } from '../../matching/matching-protocol.js';
import { historyState, matchingTaskQueueTypeForKind } from './workflow-service-support.js';
import { monotonicNow } from '../../timers.js';
import { encodeHistoryPageToken } from './history-page-tokens.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowTaskDispatch uses; see WorkflowServiceHost. */
export type WorkflowTaskDispatchHost = Pick<WorkflowServiceHost,
  | 'assertWorkerVersioningWorkflowApisEnabled' | 'asyncStore' | 'boundedHistoryPage' | 'canWorkerLeaseTaskAsync' | 'clearStaleStickyWorkflowTasksAsync' | 'deployments' | 'getNamespaceAsync' | 'historyClient' | 'historyPageMaxEvents' | 'key' | 'leaseSpeculativeWorkflowTask' | 'matchingClient' | 'matchingService' | 'matchingTaskQueue' | 'nexus' | 'observeTaskQueuePoller' | 'observeWorkerBuildIdPoller' | 'pendingWorkflowUpdateMessages' | 'pollerScalingController' | 'pollerScalingDecision' | 'requireNamespaceByIdAsync' | 'requiredTaskStartTransaction' | 'resetQueuedBadBinaryWorkflowTasks' | 'taskStartTransactionHistoryView' | 'versioningRules' | 'withPollerScalingDecision' | 'workerBuildIdPollOptions' | 'workerCanStartWorkflowSessionTask' | 'workerSessionInfoForPollRequest' | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowTaskContinueAsNewReasons' | 'workflowTaskDispatchRevisionNumberAsync' | 'workflowTaskDispatchVersioningTransitionAsync' | 'workflowTaskHistoryPage' | 'workflowTaskScheduledEvent' | 'workflowTaskTimeoutFromHistory'
>;

/** The worker poll a Workflow Task is started for, as recorded on its WorkflowTaskStarted event. */
export interface WorkflowTaskPoll {
  identity: string;
  deploymentOptions?: Temporal.api.deployment.v1.IWorkerDeploymentOptions | undefined;
  workerVersionCapabilities?: Temporal.api.common.v1.IWorkerVersionCapabilities | undefined;
  /** The task queue named in the poll request. */
  pollerTaskQueue: string;
  requestId: string;
  sessionInfo?: Temporal.api.session.v1.ISessionInfo | undefined;
  workerControlTaskQueue?: string | undefined;
}

/** The fields of RespondWorkflowTaskCompleted that returning the worker its next Workflow Task reads. */
interface CompletedWorkerPollFields {
  identity?: string | null | undefined;
  deploymentOptions?: Temporal.api.deployment.v1.IWorkerDeploymentOptions | null | undefined;
  deployment?: Temporal.api.deployment.v1.IDeployment | null | undefined;
  workerVersionCapabilities?: Temporal.api.common.v1.IWorkerVersionCapabilities | null | undefined;
  pollerGroupId?: string | null | undefined;
}

export class WorkflowTaskDispatch {
  constructor(private readonly host: WorkflowTaskDispatchHost) {}

  async returnWorkflowTaskForCompletedWorker(
    request: CompletedWorkerPollFields,
    record: WorkflowRecord,
    scheduledEventId: number | undefined,
    sessionInfo?: Temporal.api.session.v1.ISessionInfo,
  ): Promise<Record<string, unknown> | undefined> {
    const namespace = await this.host.requireNamespaceByIdAsync(record.namespaceId);
    const key = this.host.key(record);
    const taskQueue = record.taskQueue;
    const identity = String(request.identity || randomUUID());
    const deploymentOptions = workerDeploymentPollOptions(request);
    const versionedDeployment = Number(deploymentOptions?.workerVersioningMode ?? 0) ===
      temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED;
    const workerVersionCapabilities = versionedDeployment
      ? undefined
      : this.host.workerBuildIdPollOptions(request);
    const taskQueueType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const canLease: AsyncTaskEligibility = async (candidate, workflow, transaction) => {
      if (candidate.kind !== 'workflow' || candidate.namespaceId !== key.namespaceId ||
        candidate.workflowId !== key.workflowId || candidate.runId !== key.runId ||
        (scheduledEventId !== undefined && candidate.scheduledEventId !== scheduledEventId) ||
        workflow.status !== 'running') return false;
      const history = transaction
        ? await this.host.taskStartTransactionHistoryView(transaction, workflow)
        : await this.host.asyncStore.listHistory(workflow);
      if (!this.host.workerCanStartWorkflowSessionTask(workflow, history, sessionInfo)) return false;
      return this.host.canWorkerLeaseTaskAsync(
        namespace.id,
        candidate,
        workflow,
        deploymentOptions,
        workerVersionCapabilities,
        taskQueue,
        taskQueueType,
        transaction,
      );
    };
    const lease = scheduledEventId === undefined
      ? await this.host.leaseSpeculativeWorkflowTask(namespace.id, taskQueue, identity, canLease, key)
      : await this.host.asyncStore.leaseTaskAndAppendHistory(
        namespace.id,
        taskQueue,
        'workflow',
        `return-new-workflow-task:${randomUUID()}`,
        60_000,
        (candidate, workflow, eventId, now, transaction) => this.buildWorkflowTaskStartedEventAsync(
          candidate, workflow, eventId, now, transaction, {
            identity: String(request.identity ?? ''),
            deploymentOptions,
            workerVersionCapabilities,
            pollerTaskQueue: taskQueue,
            requestId: randomUUID(),
            sessionInfo,
          }),
        canLease,
        true,
        {
          fairnessEnabled: this.host.workflowTaskCompletionPaginationConfigProvider.fairnessEnabledForTaskQueue(
            namespace.name, taskQueue, taskQueueType),
          fairnessPassDither: this.host.workflowTaskCompletionPaginationConfigProvider
            .fairnessPassDitherForTaskQueue(namespace.name, taskQueue, taskQueueType),
        },
      );
    if (!lease || lease.task.workflowId !== key.workflowId || lease.task.runId !== key.runId) return undefined;
    return this.workflowTaskPollResponse(lease, String(request.pollerGroupId ?? ''));
  }

  async workflowTaskPollResponse(
    leased: { task: LeasedTask; workflow: WorkflowRecord; eventId: number },
    pollerGroupId = '',
  ): Promise<Record<string, unknown>> {
    const stickyExecutionEnabled = leased.task.kind === 'workflow' && leased.workflow.status === 'running' &&
      Boolean(leased.workflow.stickyTaskQueue) && leased.task.taskQueue === leased.workflow.stickyTaskQueue;
    const key = this.host.key(leased.workflow);
    const responseStartedEventId = leased.task.speculative
      ? leased.task.scheduledEventId + 1
      : leased.eventId;
    const canPageHistory = stickyExecutionEnabled || !leased.task.transientHistory?.length;
    const canReadPreviousStartedFromFirstPage = !stickyExecutionEnabled && canPageHistory &&
      responseStartedEventId > 1 && responseStartedEventId - 1 <= this.host.historyPageMaxEvents;
    const previousStartedEventIdFromStore = responseStartedEventId > 1 && !canReadPreviousStartedFromFirstPage
      ? await this.host.asyncStore.getPreviousWorkflowTaskStartedEventId(key, responseStartedEventId)
      : undefined;
    let previousStartedEventId = previousStartedEventIdFromStore ?? 0;
    const historyStartEventId = stickyExecutionEnabled ? previousStartedEventId : 0;
    const eventCanBeInHistoryPage = (eventId: number): boolean => canPageHistory &&
      eventId > historyStartEventId && eventId - historyStartEventId <= this.host.historyPageMaxEvents;
    const scheduledEventCanBeInHistoryPage = eventCanBeInHistoryPage(leased.task.scheduledEventId);
    const startedEventCanBeInHistoryPage = eventCanBeInHistoryPage(leased.eventId);
    const [allHistory, pagedHistory, queriedScheduled, queriedStarted, query, pendingQueries] = await Promise.all([
      canPageHistory ? Promise.resolve(undefined) : this.host.asyncStore.listHistory(leased.task),
      canPageHistory
        ? this.host.workflowTaskHistoryPage(key, historyStartEventId, this.host.historyPageMaxEvents)
        : Promise.resolve(undefined),
      leased.task.scheduledEventId > 0 && !scheduledEventCanBeInHistoryPage
        ? this.host.asyncStore.getHistoryEvent(key, leased.task.scheduledEventId)
        : Promise.resolve(undefined),
      leased.eventId > 0 && !startedEventCanBeInHistoryPage
        ? this.host.asyncStore.getHistoryEvent(key, leased.eventId)
        : Promise.resolve(undefined),
      leased.task.queryId
        ? this.host.asyncStore.getWorkflowQuery(leased.task.queryId)
        : Promise.resolve(undefined),
      leased.task.kind === 'workflow' && !leased.task.speculative
        ? this.host.asyncStore.listPendingWorkflowQueries(key)
        : Promise.resolve([]),
    ]);
    const historyPage = canPageHistory
      ? this.host.boundedHistoryPage(pagedHistory ?? [], 0, this.host.historyPageMaxEvents)
      : allHistory ?? [];
    const storedScheduledFromPage = scheduledEventCanBeInHistoryPage
      ? historyPage.find(data => historyEventId(data) === leased.task.scheduledEventId)
      : undefined;
    const storedStartedFromPage = startedEventCanBeInHistoryPage
      ? historyPage.find(data => historyEventId(data) === leased.eventId)
      : undefined;
    const pageCoversPreviousStartedEvent = canReadPreviousStartedFromFirstPage &&
      ((pagedHistory?.length === 0 && responseStartedEventId <= 1) || Boolean(pagedHistory?.length &&
        historyEventId(pagedHistory[0]!) === 1 &&
        historyEventId(pagedHistory.at(-1)!) >= responseStartedEventId - 1));
    if (canReadPreviousStartedFromFirstPage && pageCoversPreviousStartedEvent) {
      for (let index = (pagedHistory?.length ?? 0) - 1; index >= 0; index -= 1) {
        const eventData = pagedHistory![index]!;
        if (historyEventId(eventData) >= responseStartedEventId) continue;
        const startedEventId = completedWorkflowTaskStartedEventId(eventData);
        if (startedEventId !== undefined) {
          previousStartedEventId = startedEventId;
          break;
        }
      }
    } else if (canReadPreviousStartedFromFirstPage && responseStartedEventId > 1) {
      previousStartedEventId = await this.host.asyncStore.getPreviousWorkflowTaskStartedEventId(
        key, responseStartedEventId,
      );
    }
    const [missingScheduled, missingStarted] = await Promise.all([
      scheduledEventCanBeInHistoryPage && leased.task.scheduledEventId > 0 && !storedScheduledFromPage
        ? this.host.asyncStore.getHistoryEvent(key, leased.task.scheduledEventId)
        : Promise.resolve(undefined),
      startedEventCanBeInHistoryPage && leased.eventId > 0 && !storedStartedFromPage
        ? this.host.asyncStore.getHistoryEvent(key, leased.eventId)
        : Promise.resolve(undefined),
    ]);
    const storedScheduled = queriedScheduled ?? storedScheduledFromPage ?? missingScheduled;
    const storedStarted = queriedStarted ?? storedStartedFromPage ?? missingStarted;
    const historyEvents = historyPage.map(decodeHistoryEvent);
    const nextHistoryOffset = historyPage.length > 0
      ? historyEventId(historyPage[historyPage.length - 1]!)
      : historyStartEventId;
    const hasMoreHistory = canPageHistory && nextHistoryOffset < leased.workflow.nextEventId - 1;
    const transientScheduled = leased.task.transientHistory?.find(data =>
      historyEventId(data) === leased.task.scheduledEventId,
    );
    const transientStarted = leased.task.transientHistory?.find(data =>
      historyEventId(data) === responseStartedEventId,
    );
    const scheduled = storedScheduled ?? transientScheduled;
    const started = storedStarted ?? transientStarted;
    if (!hasMoreHistory && leased.task.transientHistory?.length) {
      const historyIds = new Set(historyEvents.map(event => Number(event.eventId ?? 0)));
      for (const eventData of leased.task.transientHistory) {
        const event = decodeHistoryEvent(eventData);
        if (!historyIds.has(Number(event.eventId ?? 0))) historyEvents.push(event);
      }
    }
    return {
      taskToken: taskTokenBytes(leased.task.taskToken),
      workflowExecution: { workflowId: leased.workflow.workflowId, runId: leased.workflow.runId },
      workflowType: { name: leased.workflow.workflowType },
      previousStartedEventId,
      startedEventId: responseStartedEventId,
      nextEventId: leased.task.speculative ? responseStartedEventId + 1 : leased.workflow.nextEventId,
      attempt: leased.task.attempt,
      backlogCountHint: 0,
      stickyExecutionEnabled,
      history: { events: historyEvents },
      nextPageToken: hasMoreHistory ? encodeHistoryPageToken(key, nextHistoryOffset) : new Uint8Array(),
      workflowExecutionTaskQueue: { name: leased.workflow.taskQueue },
      scheduledTime: scheduled ? decodeHistoryEvent(scheduled).eventTime : timestamp(leased.task.availableAt ?? Date.now()),
      startedTime: started ? decodeHistoryEvent(started).eventTime : timestamp(),
      // As in Temporal, a query-only task carries its query in the legacy `query` field; the
      // `queries` map is for queries attached to a workflow task (answered through queryResults).
      ...(leased.task.kind === 'workflow-query' ? {
        query: query?.state === 'pending' ? temporal.api.query.v1.WorkflowQuery.decode(query.queryData) : undefined,
        queries: {},
      } : {
        queries: Object.fromEntries(pendingQueries.map(pendingQuery => [
          pendingQuery.queryId,
          temporal.api.query.v1.WorkflowQuery.decode(pendingQuery.queryData),
        ])),
      }),
      messages: leased.task.kind === 'workflow'
        ? this.host.pendingWorkflowUpdateMessages(
          key, allHistory ?? historyPage, leased.task.taskToken, responseStartedEventId - 1, canPageHistory,
        )
        : [],
      pollerGroupId,
      pollerGroupInfos: [],
    };
  }


  async buildWorkflowTaskStartedEventAsync(
    task: LeasedTask,
    workflow: WorkflowRecord,
    eventId: number,
    now: number,
    transaction: AsyncTaskStartTransactionContext,
    poll: WorkflowTaskPoll,
  ): Promise<{
    eventData: Uint8Array;
    transientHistoryEvents?: Uint8Array[];
    startedEventId?: number;
    tasks: NewTask[];
    versioningRevisionNumber?: number;
    versioningTransition?: WorkflowVersioningTransitionUpdate;
  }> {
    const {
      identity, deploymentOptions, workerVersionCapabilities, pollerTaskQueue, requestId, sessionInfo,
      workerControlTaskQueue = '',
    } = poll;
    if ((task.kind === 'workflow' && workflow.status !== 'running') ||
      (task.kind === 'workflow-query' && workflow.status === 'paused')) {
      throw new RpcError(status.FAILED_PRECONDITION,
        workflow.status === 'paused' ? 'Workflow execution is paused' : 'Workflow execution is closed');
    }
    if (sessionInfo?.exclusiveWorker && workflow.stickyTaskQueue &&
      workflow.stickyTaskQueue !== sessionInfo.workerQueue) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'workflow is already bound to another worker queue');
    }
    const workflowKey = this.host.key(workflow);
    const history = await this.host.taskStartTransactionHistoryView(transaction, workflow);
    if (!this.host.workerCanStartWorkflowSessionTask(workflow, history, sessionInfo)) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'session activities are waiting for a session worker to bind the workflow');
    }
    const namespaceName = (await transaction.getNamespaceById(workflow.namespaceId))?.name ?? workflow.namespaceId;
    const transientStart = task.kind === 'workflow' && task.attempt > 1 && (
      workflow.transientWorkflowTask?.scheduledEventId === task.scheduledEventId ||
      task.scheduledEventId === workflow.nextEventId
    );
    const startedEventId = transientStart ? task.scheduledEventId + 1 : eventId;
    const continueAsNewReasons = this.host.workflowTaskContinueAsNewReasons(
      workflowKey, workflow, startedEventId, history, namespaceName,
    );
    const workerBuildId = String(workerVersionCapabilities?.buildId ?? '');
    const workerVersion = workerBuildId ? {
      buildId: this.host.versioningRules.workerBuildId(workerBuildId, 'workerVersionCapabilities.buildId'),
      useVersioning: Boolean(workerVersionCapabilities?.useVersioning),
    } : undefined;
    const startedEventData = historyEvent(startedEventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
      'workflowTaskStartedEventAttributes', {
        scheduledEventId: task.scheduledEventId,
        identity,
        requestId,
        ...(transientStart ? { attempt: task.attempt } : {}),
        ...(sessionInfo && task.kind === 'workflow' ? { sessionInfo } : {}),
        ...(workerControlTaskQueue ? { workerControlTaskQueue } : {}),
        ...(workerVersion ? { workerVersion } : {}),
        historySizeBytes: workflow.historySizeBytes ?? 0,
        ...(continueAsNewReasons.length ? {
          suggestContinueAsNew: true,
          suggestContinueAsNewReasons: continueAsNewReasons,
        } : {}),
      }, now);
    const transientHistoryEvents = transientStart ? [
      await this.host.workflowTaskScheduledEvent(
        task.scheduledEventId, workflow, task.attempt, this.host.workflowTaskTimeoutFromHistory(history), now,
      ),
      startedEventData,
    ] : undefined;
    const isScheduledEvent = (data: Uint8Array): boolean => historyEventId(data) === task.scheduledEventId &&
      historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED;
    const indexedEvent = history[task.scheduledEventId - 1];
    const scheduledEvent = transientHistoryEvents?.[0] ?? (task.scheduledEventId > 0
      ? indexedEvent && isScheduledEvent(indexedEvent) ? indexedEvent : history.find(isScheduledEvent)
      : undefined);
    const scheduledTimeout = scheduledEvent
      ? eventAttributes(scheduledEvent, 'workflowTaskScheduledEventAttributes')?.startToCloseTimeout
      : undefined;
    const timeoutMs = Math.ceil(durationMilliseconds(scheduledTimeout ?? this.host.workflowTaskTimeoutFromHistory(history)));
    const versioningRevisionNumber = task.kind === 'workflow'
      ? await this.host.workflowTaskDispatchRevisionNumberAsync(
        workflow.namespaceId, workflow, deploymentOptions, pollerTaskQueue, transaction,
      )
      : undefined;
    const versioningTransition = task.kind === 'workflow'
      ? await this.host.workflowTaskDispatchVersioningTransitionAsync(
        workflow.namespaceId, workflow, deploymentOptions, transaction,
      )
      : undefined;
    return {
      eventData: transientStart ? new Uint8Array() : startedEventData,
      ...(transientHistoryEvents ? { transientHistoryEvents, startedEventId } : {}),
      tasks: timeoutMs > 0 ? [{
        ...workflowKey,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: task.scheduledEventId,
        triggerEventId: startedEventId,
        triggerAttempt: task.attempt,
        timeoutType: 'workflow-task',
        availableAt: now + timeoutMs,
        attempt: Math.max(0, task.attempt - 1),
      }] : [],
      ...(versioningRevisionNumber === undefined ? {} : { versioningRevisionNumber }),
      ...(versioningTransition ? { versioningTransition } : {}),
    };
  }

  async pollWorkflowTaskQueue(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollWorkflowTaskQueueRequest> & ForwardedPollFields,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    this.host.assertWorkerVersioningWorkflowApisEnabled(namespace.name, this.host.workerBuildIdPollOptions(request));
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const sessionInfo = this.host.workerSessionInfoForPollRequest(request);
    const sessionNormalQueue = sessionInfo?.exclusiveWorker
      ? String(request.taskQueue?.normalName ?? '')
      : '';
    const pollStartedAt = monotonicNow();
    if (this.host.matchingClient) {
      try {
        const response = await this.host.matchingClient.pollWorkflowTaskQueue(namespace.id, request, cancelled, onCancelled);
        return this.mapWorkflowTaskSearchAttributeAliases(response, namespace.customSearchAttributeAliases);
      } catch (error) {
        throw this.matchingServiceError(error);
      }
    }
    const identity = request.identity || randomUUID();
    const cancellationIdentity = String(request.matchingPollerId || identity);
    const pollCancelled = this.workerPollCancellation(namespace.id, taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, cancellationIdentity, cancelled,
      String(request.workerInstanceKey ?? ''));
    const deploymentOptions = workerDeploymentPollOptions(request);
    const buildIdCapabilities = this.host.workerBuildIdPollOptions(request);
    await this.host.observeTaskQueuePoller(namespace.id, taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, identity, request);
    const canLease: AsyncTaskEligibility = async (task, workflow, transaction) => {
      if ((task.kind === 'workflow' && workflow.status !== 'running') ||
        (task.kind === 'workflow-query' && workflow.status === 'paused')) return false;
      const store = transaction ?? this.host.asyncStore;
      if (task.kind === 'workflow' && !this.host.workerCanStartWorkflowSessionTask(workflow, transaction
        ? await this.host.taskStartTransactionHistoryView(transaction, workflow)
        : await this.host.asyncStore.listHistory(workflow), sessionInfo)) return false;
      if (task.kind === 'workflow-query') {
        const query = task.queryId ? await store.getWorkflowQuery(task.queryId) : undefined;
        if (!query || query.state !== 'pending' || query.expiresAt <= Date.now()) {
          if (query?.state === 'pending') await store.expireWorkflowQuery(query.queryId);
          return false;
        }
        if (workflow.status === 'running' && historyState(await store.listHistory(task)) !== 'none') return false;
      }
      return this.host.canWorkerLeaseTaskAsync(
        namespace.id, task, workflow, deploymentOptions, buildIdCapabilities, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
        transaction,
      );
    };
    await this.host.deployments.observeWorkerDeploymentPoller(namespace.id, deploymentOptions,
      taskQueue, temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, identity, String(request.workerInstanceKey ?? ''));
    await this.host.observeWorkerBuildIdPoller(namespace.id, buildIdCapabilities,
      taskQueue, temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, identity, String(request.workerInstanceKey ?? ''));
    await this.host.clearStaleStickyWorkflowTasksAsync(namespace.id, taskQueue);
    await this.host.resetQueuedBadBinaryWorkflowTasks(namespace,
      sessionNormalQueue ? [taskQueue, sessionNormalQueue] : [taskQueue]);
    const leased = await this.waitForTask(namespace.id, taskQueue, ['workflow', 'workflow-query'], identity, pollCancelled,
      (task, workflow, eventId, now, transaction) => this.buildWorkflowTaskStartedEventAsync(
        task, workflow, eventId, now, transaction, {
          identity,
          deploymentOptions,
          workerVersionCapabilities: buildIdCapabilities,
          pollerTaskQueue: taskQueue,
          requestId: randomUUID(),
          sessionInfo,
        }),
      undefined, canLease, sessionNormalQueue ? [sessionNormalQueue] : []);
    if (!leased) {
      await this.host.pollerScalingDecision(namespace.id, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, request, pollStartedAt, ['workflow', 'workflow-query']);
      return {};
    }

    if (this.host.historyClient && (leased.task.kind === 'workflow' || leased.task.kind === 'workflow-query')) {
      const requestId = randomUUID();
      let response: Temporal.api.workflowservice.v1.IPollWorkflowTaskQueueResponse;
      try {
        response = await this.host.historyClient.recordWorkflowTaskStarted({
          namespaceId: namespace.id,
          workflowExecution: { workflowId: leased.task.workflowId, runId: leased.task.runId },
          scheduledEventId: leased.task.scheduledEventId,
          requestId,
          pollRequest: request,
          taskToken: Buffer.from(leased.task.taskToken, 'base64url'),
          taskId: leased.task.id,
          attempt: leased.task.attempt,
          leaseUntil: leased.task.leaseUntil,
          taskRevision: leased.task.matchingTaskRevision,
        });
      } catch (error) {
        await this.host.matchingTaskQueue?.releaseTask(leased.task.id, leased.task.taskToken);
        throw this.historyServiceError(error);
      }
      return this.host.withPollerScalingDecision(
        this.mapWorkflowTaskSearchAttributeAliases(
          toWorkflowTaskQueuePollResponseFromHistory(response, leased.task, request),
          namespace.customSearchAttributeAliases,
        ),
        await this.host.pollerScalingDecision(namespace.id, taskQueue,
          temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, request, pollStartedAt,
          ['workflow', 'workflow-query'], true),
      );
    }

    return this.host.withPollerScalingDecision(
      this.mapWorkflowTaskSearchAttributeAliases(
        await this.workflowTaskPollResponse(leased, String(request.pollerGroupId ?? '')),
        namespace.customSearchAttributeAliases,
      ),
      await this.host.pollerScalingDecision(namespace.id, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, request, pollStartedAt,
        ['workflow', 'workflow-query'], true),
    );
  }

  private mapWorkflowTaskSearchAttributeAliases(
    response: Record<string, unknown>,
    aliases: Record<string, string> | undefined,
  ): Record<string, unknown> {
    const history = response.history;
    if (!history || typeof history !== 'object' || !('events' in history) || !Array.isArray(history.events) ||
      !Object.keys(aliases ?? {}).length) return response;
    return {
      ...response,
      history: {
        ...history,
        events: history.events.map((event: Record<string, unknown>) =>
          remapHistoryEventSearchAttributes(event, aliases, 'to-alias')),
      },
    };
  }

  async pollNexusTaskQueue(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollNexusTaskQueueRequest> & ForwardedPollFields,
    cancelled: () => boolean,
    onCancelled?: OnRpcCancelled,
  ): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    this.host.assertWorkerVersioningWorkflowApisEnabled(namespace.name, this.host.workerBuildIdPollOptions(request));
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const pollStartedAt = monotonicNow();
    if (this.host.matchingClient) {
      try {
        return await this.host.matchingClient.pollNexusTaskQueue(namespace.id, request, cancelled, onCancelled);
      } catch (error) {
        throw this.matchingServiceError(error);
      }
    }
    const identity = String(request.identity || randomUUID());
    const cancellationIdentity = String(request.matchingPollerId || identity);
    const pollCancelled = this.workerPollCancellation(namespace.id, taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS, cancellationIdentity, cancelled,
      String(request.workerInstanceKey ?? ''));
    await this.host.observeTaskQueuePoller(namespace.id, taskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS, identity, request);
    const leased = await this.waitForTask(namespace.id, taskQueue,
      ['nexus', 'nexus-cancel', 'nexus-handler-callback'], identity, pollCancelled,
      () => new Uint8Array());
    if (!leased) {
      await this.host.pollerScalingDecision(namespace.id, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS, request, pollStartedAt,
        ['nexus', 'nexus-cancel', 'nexus-handler-callback']);
      return {};
    }

    const task = leased.task;
    if (this.host.historyClient) {
      try {
        const response = await this.host.historyClient.recordNexusTaskStarted({
          namespaceId: namespace.id,
          workflowExecution: { workflowId: task.workflowId, runId: task.runId },
          scheduledEventId: task.scheduledEventId,
          requestId: randomUUID(),
          pollRequest: request,
          taskToken: Buffer.from(task.taskToken, 'base64url'),
          taskId: task.id,
          taskKind: task.kind,
          attempt: task.attempt,
          leaseUntil: task.leaseUntil,
          taskRevision: task.matchingTaskRevision,
        });
        return this.host.withPollerScalingDecision(response, await this.host.pollerScalingDecision(namespace.id, taskQueue,
          temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS, request, pollStartedAt,
          ['nexus', 'nexus-cancel', 'nexus-handler-callback'], true));
      } catch (error) {
        await this.host.matchingTaskQueue?.releaseTask(task.id, task.taskToken);
        throw this.historyServiceError(error);
      }
    }
    return this.host.withPollerScalingDecision(
      await this.host.nexus.nexusTaskPollResponse(task, request),
      await this.host.pollerScalingDecision(namespace.id, taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS, request, pollStartedAt,
        ['nexus', 'nexus-cancel', 'nexus-handler-callback'], true),
    );
  }

  async waitForTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'] | NewTask['kind'][],
    owner: string,
    cancelled: () => boolean,
    buildStartedEvent: Parameters<NativeAsyncEventStore['leaseTaskAndAppendHistory']>[5],
    leaseMs: Parameters<NativeAsyncEventStore['leaseTaskAndAppendHistory']>[4] = 60_000,
    canLease?: AsyncTaskEligibility,
    alternateTaskQueues: string[] = [],
  ) {
    const namespace = await this.host.requireNamespaceByIdAsync(namespaceId);
    return this.host.matchingService.pollTask({
      namespaceId,
      taskQueue,
      ...(alternateTaskQueues.length ? { alternateTaskQueues } : {}),
      kind,
      owner,
      cancelled,
      queueConfigForTaskQueue: (candidateTaskQueue, taskKind) => ({
        fairnessEnabled: this.host.workflowTaskCompletionPaginationConfigProvider.fairnessEnabledForTaskQueue(
          namespace.name, candidateTaskQueue, matchingTaskQueueTypeForKind(taskKind)),
        fairnessPassDither: this.host.workflowTaskCompletionPaginationConfigProvider
          .fairnessPassDitherForTaskQueue(namespace.name, candidateTaskQueue, matchingTaskQueueTypeForKind(taskKind)),
      }),
      buildStartedEvent,
      leaseMs,
      ...(canLease ? { canLease } : {}),
      appendStartedEvent: !this.host.historyClient,
      leaseSpeculativeWorkflowTask: eligibility =>
        this.host.leaseSpeculativeWorkflowTask(namespaceId, taskQueue, owner, eligibility),
    });
  }

  workerPollCancellation(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    transportCancelled: () => boolean,
    workerInstanceKey = '',
  ): () => boolean {
    return this.host.matchingService.workerPollCancellation(
      namespaceId, taskQueue, taskQueueType, identity, transportCancelled, workerInstanceKey,
    );
  }

  async cancelWorkerPolls(
    namespaceId: string,
    request: ApiRequest<Temporal.api.workflowservice.v1.IShutdownWorkerRequest>,
  ): Promise<void> {
    const taskQueues = [...new Set([String(request.taskQueue ?? ''), String(request.stickyTaskQueue ?? '')].filter(Boolean))];
    const workerInstanceKey = String(request.workerInstanceKey || request.workerHeartbeat?.workerInstanceKey || '');
    this.host.pollerScalingController.forgetWorker(namespaceId, workerInstanceKey);
    const allTaskQueueTypes = [
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS,
    ];
    const requestedTypes = Array.isArray(request.taskQueueTypes) ? request.taskQueueTypes.map(Number) : [];
    const taskQueueTypes = requestedTypes.length && !requestedTypes.includes(temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_UNSPECIFIED)
      ? [...new Set(requestedTypes)] : allTaskQueueTypes;
    const identity = String(request.identity || request.workerHeartbeat?.workerIdentity || '');
    if (this.host.matchingClient) {
      await this.host.matchingClient.cancelWorkerPolls(namespaceId, taskQueues, taskQueueTypes, identity, workerInstanceKey);
    }
    else this.host.matchingService.cancelWorkerPolls(namespaceId, taskQueues, taskQueueTypes, identity, workerInstanceKey);
    await Promise.all(taskQueues.flatMap(taskQueue => taskQueueTypes.map(taskQueueType =>
      this.host.asyncStore.deleteTaskQueuePollers(namespaceId, taskQueue, taskQueueType, workerInstanceKey, identity),
    )));
  }

  matchingServiceError(error: unknown): RpcError {
    if (error instanceof RpcError) return error;
    const grpcError = error as { code?: unknown; details?: unknown; message?: unknown } | null;
    const code = Number(grpcError?.code);
    if (Number.isSafeInteger(code) && code > 0) {
      return new RpcError(code, String(grpcError?.details ?? grpcError?.message ?? 'Matching service request failed'));
    }
    return new RpcError(status.UNAVAILABLE, 'Matching service is unavailable');
  }

  historyServiceError(error: unknown): RpcError {
    if (error instanceof RpcError) return error;
    const grpcError = error as { code?: unknown; details?: unknown; message?: unknown } | null;
    const code = Number(grpcError?.code);
    if (Number.isSafeInteger(code) && code > 0) {
      return new RpcError(code, String(grpcError?.details ?? grpcError?.message ?? 'History service request failed'));
    }
    return new RpcError(status.UNAVAILABLE, 'History service is unavailable');
  }
}
