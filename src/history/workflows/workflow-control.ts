/**
 * Workflow control RPCs: signal, request-cancel, pause, unpause, reset, terminate, delete and force-delete, and
 * UpdateWorkflowExecutionOptions.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * Reset and force-delete clear the service's in-memory per-workflow state (Update states,
 * speculative tasks, query waiters).
 *
 * Ordering: each change re-reads the run and commits with its expected next event ID.
 */
import type { google, temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import { BufferedWorkflowSignalIndex } from '../buffered-workflow-signal-index.js';
import type { NamespaceRecord, NewTask, WorkflowKey, WorkflowRecord } from '../../domain.js';
import type { TaskInvalidation } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
} from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import type { Long } from '../../transport/proto-types.js';
import { historyEventType, isOpenWorkflow, required, timestampMilliseconds } from '../workflow-service-helpers.js';
import { workflowUpdateEntriesForWorkflow } from '../workflow-update-state.js';
import { validateTimeSkippingConfig, workflowTimeSkippingState } from '../time-skipping/time-skipping-service.js';
import {
  type ExternalWorkflowRequestSource,
  PendingActivityState,
  RetryState,
  effectiveWorkflowRunTimeout,
  activityScheduledAt,
  forceCloseEvents,
  validateTaskPriority,
  validateWorkflowPayloadSize,
  workflowPriorityFromHistory,
  workflowRunTimeoutDeadline,
  workflowClosingError,
  workflowSignalLimitExceededError,
  workflowStartDelayTask,
  workflowTaskTimeoutForRun,
} from './workflow-service-support.js';
import type { ExecutionLookupRequest } from './execution-lookup.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkflowControl uses; see WorkflowServiceHost. */
export type WorkflowControlHost = Pick<WorkflowServiceHost,
  | 'activityRetryDelay' | 'activitySessionWorkerQueue' | 'asyncStore' | 'businessIdReuseLimiter'
  | 'callbacks' | 'childCloseTasks' | 'getNamespaceAsync' | 'inheritedSessionWorkerLossTimeout' | 'key'
  | 'latestActivityStart' | 'nextWorkflowTask' | 'nexus' | 'parentCloseTasks' | 'pendingActivities'
  | 'pendingChildStartTasks' | 'queryWaiters' | 'reactivateWorkerDeploymentVersionAsync'
  | 'releaseSpeculativeWorkflowTask' | 'requireNamespaceByIdAsync' | 'resolveExecutionAsync'
  | 'speculativeWorkflowTaskLeases' | 'speculativeWorkflowTasks' | 'timeSkipping' | 'validateRequestLinks'
  | 'validateWorkerDeploymentVersionOverrideAsync' | 'workflowCloseActivityWorkerCommandTasks'
  | 'workflowExecutionKey' | 'workflowOptionsWithCurrentPinnedVersionAsync'
  | 'workflowSessionInfoAtHistoryPoint' | 'workflowControlHistoryState' | 'workflowSignalLink'
  | 'workflowTaskCompletionPagination' | 'workflowWrites'
  | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowTaskScheduledEvent' | 'workflowUpdateKey'
  | 'workflowUpdates' | 'workflowVersioningState'
>;

/** The Nexus operation events a reset reapplies, by attributes field. */
type NexusReplayAttributeName =
  | 'nexusOperationStartedEventAttributes' | 'nexusOperationCompletedEventAttributes'
  | 'nexusOperationFailedEventAttributes' | 'nexusOperationCanceledEventAttributes'
  | 'nexusOperationTimedOutEventAttributes' | 'nexusOperationCancelRequestCompletedEventAttributes'
  | 'nexusOperationCancelRequestFailedEventAttributes';

/** The fields reset reads from a reapplied Nexus operation event; not every event carries all of them. */
interface NexusReplayAttributes {
  scheduledEventId?: Long | null;
  requestId?: string | null;
  requestedEventId?: Long | null;
}

/** The child workflow events a reset reapplies, by attributes field. */
type ChildReplayAttributeName =
  | 'startChildWorkflowExecutionFailedEventAttributes' | 'childWorkflowExecutionStartedEventAttributes'
  | 'childWorkflowExecutionCompletedEventAttributes' | 'childWorkflowExecutionFailedEventAttributes'
  | 'childWorkflowExecutionCanceledEventAttributes' | 'childWorkflowExecutionTimedOutEventAttributes'
  | 'childWorkflowExecutionTerminatedEventAttributes';

/** temporal.server.api.adminservice.v1.DeleteWorkflowExecutionRequest, as force-delete reads it. */
export interface ForceDeleteWorkflowExecutionRequest {
  namespace?: string | null | undefined;
  execution?: Temporal.api.common.v1.IWorkflowExecution | null | undefined;
}

/** WorkflowExecutionOptions with completionCallbacks, a field src/temporal-proto.ts adds at runtime. */
type WorkflowExecutionOptions = Temporal.api.workflow.v1.IWorkflowExecutionOptions & {
  completionCallbacks?: Temporal.api.common.v1.ICallback[] | null;
};

export class WorkflowControl {
  private bufferedSignals: BufferedWorkflowSignalIndex | undefined;

  constructor(private readonly host: WorkflowControlHost) {}

  private async hasPauseRequest(key: WorkflowKey, requestId: string, unpause: boolean): Promise<boolean> {
    if (!requestId) return false;
    const requestType = unpause ? 'workflow-unpause' : 'workflow-pause';
    if (await this.host.asyncStore.hasActivityExecutionRequest(key, requestType, requestId)) return true;
    const eventType = unpause ? EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED : EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED;
    return (await this.host.asyncStore.listBufferedWorkflowEvents(key)).some(data => {
      if (historyEventType(data) !== eventType) return false;
      const event = decodeHistoryEvent(data);
      return (unpause ? event.workflowExecutionUnpausedEventAttributes : event.workflowExecutionPausedEventAttributes)?.requestId === requestId;
    });
  }

  async signalWorkflowExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.ISignalWorkflowExecutionRequest> & ExecutionLookupRequest & {
      bypassWorkflowStartDelay?: boolean;
    },
    external?: ExternalWorkflowRequestSource,
  ): Promise<unknown> {
    const namespaceName = required(request.namespace, 'namespace');
    required(request.workflowExecution?.workflowId, 'workflowExecution.workflowId');
    const signalName = required(request.signalName, 'signalName');
    this.host.validateRequestLinks(request, namespaceName);
    const signalNamespace = await this.host.getNamespaceAsync(namespaceName);
    const executionLimits = this.host.workflowTaskCompletionPaginationConfigProvider
      .workflowExecutionLimitsForNamespace(signalNamespace.name);
    validateWorkflowPayloadSize(request.input, executionLimits.blobSizeLimitWarnBytes,
      executionLimits.blobSizeLimitErrorBytes);

    const { namespace, record: resolvedRecord } = await this.host.resolveExecutionAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    const link = requestId
      ? this.host.workflowSignalLink(namespace.name, resolvedRecord.workflowId, resolvedRecord.runId, requestId)
      : undefined;
    // One cycle at a time per workflow in this process; see WorkflowWriteSerializer.
    return this.host.workflowWrites.run(key, async () => {
      for (let attempt = 0; attempt < 32; attempt++) {
        const record = await this.host.asyncStore.getWorkflow(key);
        if (!record) throw new RpcError(status.NOT_FOUND,
          `Workflow execution ${key.workflowId} was not found`);
        const historyState = await this.host.workflowControlHistoryState(key, requestId);
        if (historyState.hasSignalRequestId) return link ? { link } : {};
        const limit = executionLimits.maximumSignalsPerExecution;
        const open = isOpenWorkflow(record.status);
        const buffered = requestId || (open && limit > 0)
          ? await (this.bufferedSignals ??= new BufferedWorkflowSignalIndex(this.host.asyncStore)).lookup(key, requestId)
          : undefined;
        if (buffered?.found) return link ? { link } : {};
        // As in Temporal (consts.ErrWorkflowCompleted).
        if (!open) throw new RpcError(status.NOT_FOUND, 'workflow execution already completed');
        if (limit > 0 && historyState.signalCount + (buffered?.count ?? 0) >= limit) {
          throw workflowSignalLimitExceededError();
        }
        if (historyState.workflowCloseAttempted && historyState.workflowTaskState === 'started') {
          throw workflowClosingError();
        }
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, 'workflowExecutionSignaledEventAttributes', {
          signalName,
          input: request.input,
          identity: request.identity ?? '',
          header: request.header,
          requestId,
          ...(external ? { externalWorkflowExecution: external.externalWorkflowExecution } : {}),
        }, Date.now(), { links: request.links });
        const startDelayPending = historyState.startDelayDeadline !== undefined;
        const tasks = this.host.nextWorkflowTask(
          record,
          historyState,
          record,
          record.nextEventId + 1,
          request.bypassWorkflowStartDelay ?? false,
        );
        const events = tasks.length
          ? [event, await this.host.workflowTaskScheduledEvent(record.nextEventId + 1, record, 1, historyState.workflowTaskTimeout)]
          : [event];
        const result = await this.host.asyncStore.appendSignalHistory(
          key,
          record.nextEventId,
          events,
          tasks,
          undefined,
          requestId ? { requestType: 'workflow-signal', requestId } : undefined,
          undefined,
          startDelayPending && tasks.length > 0 ? { replaceWorkflowStartDelayTask: true } : undefined,
        );
        if (result !== 'retry') return link ? { link } : {};
      }
      throw new RpcError(status.ABORTED, 'Workflow changed while the signal was being recorded');
    });
  }

  async requestCancelWorkflowExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IRequestCancelWorkflowExecutionRequest> & ExecutionLookupRequest,
    external?: ExternalWorkflowRequestSource,
  ): Promise<unknown> {
    const { namespace, record: resolvedRecord } = await this.host.resolveExecutionAsync(request);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    // One cycle at a time per workflow in this process; see WorkflowWriteSerializer.
    return this.host.workflowWrites.run(key, async () => {
      for (let attempt = 0; attempt < 32; attempt++) {
        const record = await this.host.asyncStore.getWorkflow(key);
        if (!record) throw new RpcError(status.NOT_FOUND,
          `Workflow execution ${key.workflowId} was not found`);
        const historyState = await this.host.workflowControlHistoryState(key, requestId);
        if (request.firstExecutionRunId &&
          request.firstExecutionRunId !== (historyState.firstExecutionRunId ?? record.runId)) {
          throw new RpcError(status.FAILED_PRECONDITION,
            'Workflow execution does not belong to firstExecutionRunId');
        }
        if (requestId && await this.host.asyncStore.hasActivityExecutionRequest(key, 'workflow-cancel', requestId)) return {};
        this.host.validateRequestLinks(request, namespace.name);
        if (!isOpenWorkflow(record.status)) {
          if (!external) return {};
          const history = await this.host.asyncStore.listHistory(key);
          const delivered = history.some(data => {
            if (historyEventType(data) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) return false;
            const attrs = eventAttributes(data, 'workflowExecutionCancelRequestedEventAttributes');
            return attrs?.externalWorkflowExecution?.workflowId === external.externalWorkflowExecution?.workflowId &&
              attrs?.externalWorkflowExecution?.runId === external.externalWorkflowExecution?.runId &&
              Number(attrs?.externalInitiatedEventId ?? 0) === Number(external.externalInitiatedEventId ?? 0);
          });
          if (delivered) return {};
          throw new RpcError(status.FAILED_PRECONDITION, 'workflow execution already completed');
        }
        // As in Temporal, cancellation is requested once per run; later requests are no-ops.
        if (historyState.hasCancelRequested || (await this.host.asyncStore.listBufferedWorkflowEvents(key)).some(data =>
          historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)) {
          if (requestId) await this.host.asyncStore.recordActivityExecutionRequest(key, 'workflow-cancel', requestId);
          return {};
        }
        const event = historyEvent(record.nextEventId,
          EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
          'workflowExecutionCancelRequestedEventAttributes', {
            cause: String(request.reason ?? ''),
            identity: request.identity ?? '',
            ...(external ? {
              externalWorkflowExecution: external.externalWorkflowExecution,
              externalInitiatedEventId: external.externalInitiatedEventId ?? 0,
            } : {}),
          }, Date.now(), { links: request.links });
        const tasks = this.host.nextWorkflowTask(record, historyState, record);
        const events = tasks.length
          ? [event, await this.host.workflowTaskScheduledEvent(record.nextEventId + 1, record, 1, historyState.workflowTaskTimeout)]
          : [event];
        const result = await this.host.asyncStore.appendSignalHistory(
          key,
          record.nextEventId,
          events,
          tasks,
          undefined,
          { requestType: 'workflow-cancel-once', requestId: 'requested' },
        );
        if (result === 'retry') continue;
        return {};
      }
      throw new RpcError(status.ABORTED, 'Workflow changed while the cancellation was being recorded');
    });
  }

  async pauseWorkflowExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IPauseWorkflowExecutionRequest>): Promise<unknown> {
    const namespaceName = String(request.namespace ?? '');
    const requestId = String(request.requestId ?? '');
    const pauseEnabled = this.host.workflowTaskCompletionPaginationConfigProvider.workflowPauseEnabledForNamespace(namespaceName);
    const disabledError = () => new RpcError(status.UNIMPLEMENTED,
      `workflow pause is not enabled for namespace: ${namespaceName}`);
    if (!pauseEnabled) {
      if (requestId) {
        try {
          const namespace = await this.host.getNamespaceAsync(request.namespace);
          const workflowId = required(request.workflowId, 'workflowId');
          const runId = String(request.runId ?? '');
          const record = runId
            ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
            : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
          if (record) {
            const key = this.host.key(record);
            if ((await this.host.workflowControlHistoryState(key, requestId)).hasPauseRequestId ||
              await this.hasPauseRequest(key, requestId, false)) return {};
          }
        } catch (error) {
          if (!(error instanceof RpcError) ||
            (error.code !== status.INVALID_ARGUMENT && error.code !== status.NOT_FOUND)) throw error;
        }
      }
      throw disabledError();
    }
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const workflowId = required(request.workflowId, 'workflowId');
    const runId = String(request.runId ?? '');
    const resolvedRecord = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (!resolvedRecord) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId} was not found`);
    const key = this.host.key(resolvedRecord);
    return this.host.workflowWrites.run(key, async () => {
      for (let attempt = 0; attempt < 32; attempt += 1) {
        const record = await this.host.asyncStore.getWorkflow(key);
        if (!record) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId} was not found`);
        const historyState = await this.host.workflowControlHistoryState(key, requestId);
        if (historyState.hasPauseRequestId || await this.hasPauseRequest(key, requestId, false)) return {};
        if (record.status === 'paused') {
          throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is already paused');
        }
        if (record.status !== 'running') throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is closed');
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
          'workflowExecutionPausedEventAttributes', {
            identity: request.identity ?? '',
            reason: request.reason ?? '',
            requestId,
          });
        const result = await this.host.asyncStore.appendSignalHistory(key, record.nextEventId, [event], [], 'paused',
          requestId ? { requestType: 'workflow-pause', requestId } : undefined);
        if (result === 'retry') continue;
        return {};
      }
      throw new RpcError(status.ABORTED, 'Workflow changed while it was being paused');
    });
  }

  async unpauseWorkflowExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IUnpauseWorkflowExecutionRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const workflowId = required(request.workflowId, 'workflowId');
    const runId = String(request.runId ?? '');
    const resolvedRecord = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (!resolvedRecord) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId} was not found`);
    const key = this.host.key(resolvedRecord);
    const requestId = String(request.requestId ?? '');
    return this.host.workflowWrites.run(key, async () => {
      for (let attempt = 0; attempt < 32; attempt += 1) {
        const record = await this.host.asyncStore.getWorkflow(key);
        if (!record) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId} was not found`);
        const historyState = await this.host.workflowControlHistoryState(key, requestId);
        if (historyState.hasUnpauseRequestId || await this.hasPauseRequest(key, requestId, true)) return {};
        if (record.status !== 'paused') {
          const message = record.status === 'running'
            ? 'Workflow execution is not paused' : 'Workflow execution is closed';
          throw new RpcError(status.FAILED_PRECONDITION, message);
        }
        const events = [historyEvent(record.nextEventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
          'workflowExecutionUnpausedEventAttributes', {
            identity: request.identity ?? '',
            reason: request.reason ?? '',
            requestId,
          })];
        const tasks: NewTask[] = [];
        let replaceWorkflowStartDelayTask = false;
        if (!record.transientWorkflowTask && historyState.workflowTaskState === 'none') {
          const startDelayDeadline = historyState.startDelayDeadline;
          if (startDelayDeadline !== undefined) {
            const wallClockTime = Date.now();
            const timeSkippingState = await this.host.asyncStore.getTestServiceTimeSkippingState(wallClockTime);
            const serverTime = timeSkippingState?.enabled
              ? Math.max(wallClockTime, timeSkippingState.currentTime)
              : wallClockTime;
            tasks.push(workflowStartDelayTask(key,
              serverTime >= startDelayDeadline ? wallClockTime : startDelayDeadline));
            replaceWorkflowStartDelayTask = true;
          } else {
            const scheduledEventId = record.nextEventId + events.length;
            events.push(await this.host.workflowTaskScheduledEvent(scheduledEventId, record, 1, historyState.workflowTaskTimeout));
            tasks.push({ ...key, kind: 'workflow', taskQueue: record.taskQueue, scheduledEventId });
          }
        }
        const result = await this.host.asyncStore.appendSignalHistory(
          key, record.nextEventId, events, tasks, 'running',
          requestId ? { requestType: 'workflow-unpause', requestId } : undefined, undefined,
          replaceWorkflowStartDelayTask ? { replaceWorkflowStartDelayTask: true } : undefined,
        );
        if (result === 'retry') continue;
        return {};
      }
      throw new RpcError(status.ABORTED, 'Workflow changed while it was being unpaused');
    });
  }

  async resetWorkflowExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IResetWorkflowExecutionRequest>,
    autoResetOptions?: { expectedCurrentRunId: string; invalidateCurrentTask: TaskInvalidation },
  ): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    if (!request.workflowExecution) throw new RpcError(status.INVALID_ARGUMENT, 'workflowExecution is required');
    const workflowId = required(request.workflowExecution.workflowId, 'workflowExecution.workflowId');
    // A signal buffered while this builds the new run would be in neither run (see WorkflowWriteSerializer).
    return this.host.workflowWrites.run({ namespaceId: namespace.id, workflowId }, () =>
      this.resetResolvedWorkflowExecution(namespace, workflowId, request, autoResetOptions));
  }

  private async resetResolvedWorkflowExecution(
    namespace: NamespaceRecord,
    workflowId: string,
    request: ApiRequest<Temporal.api.workflowservice.v1.IResetWorkflowExecutionRequest>,
    autoResetOptions?: { expectedCurrentRunId: string; invalidateCurrentTask: TaskInvalidation },
  ): Promise<unknown> {
    const baseRunId = String(request.workflowExecution?.runId ?? '');
    const resetRequestId = String(request.requestId ?? '');
    const storageRequestId = resetRequestId ? `reset:${resetRequestId}` : randomUUID();
    const previousResetRun = async () => resetRequestId
      ? await this.host.asyncStore.getWorkflowByStartRequest(namespace.id, workflowId, storageRequestId)
      : undefined;
    if (resetRequestId) {
      const previous = await previousResetRun();
      if (previous) return { runId: previous.runId };
    }

    const base = baseRunId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId: baseRunId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (!base) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId} was not found`);
    const baseKey = this.host.key(base);
    const baseHistory = await this.host.asyncStore.listHistory(baseKey);
    const finishEventId = Number(request.workflowTaskFinishEventId ?? 0);
    if (!Number.isSafeInteger(finishEventId) || finishEventId <= 1 || finishEventId >= base.nextEventId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'workflowTaskFinishEventId must identify an event after the workflow start');
    }
    const finishEvent = baseHistory.find(data => historyEventId(data) === finishEventId);
    if (!finishEvent) throw new RpcError(status.INVALID_ARGUMENT, `Workflow event ${finishEventId} was not found`);
    const finishType = historyEventType(finishEvent);
    const resettableTypes = new Set([
      EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
      EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
    ]);
    if (!resettableTypes.has(finishType)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'workflowTaskFinishEventId must identify a workflow task event');
    }
    const reapplyType = temporal.api.enums.v1.ResetReapplyType;
    const resetReapplyType = Number(request.resetReapplyType ?? reapplyType.RESET_REAPPLY_TYPE_UNSPECIFIED);
    if (![reapplyType.RESET_REAPPLY_TYPE_UNSPECIFIED, reapplyType.RESET_REAPPLY_TYPE_SIGNAL,
      reapplyType.RESET_REAPPLY_TYPE_NONE, reapplyType.RESET_REAPPLY_TYPE_ALL_ELIGIBLE].includes(resetReapplyType)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Unknown resetReapplyType ${resetReapplyType}`);
    }
    const excludeType = temporal.api.enums.v1.ResetReapplyExcludeType;
    const supportedExclusions = new Set(Object.values(excludeType).filter(value => typeof value === 'number') as number[]);
    const resetReapplyExcludeTypes = (request.resetReapplyExcludeTypes ?? []).map(Number);
    if (resetReapplyExcludeTypes.some((value: number) => !supportedExclusions.has(value))) {
      throw new RpcError(status.INVALID_ARGUMENT, 'resetReapplyExcludeTypes contains an unknown value');
    }
    if ((request.postResetOperations ?? []).some(operation =>
      Boolean(operation.signalWorkflow) === Boolean(operation.updateWorkflowOptions))) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Each post-reset operation must specify one supported operation');
    }

    const current = await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    if (autoResetOptions && (current?.runId !== autoResetOptions.expectedCurrentRunId || current.status !== 'running')) {
      throw new RpcError(status.ABORTED, 'Workflow changed while it was being auto-reset');
    }
    const currentKey = current ? this.host.key(current) : undefined;
    const currentHistory = currentKey ? await this.host.asyncStore.listHistory(currentKey) : [];
    const currentCloseEvents = current && currentKey && isOpenWorkflow(current.status)
      ? forceCloseEvents(currentHistory, await this.host.asyncStore.listBufferedWorkflowEvents(currentKey), current.nextEventId)
      : [];
    const resetReapplicationEventTypes = new Set([
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
      EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
    ]);
    // Reapplying covers the events buffered in the current run, which are written when the reset closes that run.
    const reapplicationHistory = [...baseHistory, ...(base.runId === current?.runId ? currentCloseEvents : [])]
      .filter(data => historyEventId(data) >= finishEventId && resetReapplicationEventTypes.has(historyEventType(data)));
    const visitedRunIds = new Set([base.runId]);
    let continuedRunId = this.workflowContinuationRunId(baseHistory);
    while (continuedRunId && !visitedRunIds.has(continuedRunId)) {
      visitedRunIds.add(continuedRunId);
      const continuedRun = current?.runId === continuedRunId
        ? current
        : await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId: continuedRunId });
      if (!continuedRun) break;
      const continuedHistory = current?.runId === continuedRunId
        ? [...currentHistory, ...currentCloseEvents]
        : await this.host.asyncStore.listHistory(this.host.key(continuedRun));
      reapplicationHistory.push(...continuedHistory.filter(data =>
        resetReapplicationEventTypes.has(historyEventType(data)),
      ));
      continuedRunId = this.workflowContinuationRunId(continuedHistory);
    }
    const resetRunId = randomUUID();
    const resetStartedAt = Date.now();
    const events = baseHistory.filter(data => historyEventId(data) < finishEventId);
    const startEvent = events.find(data => historyEventId(data) === 1);
    if (!startEvent) throw new RpcError(status.FAILED_PRECONDITION, 'Workflow history has no start event');
    const sessionInfo = this.host.workflowSessionInfoAtHistoryPoint([...events, finishEvent]);
    const started = eventAttributes(startEvent, 'workflowExecutionStartedEventAttributes');
    const workflowType = required(started?.workflowType?.name ?? base.workflowType, 'workflowType.name');
    const taskQueue = required(started?.taskQueue?.name ?? base.taskQueue, 'taskQueue.name');
    const resetKey = { namespaceId: namespace.id, workflowId, runId: resetRunId };
    let nextEventId = finishEventId;
    let startedEventId: number;
    let scheduledForFailedTask: number;
    if (finishType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      const attrs = eventAttributes(finishEvent, 'workflowTaskStartedEventAttributes');
      scheduledForFailedTask = Number(attrs?.scheduledEventId ?? 0);
      startedEventId = nextEventId;
      events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
        scheduledEventId: scheduledForFailedTask,
        identity: 'history-service',
        requestId: randomUUID(),
        ...(sessionInfo?.workerQueue ? { sessionInfo } : {}),
      }));
    } else {
      const attributeName = finishType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ? 'workflowTaskCompletedEventAttributes'
        : finishType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT ? 'workflowTaskTimedOutEventAttributes'
          : 'workflowTaskFailedEventAttributes';
      const attrs = eventAttributes(finishEvent, attributeName);
      scheduledForFailedTask = Number(attrs?.scheduledEventId ?? 0);
      startedEventId = Number(attrs?.startedEventId ?? 0);
    }
    // As in Temporal (failure.NewResetWorkflowFailure): the reason is the message of a ResetWorkflowFailure.
    const resetFailure = { message: String(request.reason ?? ''), resetWorkflowFailureInfo: {} };
    events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED, 'workflowTaskFailedEventAttributes', {
      scheduledEventId: scheduledForFailedTask,
      startedEventId,
      cause: temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW,
      failure: resetFailure,
      identity: 'history-service',
      baseRunId: base.runId,
      newRunId: resetRunId,
    }));

    const additionalTasks: NewTask[] = [];
    const resetBindingStartedEvent = [...events].reverse().find(data =>
      historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED);
    const resetSessionLossTimeout = this.host.inheritedSessionWorkerLossTimeout(
      resetKey, sessionInfo, resetStartedAt,
      resetBindingStartedEvent ? historyEventId(resetBindingStartedEvent) : 0,
    );
    if (resetSessionLossTimeout) additionalTasks.push(resetSessionLossTimeout);
    for (const activity of this.host.pendingActivities(events)) {
      const scheduledId = Number(activity.scheduledEventId ?? 0);
      const activityEvent = events.find(data => historyEventId(data) === scheduledId);
      const attrs = activityEvent ? eventAttributes(activityEvent, 'activityTaskScheduledEventAttributes') : undefined;
      if (!activityEvent || !attrs) continue;
      if (activity.state === PendingActivityState.PENDING_ACTIVITY_STATE_STARTED) {
        const lastStartedEventId = Number(activity.lastStartedEventId ?? 0);
        const startedEvent = this.host.latestActivityStart(events, scheduledId);
        const startedAttrs = startedEvent ? eventAttributes(startedEvent, 'activityTaskStartedEventAttributes') : undefined;
        events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED, 'activityTaskFailedEventAttributes', {
          failure: resetFailure,
          scheduledEventId: scheduledId,
          startedEventId: lastStartedEventId,
          identity: startedAttrs?.identity ?? 'history-service',
          retryState: RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE,
        }));
        continue;
      }
      const attempt = Math.max(1, Number(activity.attempt ?? 1));
      const previousAttempt = attempt - 1;
      const latestRetry = [...events].reverse().find(data => {
        const type = historyEventType(data);
        return (type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED || type === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
          Number(eventAttributes(data, type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
            ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes')?.scheduledEventId ?? 0) === scheduledId &&
          Number(eventAttributes(data, type === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
            ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes')?.retryState ?? 0) === RetryState.RETRY_STATE_IN_PROGRESS;
      });
      const retryAvailableAt = latestRetry
        ? Math.max(resetStartedAt, timestampMilliseconds(decodeHistoryEvent(latestRetry).eventTime) + this.host.activityRetryDelay(
          attrs.retryPolicy,
          previousAttempt,
          eventAttributes(latestRetry, historyEventType(latestRetry) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
            ? 'activityTaskFailedEventAttributes' : 'activityTaskTimedOutEventAttributes')?.failure,
        ))
        : resetStartedAt;
      const activityTaskQueue = attrs.sessionOptions?.workflowSession
        ? String(sessionInfo?.workerQueue ?? this.host.activitySessionWorkerQueue(events, attrs) ?? attrs.taskQueue?.name ?? taskQueue)
        : String(attrs.taskQueue?.name ?? taskQueue);
      additionalTasks.push({
        ...resetKey,
        kind: 'activity',
        taskQueue: activityTaskQueue,
        scheduledEventId: scheduledId,
        availableAt: retryAvailableAt,
        attempt: previousAttempt,
      });
      for (const [timeoutField, timeoutType] of [
        ['scheduleToCloseTimeout', 'activity-schedule-to-close'],
      ] as const) {
        const timeoutMs = durationMilliseconds(attrs[timeoutField]);
        if (timeoutMs > 0) additionalTasks.push({
          ...resetKey,
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: scheduledId,
          triggerEventId: scheduledId,
          timeoutType,
          availableAt: activityScheduledAt(events, activityEvent) + timeoutMs,
        });
      }
      const scheduleToStartMs = durationMilliseconds(attrs.scheduleToStartTimeout);
      if (scheduleToStartMs > 0) additionalTasks.push({
        ...resetKey,
        kind: 'timeout',
        taskQueue: '',
        scheduledEventId: scheduledId,
        triggerEventId: scheduledId,
        timeoutType: 'activity-schedule-to-start',
        availableAt: retryAvailableAt + scheduleToStartMs,
        attempt: 0, triggerAttempt: 0,
      });
    }

    const timerStarts = new Map<number, { timerId: string; availableAt: number }>();
    for (const data of events) {
      const event = decodeHistoryEvent(data);
      if (event.eventType === EventType.EVENT_TYPE_TIMER_STARTED) {
        const attrs = eventAttributes(data, 'timerStartedEventAttributes');
        timerStarts.set(Number(event.eventId), {
          timerId: String(attrs?.timerId ?? ''),
          availableAt: timestampMilliseconds(event.eventTime) + durationMilliseconds(attrs?.startToFireTimeout),
        });
      } else if (event.eventType === EventType.EVENT_TYPE_TIMER_FIRED || event.eventType === EventType.EVENT_TYPE_TIMER_CANCELED) {
        const attrs = eventAttributes(data, event.eventType === EventType.EVENT_TYPE_TIMER_FIRED ? 'timerFiredEventAttributes' : 'timerCanceledEventAttributes');
        timerStarts.delete(Number(attrs?.startedEventId ?? 0));
      }
    }
    for (const [startedId, timer] of timerStarts) additionalTasks.push({
      ...resetKey,
      kind: 'timer',
      taskQueue: '',
      scheduledEventId: startedId,
      availableAt: timer.availableAt,
    });

    const reapplySignals = (resetReapplyType === reapplyType.RESET_REAPPLY_TYPE_UNSPECIFIED ||
      resetReapplyType === reapplyType.RESET_REAPPLY_TYPE_SIGNAL || resetReapplyType === reapplyType.RESET_REAPPLY_TYPE_ALL_ELIGIBLE) &&
      !resetReapplyExcludeTypes.includes(excludeType.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL);
    const reapplyUpdates = (resetReapplyType === reapplyType.RESET_REAPPLY_TYPE_UNSPECIFIED ||
      resetReapplyType === reapplyType.RESET_REAPPLY_TYPE_ALL_ELIGIBLE) &&
      !resetReapplyExcludeTypes.includes(excludeType.RESET_REAPPLY_EXCLUDE_TYPE_UPDATE);
    const reapplyNexusOperations = !resetReapplyExcludeTypes.includes(excludeType.RESET_REAPPLY_EXCLUDE_TYPE_NEXUS);
    const nexusReplayAttributeNames = new Map<number, NexusReplayAttributeName>([
      [EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED, 'nexusOperationStartedEventAttributes'],
      [EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, 'nexusOperationCompletedEventAttributes'],
      [EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED, 'nexusOperationFailedEventAttributes'],
      [EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED, 'nexusOperationCanceledEventAttributes'],
      [EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, 'nexusOperationTimedOutEventAttributes'],
      [EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED, 'nexusOperationCancelRequestCompletedEventAttributes'],
      [EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED, 'nexusOperationCancelRequestFailedEventAttributes'],
    ]);
    const nexusTerminalTypes = new Set([
      EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
    ]);
    const childReplayAttributeNames = new Map<number, ChildReplayAttributeName>([
      [EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED, 'startChildWorkflowExecutionFailedEventAttributes'],
      [EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED, 'childWorkflowExecutionStartedEventAttributes'],
      [EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED, 'childWorkflowExecutionCompletedEventAttributes'],
      [EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED, 'childWorkflowExecutionFailedEventAttributes'],
      [EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED, 'childWorkflowExecutionCanceledEventAttributes'],
      [EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT, 'childWorkflowExecutionTimedOutEventAttributes'],
      [EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED, 'childWorkflowExecutionTerminatedEventAttributes'],
    ]);
    const childTerminalTypes = new Set([
      EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
      EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
    ]);
    let childReplayState: {
      initiatedEventIds: Set<number>;
      startedEventIdsByInitiatedId: Map<number, number>;
      closedInitiatedEventIds: Set<number>;
    } | undefined;
    const getChildReplayState = () => {
      if (childReplayState) return childReplayState;
      childReplayState = {
        initiatedEventIds: new Set(),
        startedEventIdsByInitiatedId: new Map(),
        closedInitiatedEventIds: new Set(),
      };
      for (const candidate of events) {
        const type = historyEventType(candidate);
        if (type === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) {
          childReplayState.initiatedEventIds.add(historyEventId(candidate));
        } else if (type === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) {
          const attrs = eventAttributes(candidate, 'childWorkflowExecutionStartedEventAttributes');
          const initiatedEventId = Number(attrs?.initiatedEventId ?? 0);
          if (!childReplayState.startedEventIdsByInitiatedId.has(initiatedEventId)) {
            childReplayState.startedEventIdsByInitiatedId.set(initiatedEventId, historyEventId(candidate));
          }
        } else if (childTerminalTypes.has(type)) {
          const attributeName = childReplayAttributeNames.get(type)!;
          const attrs = eventAttributes(candidate, attributeName);
          childReplayState.closedInitiatedEventIds.add(Number(attrs?.initiatedEventId ?? 0));
        }
      }
      return childReplayState;
    };
    let nexusReplayState: {
      scheduledByEventId: Map<number, { requestId: string | null | undefined }>;
      startedByScheduledEventId: Map<number, boolean>;
      closedScheduledEventIds: Set<number>;
      cancelRequestEventIdsByScheduledEventId: Map<number, number>;
      cancelOutcomeRequestedEventIdsByScheduledEventId: Map<number, Set<number>>;
    } | undefined;
    const getNexusReplayState = () => {
      if (nexusReplayState) return nexusReplayState;
      nexusReplayState = {
        scheduledByEventId: new Map(),
        startedByScheduledEventId: new Map(),
        closedScheduledEventIds: new Set(),
        cancelRequestEventIdsByScheduledEventId: new Map(),
        cancelOutcomeRequestedEventIdsByScheduledEventId: new Map(),
      };
      for (const candidate of events) {
        const type = historyEventType(candidate);
        if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED) {
          const attrs = eventAttributes(candidate, 'nexusOperationScheduledEventAttributes');
          if (attrs) nexusReplayState.scheduledByEventId.set(historyEventId(candidate), { requestId: attrs.requestId });
        } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED) {
          const attrs = eventAttributes(candidate, 'nexusOperationStartedEventAttributes');
          const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
          if (scheduledEventId > 0 && !nexusReplayState.startedByScheduledEventId.has(scheduledEventId)) {
            nexusReplayState.startedByScheduledEventId.set(scheduledEventId, true);
          }
        } else if (nexusTerminalTypes.has(type)) {
          const attributeName = nexusReplayAttributeNames.get(type)!;
          const attrs = eventAttributes(candidate, attributeName) as unknown as NexusReplayAttributes | null | undefined;
          const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
          if (scheduledEventId > 0) nexusReplayState.closedScheduledEventIds.add(scheduledEventId);
        } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED) {
          const attrs = eventAttributes(candidate, 'nexusOperationCancelRequestedEventAttributes');
          const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
          if (scheduledEventId > 0 && !nexusReplayState.cancelRequestEventIdsByScheduledEventId.has(scheduledEventId)) {
            nexusReplayState.cancelRequestEventIdsByScheduledEventId.set(scheduledEventId, historyEventId(candidate));
          }
        } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED ||
          type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED) {
          const attributeName = nexusReplayAttributeNames.get(type)!;
          const attrs = eventAttributes(candidate, attributeName) as unknown as NexusReplayAttributes | null | undefined;
          const scheduledEventId = Number(attrs?.scheduledEventId ?? 0);
          const requestedEventId = Number(attrs?.requestedEventId ?? 0);
          if (scheduledEventId > 0) {
            let outcomes = nexusReplayState.cancelOutcomeRequestedEventIdsByScheduledEventId.get(scheduledEventId);
            if (!outcomes) {
              outcomes = new Set();
              nexusReplayState.cancelOutcomeRequestedEventIdsByScheduledEventId.set(scheduledEventId, outcomes);
            }
            outcomes.add(requestedEventId);
          }
        }
      }
      return nexusReplayState;
    };
    const seenSignals = new Set<string>();
    const seenUpdateIds = new Set<string>();
    const attachedCallbackRequestIds = new Set<string>();
    for (const data of events) {
      if (historyEventType(data) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) continue;
      const requestId = String(eventAttributes(data, 'workflowExecutionOptionsUpdatedEventAttributes')?.attachedRequestId ?? '');
      if (requestId) attachedCallbackRequestIds.add(requestId);
    }
    for (const data of reapplicationHistory) {
      const sourceEvent = decodeHistoryEvent(data);
      if (sourceEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED && reapplySignals) {
        const attrs = sourceEvent.workflowExecutionSignaledEventAttributes;
        const requestId = String(attrs?.requestId ?? '');
        if (requestId && seenSignals.has(requestId)) continue;
        if (requestId) seenSignals.add(requestId);
        events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
          'workflowExecutionSignaledEventAttributes', {
            signalName: attrs?.signalName ?? '',
            input: attrs?.input,
            identity: attrs?.identity ?? '',
            requestId: requestId || randomUUID(),
            header: attrs?.header,
          }, resetStartedAt, { userMetadata: sourceEvent.userMetadata, links: sourceEvent.links }));
      } else if ((sourceEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED ||
        sourceEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) && reapplyUpdates) {
        const admitted = sourceEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED;
        const accepted = sourceEvent.workflowExecutionUpdateAcceptedEventAttributes;
        const updateRequest = admitted
          ? sourceEvent.workflowExecutionUpdateAdmittedEventAttributes?.request
          : accepted?.acceptedRequest;
        if (!updateRequest) continue;
        const updateId = String(admitted ? updateRequest.meta?.updateId
          : accepted?.protocolInstanceId ?? updateRequest.meta?.updateId ?? '');
        if (!updateId || seenUpdateIds.has(updateId)) continue;
        seenUpdateIds.add(updateId);
        const replayRequest = { ...updateRequest, meta: { ...updateRequest.meta, updateId } };
        events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
          'workflowExecutionUpdateAdmittedEventAttributes', {
            request: replayRequest,
            origin: temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY,
          }, resetStartedAt, { userMetadata: sourceEvent.userMetadata, links: sourceEvent.links }));
      } else if (childReplayAttributeNames.has(sourceEvent.eventType)) {
        const attributeName = childReplayAttributeNames.get(sourceEvent.eventType)!;
        const attrs = sourceEvent[attributeName] as unknown as (Record<string, unknown> & { initiatedEventId?: Long | null }) | null | undefined;
        if (!attrs) continue;
        const initiatedEventId = Number(attrs.initiatedEventId ?? 0);
        const childState = getChildReplayState();
        const initiated = initiatedEventId > 0 && childState.initiatedEventIds.has(initiatedEventId);
        if (!initiated) continue;
        const existingStartedEventId = childState.startedEventIdsByInitiatedId.get(initiatedEventId);
        const existingClose = childState.closedInitiatedEventIds.has(initiatedEventId);
        if (sourceEvent.eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED) {
          if (existingStartedEventId !== undefined || existingClose) continue;
        } else if (sourceEvent.eventType === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED) {
          if (existingStartedEventId !== undefined || existingClose) continue;
        } else if (existingClose) {
          continue;
        }
        const replayAttributes: Record<string, unknown> = { ...attrs };
        if (childTerminalTypes.has(sourceEvent.eventType) && sourceEvent.eventType !== EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED) {
          if (existingStartedEventId !== undefined) replayAttributes.startedEventId = existingStartedEventId;
        }
        const replayEventId = nextEventId++;
        events.push(historyEvent(replayEventId, sourceEvent.eventType, attributeName, replayAttributes, resetStartedAt,
          { userMetadata: sourceEvent.userMetadata, links: sourceEvent.links }));
        if (sourceEvent.eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED && existingStartedEventId === undefined) {
          childState.startedEventIdsByInitiatedId.set(initiatedEventId, replayEventId);
        }
        if (childTerminalTypes.has(sourceEvent.eventType)) childState.closedInitiatedEventIds.add(initiatedEventId);
      } else if (reapplyNexusOperations && nexusReplayAttributeNames.has(sourceEvent.eventType)) {
        const attributeName = nexusReplayAttributeNames.get(sourceEvent.eventType)!;
        const attrs = sourceEvent[attributeName] as unknown as NexusReplayAttributes | null | undefined;
        if (!attrs) continue;
        const scheduledEventId = Number(attrs.scheduledEventId ?? 0);
        const nexusState = getNexusReplayState();
        const scheduled = scheduledEventId > 0 ? nexusState.scheduledByEventId.get(scheduledEventId) : undefined;
        if (!scheduled) continue;
        const requestId = String(attrs.requestId ?? '');
        if (requestId && String(scheduled.requestId ?? '') !== requestId) continue;

        if (sourceEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED) {
          if (nexusState.startedByScheduledEventId.get(scheduledEventId) ||
            nexusState.closedScheduledEventIds.has(scheduledEventId)) continue;
        } else if (nexusTerminalTypes.has(sourceEvent.eventType)) {
          if (nexusState.closedScheduledEventIds.has(scheduledEventId)) continue;
        } else {
          const cancelRequestEventId = nexusState.cancelRequestEventIdsByScheduledEventId.get(scheduledEventId);
          const requestedEventId = Number(attrs.requestedEventId ?? 0);
          if (!cancelRequestEventId || requestedEventId && requestedEventId !== cancelRequestEventId ||
            nexusState.cancelOutcomeRequestedEventIdsByScheduledEventId.get(scheduledEventId)?.has(cancelRequestEventId)) continue;
        }

        events.push(historyEvent(nextEventId++, sourceEvent.eventType, attributeName, { ...attrs }, resetStartedAt,
          { userMetadata: sourceEvent.userMetadata, links: sourceEvent.links }));
        if (sourceEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED) {
          if (!nexusState.startedByScheduledEventId.has(scheduledEventId)) {
            nexusState.startedByScheduledEventId.set(scheduledEventId, true);
          }
        } else if (nexusTerminalTypes.has(sourceEvent.eventType)) {
          nexusState.closedScheduledEventIds.add(scheduledEventId);
        } else {
          let outcomes = nexusState.cancelOutcomeRequestedEventIdsByScheduledEventId.get(scheduledEventId);
          if (!outcomes) {
            outcomes = new Set();
            nexusState.cancelOutcomeRequestedEventIdsByScheduledEventId.set(scheduledEventId, outcomes);
          }
          outcomes.add(Number(attrs.requestedEventId ?? 0));
        }
      } else if (sourceEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) {
        const attrs = sourceEvent.workflowExecutionOptionsUpdatedEventAttributes;
        if (!attrs) continue;
        const replayAttributes: ApiRequest<Temporal.api.history.v1.IWorkflowExecutionOptionsUpdatedEventAttributes> = {
          ...attrs,
        };
        const attachedRequestId = String(replayAttributes.attachedRequestId ?? '');
        const attachedCallbacks = Array.isArray(replayAttributes.attachedCompletionCallbacks)
          ? replayAttributes.attachedCompletionCallbacks : [];
        const duplicateCallbackRequest = Boolean(attachedRequestId && attachedCallbacks.length &&
          attachedCallbackRequestIds.has(attachedRequestId));
        if (attachedRequestId) attachedCallbackRequestIds.add(attachedRequestId);
        if (duplicateCallbackRequest) {
          delete replayAttributes.attachedCompletionCallbacks;
          delete replayAttributes.attachedRequestId;
          const hasOtherUpdate = replayAttributes.versioningOverride != null || replayAttributes.unsetVersioningOverride === true ||
            replayAttributes.priority != null || replayAttributes.timeSkippingConfigUpdated === true ||
            (Array.isArray(replayAttributes.workflowUpdateOptions) && replayAttributes.workflowUpdateOptions.length > 0);
          if (!hasOtherUpdate) continue;
        }
        events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
          'workflowExecutionOptionsUpdatedEventAttributes', replayAttributes, resetStartedAt,
          { userMetadata: sourceEvent.userMetadata, links: sourceEvent.links }));
      }
    }
    additionalTasks.push(...this.host.pendingChildStartTasks(events, resetKey));
    additionalTasks.push(...await this.host.nexus.pendingNexusOperationTasks(resetKey, events, resetStartedAt));
    for (const operation of request.postResetOperations ?? []) {
      if (operation.signalWorkflow) {
        const signal = operation.signalWorkflow;
        events.push(historyEvent(nextEventId++, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, 'workflowExecutionSignaledEventAttributes', {
          signalName: required(signal.signalName, 'postResetOperations.signalWorkflow.signalName'),
          input: signal.input,
          identity: request.identity ?? '',
          requestId: randomUUID(),
          header: signal.header,
          links: signal.links,
        }, resetStartedAt));
      } else {
        // The validation above leaves exactly one operation set, so this one is updateWorkflowOptions.
        const update = operation.updateWorkflowOptions;
        events.push(this.workflowOptionsUpdatedEvent(
          nextEventId++, update?.workflowExecutionOptions ?? {}, update?.updateMask ?? {},
          request.identity ?? '', namespace.name, resetStartedAt,
        ));
      }
    }

    const resetVersioningOverride = this.host.workflowVersioningState(events).versioningOverride;
    const resetReactivationCandidate = await this.host.validateWorkerDeploymentVersionOverrideAsync(
      namespace.id,
      taskQueue,
      resetVersioningOverride,
    );

    const workflowTaskScheduledEventId = nextEventId;
    const resetRecord: WorkflowRecord = {
      ...resetKey,
      workflowType,
      taskQueue,
      stickyTaskQueue: String(sessionInfo?.workerQueue ?? ''),
      stickyScheduleToStartTimeoutMs: 0,
      status: 'running',
      nextEventId: workflowTaskScheduledEventId + 1,
      startTime: resetStartedAt,
      closeTime: null,
    };
    const workflowRunTimeout = effectiveWorkflowRunTimeout(
      started?.workflowRunTimeout,
      started?.workflowExecutionTimeout,
    );
    const resetWorkflowTaskTimeout = workflowTaskTimeoutForRun(started?.workflowTaskTimeout, workflowRunTimeout);
    events.push(await this.host.workflowTaskScheduledEvent(workflowTaskScheduledEventId, resetRecord, 1, resetWorkflowTaskTimeout));
    additionalTasks.push({ ...resetKey, kind: 'workflow',
      taskQueue: String(sessionInfo?.workerQueue ?? taskQueue), scheduledEventId: workflowTaskScheduledEventId });

    let executionExpiration = timestampMilliseconds(started?.workflowExecutionExpirationTime);
    if (executionExpiration === 0) {
      const firstRunId = String(started?.firstExecutionRunId ?? base.runId);
      const firstRun = await this.host.asyncStore.getWorkflow({ ...baseKey, runId: firstRunId });
      const executionTimeoutMs = durationMilliseconds(started?.workflowExecutionTimeout);
      if (executionTimeoutMs > 0) executionExpiration = (firstRun?.startTime ?? base.startTime) + executionTimeoutMs;
    }
    const runTimeoutDeadline = workflowRunTimeoutDeadline(resetStartedAt, workflowRunTimeout, 0, executionExpiration);
    if (runTimeoutDeadline !== undefined) additionalTasks.push({
      ...resetKey,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 1,
      timeoutType: 'workflow-run',
      availableAt: runTimeoutDeadline,
    });
    if (executionExpiration > 0) additionalTasks.push({
      ...resetKey,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 1,
      timeoutType: 'workflow-execution',
      availableAt: executionExpiration,
    });

    const currentEvents = current && isOpenWorkflow(current.status) ? [...currentCloseEvents, historyEvent(
      current.nextEventId + currentCloseEvents.length,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 'workflowExecutionTerminatedEventAttributes', {
        reason: request.reason ?? 'Workflow reset',
        identity: request.identity ?? 'history-service',
      })] : [];
    const currentCloseTasks = current && isOpenWorkflow(current.status)
      ? await this.host.workflowCloseActivityWorkerCommandTasks(current)
      : [];
    const businessIdReuseReservation = this.host.businessIdReuseLimiter?.reserve(
      namespace.id, namespace.name, workflowId, 'workflow',
    );
    try {
      let created: boolean;
      try {
        created = await this.host.asyncStore.resetWorkflowExecution(currentKey, currentEvents, {
          ...resetKey,
          requestId: storageRequestId,
          workflowType,
          taskQueue,
          startFailoverVersion: base.startFailoverVersion ?? null,
          newEventVersionStartId: finishEventId,
          stickyTaskQueue: String(sessionInfo?.workerQueue ?? ''),
          ...(sessionInfo?.workerQueue ? { startTaskQueue: String(sessionInfo.workerQueue) } : {}),
          startedAt: resetStartedAt,
          events,
          taskScheduledEventId: workflowTaskScheduledEventId,
          additionalTasks: additionalTasks.filter(task => task.kind !== 'workflow'),
        }, autoResetOptions?.invalidateCurrentTask, currentCloseTasks);
      } catch (error) {
        const previous = await previousResetRun().catch(() => undefined);
        if (previous) return { runId: previous.runId };
        throw error;
      }
      if (!created) {
        const previous = await previousResetRun();
        if (previous) return { runId: previous.runId };
        throw new RpcError(status.ABORTED, 'Workflow changed while it was being reset');
      }
      businessIdReuseReservation?.commit();
    } finally {
      businessIdReuseReservation?.release();
    }
    await this.host.reactivateWorkerDeploymentVersionAsync(resetReactivationCandidate);
    const updateExecutionKeys = new Map<string, typeof baseKey>();
    updateExecutionKeys.set(this.host.workflowExecutionKey(baseKey), baseKey);
    if (currentKey) updateExecutionKeys.set(this.host.workflowExecutionKey(currentKey), currentKey);
    for (const updateKey of updateExecutionKeys.values()) {
      for (const [storageKey] of workflowUpdateEntriesForWorkflow(this.host.workflowUpdates, updateKey)) {
        this.host.workflowUpdates.delete(storageKey);
      }
    }
    if (currentKey) this.host.speculativeWorkflowTasks.delete(this.host.workflowExecutionKey(currentKey));
    this.host.speculativeWorkflowTasks.delete(this.host.workflowExecutionKey(baseKey));
    return { runId: resetRunId };
  }

  private workflowContinuationRunId(history: Uint8Array[]): string {
    const terminalEvent = history.at(-1);
    if (!terminalEvent || historyEventType(terminalEvent) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW) {
      return '';
    }
    return String(eventAttributes(terminalEvent, 'workflowExecutionContinuedAsNewEventAttributes')?.newExecutionRunId ?? '');
  }

  async terminateWorkflowExecution(request: ApiRequest<Temporal.api.workflowservice.v1.ITerminateWorkflowExecutionRequest>): Promise<unknown> {
    const { record: target } = await this.host.resolveExecutionAsync(request);
    // One cycle at a time per workflow in this process (see WorkflowWriteSerializer); the run is resolved again inside
    // so it reflects the writes that finished while this request waited.
    return this.host.workflowWrites.run(target, () => this.terminateResolvedWorkflowExecution(request));
  }

  private async terminateResolvedWorkflowExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.ITerminateWorkflowExecutionRequest>,
  ): Promise<unknown> {
    const { namespace, record } = await this.host.resolveExecutionAsync(request);
    this.host.validateRequestLinks(request, namespace.name);
    // As in Temporal (terminateworkflow.Invoke): a closed run is consts.ErrWorkflowCompleted, and a
    // firstExecutionRunId that names another chain is consts.ErrWorkflowExecutionNotFound.
    if (!isOpenWorkflow(record.status)) throw new RpcError(status.NOT_FOUND, 'workflow execution already completed');
    const history = await this.host.asyncStore.listHistory(this.host.key(record));
    const firstExecutionRunId = String(request.firstExecutionRunId ?? '');
    if (firstExecutionRunId) {
      const startedEvent = history.find(data => historyEventId(data) === 1);
      const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
      if (firstExecutionRunId !== String(started?.firstExecutionRunId || record.runId)) {
        throw new RpcError(status.NOT_FOUND, 'workflow execution not found');
      }
    }
    const events = forceCloseEvents(
      history, await this.host.asyncStore.listBufferedWorkflowEvents(this.host.key(record)), record.nextEventId,
    );
    events.push(historyEvent(record.nextEventId + events.length, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 'workflowExecutionTerminatedEventAttributes', {
      reason: request.reason ?? '',
      details: request.details,
      identity: request.identity ?? '',
    }, Date.now(), { links: request.links }));
    const tasks = [
      ...await this.host.workflowCloseActivityWorkerCommandTasks(record, history),
      ...this.host.childCloseTasks(record, history),
      ...this.host.parentCloseTasks(record, history.concat(events)),
    ];
    await this.host.asyncStore.appendHistory(this.host.key(record), events, tasks, 'terminated');
    const key = this.host.key(record);
    const pendingQueries = await this.host.asyncStore.listPendingWorkflowQueries(key);
    const completedTask = pendingQueries.length
      ? await this.host.asyncStore.getPreviousWorkflowTaskStartedEventId(key, record.nextEventId) : 0;
    for (const query of pendingQueries) {
      if (completedTask) {
        await this.host.asyncStore.enqueueWorkflowQuery(
          key, record.taskQueue, query.queryId, query.queryData, query.expiresAt, true, undefined, true,
        );
        continue;
      }
      await this.host.asyncStore.expireWorkflowQuery(query.queryId);
      const waiter = this.host.queryWaiters.get(query.queryId);
      if (!waiter) continue;
      waiter.timeout.clear();
      this.host.queryWaiters.delete(query.queryId);
      waiter.reject(new RpcError(status.FAILED_PRECONDITION, 'Workflow execution closed before WorkflowTaskStarted event'));
    }
    this.host.workflowTaskCompletionPagination.clearWorkflow(record.namespaceId, record.workflowId, record.runId);
    return {};
  }

  async forceDeleteWorkflowExecution(request: ForceDeleteWorkflowExecutionRequest): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const workflowId = required(request.execution?.workflowId, 'execution.workflowId');
    const runId = typeof request.execution?.runId === 'string' ? request.execution.runId : '';
    const live = runId
      ? await this.host.asyncStore.getWorkflow({ namespaceId: namespace.id, workflowId, runId })
      : await this.host.asyncStore.getCurrentWorkflow(namespace.id, workflowId);
    const archived = live ? undefined : runId
      ? await this.host.asyncStore.getArchivedWorkflow({ namespaceId: namespace.id, workflowId, runId }, false)
      : (await this.host.asyncStore.listArchivedWorkflows(namespace.id, { workflowId }, 1, 0))[0];
    const record = live ?? archived?.workflow;
    if (!record) throw new RpcError(status.NOT_FOUND, `Workflow execution ${workflowId}/${runId} was not found`);
    const key = this.host.key(record);
    const pendingQueries = await this.host.asyncStore.listPendingWorkflowQueries(key);
    for (const query of pendingQueries) {
      await this.host.asyncStore.expireWorkflowQuery(query.queryId);
      const waiter = this.host.queryWaiters.get(query.queryId);
      if (waiter) {
        waiter.timeout.clear();
        this.host.queryWaiters.delete(query.queryId);
        waiter.reject(new RpcError(status.NOT_FOUND, 'Workflow execution was deleted'));
      }
    }
    if (!await this.host.asyncStore.forceDeleteWorkflow(key)) {
      throw new RpcError(status.NOT_FOUND, 'Workflow execution was already deleted');
    }
    const executionKey = this.host.workflowExecutionKey(key);
    this.host.speculativeWorkflowTasks.delete(executionKey);
    for (const [taskToken, task] of this.host.speculativeWorkflowTaskLeases) {
      if (task.namespaceId === key.namespaceId && task.workflowId === key.workflowId && task.runId === key.runId) {
        await this.host.releaseSpeculativeWorkflowTask(taskToken, false);
      }
    }
    for (const [storageKey] of workflowUpdateEntriesForWorkflow(this.host.workflowUpdates, key)) {
      this.host.workflowUpdates.delete(storageKey);
    }
    return { warnings: [] };
  }

  async deleteWorkflowExecution(request: ApiRequest<Temporal.api.workflowservice.v1.IDeleteWorkflowExecutionRequest>): Promise<unknown> {
    let { record } = await this.host.resolveExecutionAsync(request);
    if (isOpenWorkflow(record.status)) {
      // As in Temporal (deleteworkflow.Invoke): a running workflow is terminated first, which closes it like any
      // termination (failing a started workflow task, abandoning activities, applying parent close policies to its
      // children), and is then deleted.
      try {
        await this.terminateWorkflowExecution({
          namespace: request.namespace,
          workflowExecution: { workflowId: record.workflowId, runId: record.runId },
          reason: 'Delete workflow execution',
        });
      } catch (error) {
        // It closed on its own in the meantime: delete it as it is.
        if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
      }
      ({ record } = await this.host.resolveExecutionAsync({
        namespace: request.namespace,
        workflowExecution: { workflowId: record.workflowId, runId: record.runId },
      }));
    }
    const key = this.host.key(record);
    const pendingQueries = await this.host.asyncStore.listPendingWorkflowQueries(key);
    for (const query of pendingQueries) {
      await this.host.asyncStore.expireWorkflowQuery(query.queryId);
      const waiter = this.host.queryWaiters.get(query.queryId);
      if (waiter) {
        waiter.timeout.clear();
        this.host.queryWaiters.delete(query.queryId);
        waiter.reject(new RpcError(status.NOT_FOUND, 'Workflow execution was deleted'));
      }
    }
    if (!await this.host.asyncStore.deleteWorkflow(key)) throw new RpcError(status.NOT_FOUND, 'Workflow execution was already deleted');
    return {};
  }

  async updateWorkflowExecutionOptions(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkflowExecutionOptionsRequest>): Promise<unknown> {
    const { record: resolvedRecord } = await this.host.resolveExecutionAsync(request);
    const key = this.host.key(resolvedRecord);
    const namespace = await this.host.requireNamespaceByIdAsync(resolvedRecord.namespaceId);
    const options: WorkflowExecutionOptions | null | undefined = request.workflowExecutionOptions;
    const updateMask = request.updateMask;
    if (!options || !updateMask) throw new RpcError(status.INVALID_ARGUMENT, 'workflowExecutionOptions and updateMask are required');

    for (let attempt = 0; attempt < 32; attempt += 1) {
      const record = await this.host.asyncStore.getWorkflow(key);
      if (!record) throw new RpcError(status.NOT_FOUND, `Workflow execution ${key.workflowId} was not found`);
      if (record.status !== 'running') throw new RpcError(status.FAILED_PRECONDITION,
        record.status === 'paused' ? 'Workflow execution is paused' : 'Workflow execution is closed');
      const paths = Array.isArray(updateMask.paths)
        ? updateMask.paths.map((path: unknown) => String(path).replaceAll('_', '').toLowerCase()) : [];
      const effectiveOptions = paths.includes('versioningoverride')
        ? await this.host.workflowOptionsWithCurrentPinnedVersionAsync(record, options)
        : options;
      const reactivationCandidate = paths.includes('versioningoverride')
        ? await this.host.validateWorkerDeploymentVersionOverrideAsync(
          record.namespaceId,
          record.taskQueue,
          effectiveOptions.versioningOverride,
        )
        : undefined;
      if (paths.includes('completioncallbacks')) {
        const existingCount = (await this.host.asyncStore.listCallbackDeliveries(key)).length;
        this.host.callbacks.validateCompletionCallbacks(
          options.completionCallbacks,
          namespace.name,
          existingCount,
          this.host.workflowTaskCompletionPaginationConfigProvider.workflowEnabledCallbackKindsForNamespace(namespace.name),
        );
        this.host.validateRequestLinks({ completionCallbacks: options.completionCallbacks }, namespace.name);
      }
      const event = this.workflowOptionsUpdatedEvent(
        record.nextEventId, effectiveOptions, updateMask, String(request.identity ?? ''), namespace.name, Date.now(),
      );
      const result = await this.host.asyncStore.appendSignalHistory(key, record.nextEventId, [event]);
      if (result === 'retry') continue;

      const updatedHistory = await this.host.asyncStore.listHistory(key);
      const versioningOverride = this.host.workflowVersioningState(updatedHistory).versioningOverride;
      const priority = workflowPriorityFromHistory(updatedHistory);
      const timeSkippingConfig = workflowTimeSkippingState(record, updatedHistory).config;
      await this.host.reactivateWorkerDeploymentVersionAsync(reactivationCandidate);
      return {
        workflowExecutionOptions: {
          ...(versioningOverride != null ? { versioningOverride } : {}),
          ...(priority != null ? { priority } : {}),
          ...(timeSkippingConfig != null ? { timeSkippingConfig } : {}),
        },
      };
    }
    throw new RpcError(status.ABORTED, 'Workflow changed while options were being updated');
  }

  private workflowOptionsUpdatedEvent(
    eventId: number,
    options: WorkflowExecutionOptions,
    updateMask: google.protobuf.IFieldMask,
    identity: string,
    namespaceName: string,
    eventTime = Date.now(),
  ): Uint8Array {
    const paths = Array.isArray(updateMask.paths) ? updateMask.paths.map((path: unknown) => String(path).replaceAll('_', '').toLowerCase()) : [];
    if (paths.length === 0) throw new RpcError(status.INVALID_ARGUMENT, 'updateMask.paths must include an option to update');
    const allowedPaths = new Set(['versioningoverride', 'priority', 'timeskippingconfig', 'completioncallbacks']);
    const unsupported = paths.find((path: string) => !allowedPaths.has(path));
    if (unsupported) throw new RpcError(status.INVALID_ARGUMENT, `Unsupported workflow option field ${unsupported}`);
    const updatePaths = new Set(paths);
    if (updatePaths.has('priority')) validateTaskPriority(options.priority, 'workflowExecutionOptions.priority');
    if (updatePaths.has('timeskippingconfig')) {
      this.host.timeSkipping.assertWorkflowTimeSkippingConfigEnabled(namespaceName, options.timeSkippingConfig);
      validateTimeSkippingConfig(options.timeSkippingConfig, 'workflowExecutionOptions.timeSkippingConfig', eventTime);
    }
    const unsetVersioningOverride = updatePaths.has('versioningoverride') && options.versioningOverride == null;
    return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
      'workflowExecutionOptionsUpdatedEventAttributes', {
        ...(updatePaths.has('versioningoverride') && !unsetVersioningOverride ? { versioningOverride: options.versioningOverride } : {}),
        unsetVersioningOverride,
        ...(updatePaths.has('priority') ? { priority: options.priority ?? {} } : {}),
        ...(updatePaths.has('timeskippingconfig') ? {
          ...(options.timeSkippingConfig != null ? { timeSkippingConfig: options.timeSkippingConfig } : {}),
          timeSkippingConfigUpdated: true,
        } : {}),
        ...(updatePaths.has('completioncallbacks') ? {
          attachedCompletionCallbacks: options.completionCallbacks ?? [],
        } : {}),
        identity,
      }, eventTime);
  }
}
