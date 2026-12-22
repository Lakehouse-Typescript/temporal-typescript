/**
 * Workflow Updates: UpdateWorkflowExecution and PollWorkflowExecutionUpdate, admission and its limits, update
 * callbacks, the provisional/committed update states used by workflow-task completion, and recovery of admitted
 * updates after a shard is acquired.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * Mutates the service's workflowUpdates, workflowUpdateAdmissionQueues and workflowUpdateRecoveredRanges
 * maps and writes workflowUpdateRecoveryCheck.
 *
 * Ordering: admission is serialized per workflow by workflowWrites with the workflow's history writes, then by
 * withWorkflowUpdateAdmissionLock (a promise chain in workflowUpdateAdmissionQueues) with other admissions. The
 * caller waits for the requested lifecycle stage only after releasing both locks. Recovery runs at most once at a
 * time (from initialize() and its timer) and only for shards this host owns.
 */
import type { InternalIdentityField } from '../../transport/internal-request-fields.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import type { temporal as temporalProtoTypes } from '@temporalio/proto';
import { temporal, temporalProtoRoot } from '../../temporal-proto.js';
import type {
  WorkflowKey,
  WorkflowRecord,
  WorkflowUpdateAdmissionCursor,
  WorkflowUpdateAdmissionPage,
  WorkflowUpdateAdmissionRecord,
} from '../../domain.js';
import { HistoryShardOwnershipLostError } from '../../domain.js';
import type { HistoryShardRange } from '../../persistence/store.js';
import { decodeHistoryEvent, eventAttributes, EventType, historyEvent } from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import type { WorkflowUpdateLimits } from '../workflow-update-limits.js';
import {
  committedWorkflowUpdateState,
  finalizeWorkflowUpdateState,
  restoreWorkflowUpdateStates,
  workflowUpdateEntriesForWorkflow,
  workflowUpdateSerializationContextSize,
  workflowUpdateStateFromHistory,
  workflowUpdateValuesForWorkflow,
  type WorkflowUpdateSnapshot,
  type WorkflowUpdateState,
} from '../workflow-update-state.js';
import {
  applyWorkflowUpdateMessages,
  discardUnacceptedWorkflowUpdates,
  finishWorkflowUpdateWait,
  hasWorkflowUpdateAfterStartedTask,
  pendingWorkflowUpdateMessages,
  rejectUnprocessedWorkflowUpdates,
  type WorkflowProtocolMessage,
  type WorkflowUpdateHistoryIndex,
  type WorkflowUpdateHistoryIndexProvider,
  workflowUpdateStorageKey,
} from '../workflow-update-protocol.js';
import { historyEventType, isOpenWorkflow, required, timestampMilliseconds } from '../workflow-service-helpers.js';
import { workflowHistoryShardId } from '../history-shards.js';
import type {
  WorkflowUpdateHistoryState as CachedWorkflowUpdateHistoryState,
  WorkflowUpdateHistoryUsageState as CachedWorkflowUpdateHistoryUsageState,
} from '../history-read-cache.js';
import { workflowUpdateAdmissionsFromHistory } from '../../persistence/workflow-update-admissions.js';
import {
  type WorkflowUpdateUsage,
  historyState,
  workflowClosingError,
  workflowNotReady,
  workflowTaskIsInFailedState,
  workflowUpdateNotAdmittedError,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import { monotonicNow } from '../../timers.js';

/** Members of TemporalWorkflowService that WorkflowUpdates uses; see WorkflowServiceHost. */
export type WorkflowUpdatesHost = Pick<WorkflowServiceHost,
  | 'assertWorkflowShardOwnership' | 'asyncStore' | 'callbacks' | 'clusterRuntimeInfo'
  | 'enqueueSpeculativeWorkflowTask' | 'ensureWorkflowUpdateId' | 'key' | 'pollTimeoutMs'
  | 'removeSpeculativeWorkflowTask' | 'resolveExecutionAsync' | 'speculativeWorkflowTaskFor'
  | 'speculativeWorkflowTasks' | 'validateWorkflowUpdateCallbacks' | 'workflowExecutionKey'
  | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowUpdateAdmissionQueues'
  | 'workflowUpdateHistoryState' | 'workflowUpdateLimitProvider' | 'workflowUpdateRecoveredRanges' | 'workflowUpdateRecoveryCheck'
  | 'workflowUpdateRecoveryClosed' | 'workflowUpdates' | 'workflowWrites'
>;

export class WorkflowUpdates {
  constructor(private readonly host: WorkflowUpdatesHost) {}

  async updateWorkflowExecution(
    request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkflowExecutionRequest> & InternalIdentityField,
    isCancelled: () => boolean = () => false,
    signal?: AbortSignal,
  ): Promise<unknown> {
    return this.updateWorkflowExecutionOnRun(
      request, undefined, 0, monotonicNow() + this.host.pollTimeoutMs, isCancelled, signal,
    );
  }

  private async updateWorkflowExecutionOnRun(
    request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkflowExecutionRequest> & InternalIdentityField,
    targetRunId: string | undefined,
    successorHops: number,
    deadlineMonotonicMs: number,
    isCancelled: () => boolean,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const explicitRunId = String(request.workflowExecution?.runId ?? '');
    const requestForRun = targetRunId && !explicitRunId
      ? { ...request, workflowExecution: { ...(request.workflowExecution ?? {}), runId: targetRunId } }
      : request;
    const { record } = await this.host.resolveExecutionAsync(requestForRun);
    await this.host.assertWorkflowShardOwnership(record);
    const key = this.host.key(record);
    const updateRequest = request.request;
    if (!updateRequest) throw new RpcError(status.INVALID_ARGUMENT, 'request is required');
    const updateId = this.host.ensureWorkflowUpdateId(updateRequest);
    required(updateRequest.input?.name, 'request.input.name');
    const requestedStage = this.updateWaitStage(request.waitPolicy?.lifecycleStage, true);
    const namespace = await this.host.asyncStore.getNamespaceById(record.namespaceId);
    const namespaceName = namespace?.name ?? record.namespaceId;

    let updateChangeVersion = await this.host.asyncStore.getWorkflowUpdateChangeVersion(key);
    const updateHistory = await this.workflowUpdateHistoryState(key, updateId);
    if (request.firstExecutionRunId &&
      request.firstExecutionRunId !== (updateHistory.firstExecutionRunId ?? record.runId)) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution does not belong to firstExecutionRunId');
    }

    let currentRecord = await this.host.asyncStore.getWorkflow(key) ?? record;
    if (currentRecord.status === 'paused') {
      throw new RpcError(status.FAILED_PRECONDITION, 'Workflow is paused. Cannot update the workflow.');
    }
    const initialHistory = updateHistory.hasUpdateId ? await this.host.asyncStore.listHistory(key) : [];
    let state = this.workflowUpdateState(initialHistory, updateId, key, true);
    if (!state && await workflowTaskIsInFailedState(currentRecord, key, this.host.asyncStore)) {
      throw workflowNotReady('Unable to perform workflow execution update due to Workflow Task in failed state.');
    }
    if (!state && updateHistory.workflowCloseAttempted && updateHistory.workflowTaskState === 'started') {
      throw workflowClosingError();
    }
    let registeredWaiter = false;
    const storageKey = this.workflowUpdateKey(key, updateId);
    const releaseRegisteredWaiter = (): void => {
      if (!registeredWaiter) return;
      registeredWaiter = false;
      this.finishWorkflowUpdateWait(key, updateId);
    };
    if (!state && currentRecord.status !== 'running') {
      const successorRunId = !explicitRunId ? await this.successorRunIdFromHistory(key) : undefined;
      if (successorRunId) {
        return this.retryUpdateOnSuccessor(
          request, successorRunId, successorHops, deadlineMonotonicMs, isCancelled, signal,
        );
      }
      throw workflowUpdateNotAdmittedError(currentRecord);
    }
    if (!state) {
      let admission: { state: WorkflowUpdateState; registeredWaiter: boolean };
      try {
        admission = await this.host.workflowWrites.run(key,
          () => this.admitWorkflowUpdate(key, updateId, updateRequest, requestedStage));
      } catch (error) {
        if (error instanceof RpcError && error.code === status.NOT_FOUND && !explicitRunId) {
          const successorRunId = await this.successorRunIdFromHistory(key);
          if (successorRunId) {
            return this.retryUpdateOnSuccessor(
              request, successorRunId, successorHops, deadlineMonotonicMs, isCancelled, signal,
            );
          }
        }
        throw error;
      }
      state = admission.state;
      registeredWaiter = admission.registeredWaiter;
      try {
        currentRecord = await this.host.asyncStore.getWorkflow(key) ?? currentRecord;
      } catch (error) {
        releaseRegisteredWaiter();
        throw error;
      }
    }
    if (!state) throw new RpcError(status.INTERNAL, 'Workflow update admission was not recorded');
    const hasPreRegisteredWaiter = state.preRegisteredWaiter === true;
    if (hasPreRegisteredWaiter) {
      const currentState = this.host.workflowUpdates.get(storageKey) ?? state;
      this.host.workflowUpdates.set(storageKey, { ...currentState, preRegisteredWaiter: false });
      state = { ...state, preRegisteredWaiter: false };
      registeredWaiter = true;
    } else if (!registeredWaiter) {
      const registration = this.registerWorkflowUpdateWaiter(key, updateId, state, requestedStage);
      state = registration.state;
      registeredWaiter = registration.registeredWaiter;
    }
    try {
      const sameRequestRetry = Boolean(updateRequest.requestId) &&
        state.request?.requestId === updateRequest.requestId;
      if (!sameRequestRetry) {
        this.host.validateWorkflowUpdateCallbacks(
          updateRequest,
          namespaceName,
          (await this.host.asyncStore.listCallbackDeliveries(key)).length + this.pendingWorkflowUpdateCallbackCount(key, updateId),
        );
        await this.attachWorkflowUpdateCallbacks(key, updateId, updateRequest, String(request.identity ?? ''));
        state = this.workflowUpdateState(await this.host.asyncStore.listHistory(key), updateId, key, true) ?? state;
      }
      if (state.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED &&
        currentRecord.status === 'running') {
        const currentHistory = await this.host.asyncStore.listHistory(key);
        if (historyState(currentHistory) === 'none' && !this.host.speculativeWorkflowTaskFor(key)) {
          this.host.enqueueSpeculativeWorkflowTask(key, currentRecord.taskQueue);
        }
      }
      while (state.stage < requestedStage && !state.rejection && !isCancelled() && !signal?.aborted &&
        monotonicNow() < deadlineMonotonicMs) {
        if (!isOpenWorkflow(currentRecord.status)) break;
        await this.host.asyncStore.waitForWorkflowUpdateChange(key, updateChangeVersion,
          Math.min(100, Math.max(0, deadlineMonotonicMs - monotonicNow())), signal);
        if (isCancelled() || signal?.aborted) break;
        updateChangeVersion = await this.host.asyncStore.getWorkflowUpdateChangeVersion(key);
        const refreshed = await this.host.asyncStore.getWorkflow(key);
        if (!refreshed) throw new RpcError(status.NOT_FOUND, 'Workflow execution was deleted while waiting for its update');
        currentRecord = refreshed;
        state = this.workflowUpdateState(await this.host.asyncStore.listHistory(key), updateId, key, true) ?? state;
      }
      if (state.rejection) {
        // A rejected update is completed with the failure outcome whatever stage the caller waits for,
        // as in Temporal (a rejection moves the update straight to COMPLETED).
        releaseRegisteredWaiter();
        if (!registeredWaiter && (state.waiters ?? 0) === 0) this.host.workflowUpdates.delete(storageKey);
        return {
          updateRef: { workflowExecution: { workflowId: record.workflowId, runId: record.runId }, updateId },
          stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
          outcome: { failure: state.rejection },
          ...(state.request?.propagatedNexusSerializationContext
            ? { propagatedNexusSerializationContext: state.request.propagatedNexusSerializationContext } : {}),
        };
      }
      state = this.workflowUpdateOnClosedExecution(state, currentRecord);
      if (!isOpenWorkflow(currentRecord.status) && state.stage < requestedStage) {
        releaseRegisteredWaiter();
        const successorRunId = !explicitRunId ? await this.successorRunIdFromHistory(key) : undefined;
        if (successorRunId) {
          return this.retryUpdateOnSuccessor(
            request, successorRunId, successorHops, deadlineMonotonicMs, isCancelled, signal,
          );
        }
        throw workflowUpdateNotAdmittedError(currentRecord);
      }
      if (state.stage >= temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED) {
        this.host.workflowUpdates.delete(storageKey);
        registeredWaiter = false;
      } else {
        releaseRegisteredWaiter();
      }
      return {
        updateRef: { workflowExecution: { workflowId: record.workflowId, runId: record.runId }, updateId },
        stage: state.stage,
        ...(state.outcome ? { outcome: state.outcome } : {}),
        ...(state.request?.propagatedNexusSerializationContext
          ? { propagatedNexusSerializationContext: state.request.propagatedNexusSerializationContext } : {}),
      };
    } catch (error) {
      releaseRegisteredWaiter();
      throw error;
    }
  }

  private async retryUpdateOnSuccessor(
    request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkflowExecutionRequest> & InternalIdentityField,
    successorRunId: string,
    successorHops: number,
    deadlineMonotonicMs: number,
    isCancelled: () => boolean,
    signal?: AbortSignal,
  ): Promise<unknown> {
    if (successorHops >= 32) {
      throw new RpcError(status.UNAVAILABLE, 'Workflow kept continuing before the Update could be admitted');
    }
    return this.updateWorkflowExecutionOnRun(
      request, successorRunId, successorHops + 1, deadlineMonotonicMs, isCancelled, signal,
    );
  }

  private async successorRunIdFromHistory(key: WorkflowKey): Promise<string | undefined> {
    const history = await this.host.asyncStore.listHistory(key);
    const event = history.at(-1);
    if (!event) return undefined;
    let successorRunId: unknown;
    switch (historyEventType(event)) {
      case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW:
        successorRunId = eventAttributes(event, 'workflowExecutionContinuedAsNewEventAttributes')?.newExecutionRunId;
        break;
      case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
        successorRunId = eventAttributes(event, 'workflowExecutionCompletedEventAttributes')?.newExecutionRunId;
        break;
      case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
        successorRunId = eventAttributes(event, 'workflowExecutionFailedEventAttributes')?.newExecutionRunId;
        break;
      case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
        successorRunId = eventAttributes(event, 'workflowExecutionTimedOutEventAttributes')?.newExecutionRunId;
        break;
      default:
        return undefined;
    }
    const runId = String(successorRunId ?? '');
    return runId || undefined;
  }

  private async admitWorkflowUpdate(
    key: WorkflowKey,
    updateId: string,
    request: Temporal.api.update.v1.IRequest,
    requestedStage: number,
  ): Promise<{ state: WorkflowUpdateState; registeredWaiter: boolean }> {
    const storageKey = this.workflowUpdateKey(key, updateId);
    return this.withWorkflowUpdateAdmissionLock(this.host.workflowExecutionKey(key), async () => {
      const cached = this.host.workflowUpdates.get(storageKey);
      if (cached) return this.registerWorkflowUpdateWaiter(key, updateId, cached, requestedStage);
      const currentRecord = await this.host.asyncStore.getWorkflow(key);
      if (!currentRecord) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
      const historyState = await this.workflowUpdateHistoryState(key, updateId);
      const history = historyState.hasUpdateId ? await this.host.asyncStore.listHistory(key) : [];
      const existing = historyState.hasUpdateId ? this.workflowUpdateState(history, updateId, key, true) : undefined;
      if (existing) {
        this.host.workflowUpdates.set(storageKey, existing);
        return this.registerWorkflowUpdateWaiter(key, updateId, existing, requestedStage);
      }
      if (currentRecord.status === 'paused') {
        throw new RpcError(status.FAILED_PRECONDITION, 'Workflow is paused. Cannot update the workflow.');
      }
      if (await workflowTaskIsInFailedState(currentRecord, key, this.host.asyncStore)) {
        throw workflowNotReady('Unable to perform workflow execution update due to Workflow Task in failed state.');
      }
      if (historyState.workflowCloseAttempted && historyState.workflowTaskState === 'started') {
        throw workflowClosingError();
      }
      if (currentRecord.status !== 'running') throw workflowUpdateNotAdmittedError(currentRecord);
      const namespace = await this.host.asyncStore.getNamespaceById(currentRecord.namespaceId);
      const namespaceName = namespace?.name ?? currentRecord.namespaceId;
      this.checkWorkflowUpdateAdmissionLimits(
        namespaceName,
        updateId,
        request,
        this.workflowUpdateUsageFromSummary(historyState),
      );
      this.host.validateWorkflowUpdateCallbacks(
        request,
        namespaceName,
        (await this.host.asyncStore.listCallbackDeliveries(key)).length + this.pendingWorkflowUpdateCallbackCount(key, updateId),
      );
      const admittedAt = Date.now();
      const activeSpeculativeTask = this.host.speculativeWorkflowTaskFor(key);
      const state: WorkflowUpdateState = {
        key,
        updateId,
        request,
        requestPayloadInRegistry: true,
        admittedAt,
        stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
        ...(historyState.workflowTaskState === 'started' && historyState.lastWorkflowTaskStartedEventId !== undefined
          ? { requestedAfterStartedEventId: historyState.lastWorkflowTaskStartedEventId }
          : {}),
        ...(activeSpeculativeTask ? { requestedAfterTaskToken: activeSpeculativeTask.taskToken } : {}),
      };
      this.host.workflowUpdates.set(storageKey, state);
      return this.registerWorkflowUpdateWaiter(key, updateId, state, requestedStage);
    });
  }

  private registerWorkflowUpdateWaiter(
    key: WorkflowKey,
    updateId: string,
    state: WorkflowUpdateState,
    requestedStage: number,
  ): { state: WorkflowUpdateState; registeredWaiter: boolean } {
    const acceptedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
    if (requestedStage < acceptedStage || state.stage >= requestedStage || state.rejection) {
      return { state, registeredWaiter: false };
    }
    const storageKey = this.workflowUpdateKey(key, updateId);
    const currentState = this.host.workflowUpdates.get(storageKey) ?? state;
    const nextState = { ...currentState, waiters: (currentState.waiters ?? 0) + 1 };
    this.host.workflowUpdates.set(storageKey, nextState);
    return { state: nextState, registeredWaiter: true };
  }

  private async withWorkflowUpdateAdmissionLock<T>(storageKey: string, operation: () => Promise<T>): Promise<T> {
    const previous = this.host.workflowUpdateAdmissionQueues.get(storageKey) ?? Promise.resolve();
    let release!: () => void;
    const current = new Promise<void>(resolve => { release = resolve; });
    const tail = previous.then(() => current);
    this.host.workflowUpdateAdmissionQueues.set(storageKey, tail);
    await previous;
    try {
      return await operation();
    } finally {
      release();
      if (this.host.workflowUpdateAdmissionQueues.get(storageKey) === tail) {
        this.host.workflowUpdateAdmissionQueues.delete(storageKey);
      }
    }
  }

  private async attachWorkflowUpdateCallbacks(
    key: WorkflowKey,
    updateId: string,
    request: Temporal.api.update.v1.IRequest,
    identity: string,
  ): Promise<void> {
    return this.withWorkflowUpdateAdmissionLock(this.host.workflowExecutionKey(key), () =>
      this.attachWorkflowUpdateCallbacksLocked(key, updateId, request, identity));
  }

  private workflowCloseEventForCallbacks(history: readonly Uint8Array[]): { eventId: number; eventTime: number } | undefined {
    const closeEventTypes = new Set<number>([
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
    ]);
    for (let index = history.length - 1; index >= 0; index -= 1) {
      const event = decodeHistoryEvent(history[index]!);
      if (!closeEventTypes.has(event.eventType ?? 0)) continue;
      const eventId = Number(event.eventId ?? 0);
      if (!Number.isSafeInteger(eventId) || eventId < 1) return undefined;
      return { eventId, eventTime: timestampMilliseconds(event.eventTime) };
    }
    return undefined;
  }

  private async attachWorkflowUpdateCallbacksLocked(
    key: WorkflowKey,
    updateId: string,
    request: Temporal.api.update.v1.IRequest,
    identity: string,
  ): Promise<void> {
    if (request.completionCallbacks == null) return;
    const acceptedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
    const completedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
    for (let attempt = 0; attempt < 5; attempt += 1) {
      const currentRecord = await this.host.asyncStore.getWorkflow(key);
      if (!currentRecord) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
      const namespace = await this.host.asyncStore.getNamespaceById(currentRecord.namespaceId);
      const namespaceName = namespace?.name ?? currentRecord.namespaceId;
      const history = await this.host.asyncStore.listHistory(key);
      const existing = this.workflowUpdateState(history, updateId, key, true);
      const storageKey = this.workflowUpdateKey(key, updateId);
      const liveState = this.host.workflowUpdates.get(storageKey);
      const state = liveState ?? existing;
      const effectiveStage = Math.max(existing?.stage ?? 0, liveState?.stage ?? 0);
      if (!state || effectiveStage >= completedStage || state.rejection || existing?.rejection || liveState?.rejection) return;
      const workflowClosed = !isOpenWorkflow(currentRecord.status);
      if (workflowClosed && effectiveStage < acceptedStage) return;
      const enabledCallbackKinds = this.host.workflowTaskCompletionPaginationConfigProvider
        .workflowEnabledCallbackKindsForNamespace(namespaceName);
      this.host.callbacks.validateCompletionCallbacks(request.completionCallbacks, namespaceName, 0, enabledCallbackKinds);
      if (Array.isArray(request.completionCallbacks) && request.completionCallbacks.length === 0) return;
      const requestHistoryId = required(request.requestId, 'request.requestId');
      const deduplicationId = updateId + ':' + requestHistoryId;
      const alreadyAttached = history.some(eventData => {
        if (historyEventType(eventData) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) return false;
        const options = eventAttributes(eventData, 'workflowExecutionOptionsUpdatedEventAttributes');
        return ((options?.workflowUpdateOptions as Array<Record<string, unknown>> | undefined) ?? []).some(option =>
          String(option.updateId ?? '') === updateId &&
          String(option.attachedRequestId ?? '') === requestHistoryId);
      });
      if (alreadyAttached) return;
      const workflowUpdateCallbacksCloseEvent = workflowClosed
        ? this.workflowCloseEventForCallbacks(history)
        : undefined;
      if (workflowClosed && !workflowUpdateCallbacksCloseEvent) {
        throw new RpcError(status.INTERNAL, 'Closed Workflow Update has no terminal History event');
      }
      this.host.callbacks.validateCompletionCallbacks(
        request.completionCallbacks,
        namespaceName,
        (await this.host.asyncStore.listCallbackDeliveries(key)).length +
          this.pendingWorkflowUpdateCallbackCount(key, updateId),
        enabledCallbackKinds,
      );
      if (this.host.workflowUpdates.get(storageKey) !== liveState) continue;
      const event = historyEvent(
        currentRecord.nextEventId,
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
        'workflowExecutionOptionsUpdatedEventAttributes',
        {
          workflowUpdateOptions: [{
            updateId,
            attachedRequestId: requestHistoryId,
            attachedCompletionCallbacks: request.completionCallbacks,
          }],
          identity,
        },
        Date.now(),
      );
      const result = await this.host.asyncStore.appendSignalHistory(key, currentRecord.nextEventId, [event], [], undefined, {
        requestType: 'workflow-update-callback-attachment',
        requestId: deduplicationId,
      }, undefined, workflowUpdateCallbacksCloseEvent ? { workflowUpdateCallbacksCloseEvent } : undefined);
      if (result === 'appended' || result === 'duplicate') return;
    }
    throw new RpcError(status.ABORTED, 'Workflow changed while Update completion callbacks were being attached');
  }

  private pendingWorkflowUpdateCallbackCount(key: WorkflowKey, excludeUpdateId = ''): number {
    const acceptedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
    let count = 0;
    for (const state of workflowUpdateValuesForWorkflow(this.host.workflowUpdates, key)) {
      if (state.updateId === excludeUpdateId || state.stage >= acceptedStage) continue;
      const callbacks = state.request?.completionCallbacks;
      count += Array.isArray(callbacks) ? callbacks.length : 0;
    }
    return count;
  }

  async recoverAdmittedWorkflowUpdates(): Promise<void> {
    if (this.host.workflowUpdateRecoveryClosed) return;
    if (this.host.workflowUpdateRecoveryCheck) return this.host.workflowUpdateRecoveryCheck;
    const check = this.recoverOwnedWorkflowUpdateShards();
    this.host.workflowUpdateRecoveryCheck = check;
    try {
      await check;
    } finally {
      if (this.host.workflowUpdateRecoveryCheck === check) this.host.workflowUpdateRecoveryCheck = undefined;
    }
  }

  private async recoverOwnedWorkflowUpdateShards(): Promise<void> {
    const ranges = await this.host.asyncStore.listOwnedHistoryShardRanges?.();
    const ownedShards = ranges?.map(range => range.shardId) ?? await this.host.asyncStore.listOwnedHistoryShardIds();
    const owned = new Set(ownedShards);
    for (const [shardId] of this.host.workflowUpdateRecoveredRanges) {
      if (owned.has(shardId)) continue;
      this.host.workflowUpdateRecoveredRanges.delete(shardId);
      this.clearWorkflowUpdateRecoveryState(shardId);
    }
    // A verified range snapshot lets unchanged shards retain their completed recovery.
    if (ranges) {
      const pending = ranges.filter(range => this.host.workflowUpdateRecoveredRanges.get(range.shardId) !== range.rangeId);
      const completed: HistoryShardRange[] = [];
      try {
        const prepareEmpty = this.host.asyncStore.prepareEmptyWorkflowUpdateRecoveryShards;
        const batchSize = prepareEmpty ? 16 : 4;
        for (let offset = 0; offset < pending.length; offset += batchSize) {
          const batch = pending.slice(offset, offset + batchSize);
          let empty = new Map<number, number>();
          if (prepareEmpty) {
            try {
              empty = await prepareEmpty.call(this.host.asyncStore, batch.map(range => range.shardId));
            } catch (error) {
              // A changed lease can affect one shard. Recover each shard separately in that case.
              if (!(error instanceof HistoryShardOwnershipLostError)) throw error;
            }
          }
          for (let start = 0; start < batch.length; start += 4) {
            const group = batch.slice(start, start + 4);
            const results = await Promise.all(group.map(range => {
              const indexVersion = empty.get(range.shardId);
              const recovery = indexVersion === undefined ? undefined : { indexVersion, page: { records: [] } };
              return this.recoverWorkflowUpdateShard(range.shardId, range.rangeId, recovery);
            }));
            group.forEach((range, index) => { if (results[index]) completed.push(range); });
          }
        }
      } finally {
        if (completed.length > 0) {
          // The final snapshot verifies that each recovered range is still owned.
          const latest = await this.host.asyncStore.listOwnedHistoryShardRanges!();
          const current = new Map(latest.map(range => [range.shardId, range.rangeId]));
          for (const range of completed) {
            if (current.get(range.shardId) === range.rangeId) {
              this.host.workflowUpdateRecoveredRanges.set(range.shardId, range.rangeId);
            }
          }
        }
      }
      return;
    }
    for (let offset = 0; offset < ownedShards.length; offset += 4) {
      await Promise.all(ownedShards.slice(offset, offset + 4).map(shardId => this.recoverWorkflowUpdateShard(shardId)));
    }
  }

  private async recoverWorkflowUpdateShard(
    shardId: number,
    verifiedRangeId?: number,
    prepared?: { indexVersion: number; page?: WorkflowUpdateAdmissionPage },
  ): Promise<boolean> {
    let rangeId = verifiedRangeId;
    if (rangeId === undefined) {
      const info = await this.host.asyncStore.getHistoryShardInfo(shardId);
      if (!info || info.leaseUntil <= Date.now() || !await this.host.asyncStore.ownsHistoryShard(shardId)) return false;
      rangeId = info.rangeId;
    }
    const recoveredRange = this.host.workflowUpdateRecoveredRanges.get(shardId);
    if (recoveredRange === rangeId) return false;
    if (recoveredRange !== undefined) this.clearWorkflowUpdateRecoveryState(shardId);

    try {
      const recovery = prepared ?? await this.host.asyncStore.prepareWorkflowUpdateRecoveryPage?.(shardId, 500);
      await this.rebuildWorkflowUpdateAdmissionIndex(shardId, recovery?.indexVersion);
      await this.recoverWorkflowUpdateAdmissions(shardId, recovery?.page);
    } catch (error) {
      if (verifiedRangeId !== undefined && error instanceof HistoryShardOwnershipLostError) return false;
      throw error;
    }

    if (verifiedRangeId !== undefined) return true;
    const latestInfo = await this.host.asyncStore.getHistoryShardInfo(shardId);
    if (latestInfo?.rangeId === rangeId && latestInfo.leaseUntil > Date.now() &&
      await this.host.asyncStore.ownsHistoryShard(shardId)) {
      this.host.workflowUpdateRecoveredRanges.set(shardId, rangeId);
    }
    return false;
  }

  private async rebuildWorkflowUpdateAdmissionIndex(shardId: number, knownVersion?: number): Promise<void> {
    const indexVersion = knownVersion ?? await this.host.asyncStore.getWorkflowUpdateAdmissionIndexVersion(shardId);
    if (indexVersion >= 1) return;
    let pageToken: string | undefined;
    for (;;) {
      const page = await this.host.asyncStore.listOpenWorkflowsByHistoryShard(shardId, 100, pageToken);
      for (const record of page.records) {
        const key = this.host.key(record);
        let reconciled = false;
        for (let attempt = 0; attempt < 32; attempt++) {
          const before = await this.host.asyncStore.getWorkflow(key);
          if (!before) {
            reconciled = true;
            break;
          }
          const history = await this.host.asyncStore.listHistory(key);
          const after = await this.host.asyncStore.getWorkflow(key);
          if (!after || before.nextEventId !== after.nextEventId) continue;
          const admissions = workflowUpdateAdmissionsFromHistory(key, history);
          if (await this.host.asyncStore.reconcileWorkflowUpdateAdmissions(key, after.nextEventId, admissions)) {
            reconciled = true;
            break;
          }
        }
        if (!reconciled) {
          throw new Error(`Workflow Update admissions for ${record.workflowId}/${record.runId} changed too often during index rebuild`);
        }
      }
      pageToken = page.nextPageToken;
      if (!pageToken) break;
    }
    await this.host.asyncStore.setWorkflowUpdateAdmissionIndexVersion(shardId, 1);
  }

  private async recoverWorkflowUpdateAdmissions(shardId: number, initialPage?: WorkflowUpdateAdmissionPage): Promise<void> {
    let nextCursor: WorkflowUpdateAdmissionCursor | undefined;
    let page = initialPage;
    for (;;) {
      page ??= await this.host.asyncStore.listWorkflowUpdateAdmissions(shardId, 500, nextCursor);
      const grouped = new Map<string, { key: WorkflowKey; records: WorkflowUpdateAdmissionRecord[] }>();
      for (const admission of page.records) {
        const key: WorkflowKey = {
          namespaceId: admission.namespaceId,
          workflowId: admission.workflowId,
          runId: admission.runId,
        };
        const storageKey = this.host.workflowExecutionKey(key);
        const group = grouped.get(storageKey) ?? { key, records: [] };
        group.records.push(admission);
        grouped.set(storageKey, group);
      }
      for (const { key, records } of grouped.values()) {
        const workflow = await this.host.asyncStore.getWorkflow(key);
        const history = await this.host.asyncStore.listHistory(key);
        let hasPendingAdmission = false;
        for (const admission of records) {
          const storageKey = this.workflowUpdateKey(key, admission.updateId);
          const state = this.workflowUpdateState(history, admission.updateId, key, true);
          if (state?.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
            .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED) {
            this.host.workflowUpdates.set(storageKey, state);
            hasPendingAdmission = true;
          } else {
            this.host.workflowUpdates.delete(storageKey);
          }
        }
        if (hasPendingAdmission && workflow?.status === 'running' && historyState(history) === 'none') {
          this.host.enqueueSpeculativeWorkflowTask(key, workflow.taskQueue);
        }
      }
      nextCursor = page.nextCursor;
      if (!nextCursor) break;
      page = undefined;
    }
  }

  private clearWorkflowUpdateRecoveryState(shardId: number): void {
    for (const [storageKey, state] of this.host.workflowUpdates) {
      if (workflowHistoryShardId(state.key.namespaceId, state.key.workflowId,
        this.host.clusterRuntimeInfo.historyShardCount) === shardId) {
        this.host.workflowUpdates.delete(storageKey);
      }
    }
    for (const [workflowKey, queued] of this.host.speculativeWorkflowTasks) {
      if (workflowHistoryShardId(queued.key.namespaceId, queued.key.workflowId,
        this.host.clusterRuntimeInfo.historyShardCount) === shardId) {
        this.host.removeSpeculativeWorkflowTask(workflowKey, queued);
      }
    }
  }

  async pollWorkflowExecutionUpdate(
    request: ApiRequest<Temporal.api.workflowservice.v1.IPollWorkflowExecutionUpdateRequest>,
    isCancelled: () => boolean = () => false,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const updateRef = request.updateRef;
    if (!updateRef) throw new RpcError(status.INVALID_ARGUMENT, 'updateRef is required');
    const updateId = required(updateRef.updateId, 'updateRef.updateId');
    const execution = updateRef.workflowExecution;
    const { record } = await this.host.resolveExecutionAsync({ namespace: request.namespace, execution });
    await this.host.assertWorkflowShardOwnership(record);
    if (record.status === 'paused') throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is paused');
    const key = this.host.key(record);
    const requestedStage = this.updateWaitStage(request.waitPolicy?.lifecycleStage, false);
    let currentRecord = record;
    let updateChangeVersion = await this.host.asyncStore.getWorkflowUpdateChangeVersion(key);
    let state = this.workflowUpdateState(await this.host.asyncStore.listHistory(key), updateId, key, true);
    if (!state) throw new RpcError(status.NOT_FOUND, `Workflow update ${updateId} was not found`);
    const deadline = monotonicNow() + this.host.pollTimeoutMs;
    while (requestedStage > 0 && state.stage < requestedStage && !state.rejection && !isCancelled() && !signal?.aborted &&
      isOpenWorkflow(currentRecord.status) && monotonicNow() < deadline) {
      await this.host.asyncStore.waitForWorkflowUpdateChange(key, updateChangeVersion,
        Math.min(100, Math.max(0, deadline - monotonicNow())), signal);
      if (isCancelled() || signal?.aborted) break;
      updateChangeVersion = await this.host.asyncStore.getWorkflowUpdateChangeVersion(key);
      const refreshed = await this.host.asyncStore.getWorkflow(key);
      if (!refreshed) throw new RpcError(status.NOT_FOUND, 'Workflow execution was deleted while waiting for its update');
      currentRecord = refreshed;
      state = this.workflowUpdateState(await this.host.asyncStore.listHistory(key), updateId, key, true) ?? state;
    }
    if (state.rejection) throw new RpcError(status.NOT_FOUND, `Workflow update ${updateId} was not found`);
    state = this.workflowUpdateOnClosedExecution(state, currentRecord);
    if (!isOpenWorkflow(currentRecord.status) && state.stage < Math.max(
      temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
      requestedStage,
    )) {
      throw workflowUpdateNotAdmittedError(currentRecord);
    }
    return {
      stage: state.stage,
      updateRef: { workflowExecution: { workflowId: record.workflowId, runId: record.runId }, updateId },
      ...(state.outcome ? { outcome: state.outcome } : {}),
      ...(state.request?.propagatedNexusSerializationContext
        ? { propagatedNexusSerializationContext: state.request.propagatedNexusSerializationContext } : {}),
    };
  }

  updateWaitStage(value: unknown, waitByDefault: boolean): number {
    const stage = Number(value ?? 0);
    if (stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED) {
      return waitByDefault
        ? temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
        : 0;
    }
    if (stage !== temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED &&
      stage !== temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED &&
      stage !== temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED) {
      throw new RpcError(status.INVALID_ARGUMENT, 'waitPolicy.lifecycleStage is invalid');
    }
    return stage;
  }

  private workflowUpdateOnClosedExecution(state: WorkflowUpdateState, record: WorkflowRecord): WorkflowUpdateState {
    const accepted = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
    const completed = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
    if (isOpenWorkflow(record.status) || state.stage < accepted || state.stage >= completed) return state;
    return {
      ...state,
      stage: completed,
      outcome: {
        failure: {
          message: 'Workflow Update failed because the Workflow completed before the Update completed.',
          source: 'Server',
          applicationFailureInfo: { type: 'AcceptedUpdateCompletedWorkflow', nonRetryable: true },
        },
      },
    };
  }

  workflowUpdateKey(key: WorkflowKey, updateId: string): string {
    return workflowUpdateStorageKey(key, updateId);
  }

  snapshotWorkflowUpdates(key: WorkflowKey): WorkflowUpdateSnapshot {
    const snapshot: WorkflowUpdateSnapshot = { states: new Map() };
    for (const [storageKey, state] of workflowUpdateEntriesForWorkflow(this.host.workflowUpdates, key)) {
      snapshot.states.set(storageKey, { ...state });
    }
    return snapshot;
  }

  restoreWorkflowUpdates(key: WorkflowKey, snapshot: WorkflowUpdateSnapshot): void {
    restoreWorkflowUpdateStates(
      this.host.workflowUpdates,
      key,
      snapshot,
      temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
    );
  }

  commitWorkflowUpdateStates(key: WorkflowKey): void {
    for (const [storageKey, state] of workflowUpdateEntriesForWorkflow(this.host.workflowUpdates, key)) {
      if (!state.provisionalLifecycle) continue;
      this.host.workflowUpdates.set(storageKey, finalizeWorkflowUpdateState(state));
    }
  }

  private workflowUpdateLimits(namespaceName: string): WorkflowUpdateLimits {
    return this.host.workflowUpdateLimitProvider(namespaceName);
  }

  private async workflowUpdateHistoryState(
    key: WorkflowKey,
    updateId: string,
  ): Promise<CachedWorkflowUpdateHistoryState & { localStates: WorkflowUpdateState[] }> {
    const localStates = [...workflowUpdateValuesForWorkflow(this.host.workflowUpdates, key)];
    const summary = await this.host.workflowUpdateHistoryState(
      key, updateId, localStates.map(state => state.updateId),
    );
    return { ...summary, localStates };
  }

  private workflowUpdateUsageFromSummary(
    summary: CachedWorkflowUpdateHistoryState & { localStates: WorkflowUpdateState[] },
    excludeUpdateId = '',
  ): WorkflowUpdateUsage {
    const usage = { ...summary.usage };
    // History preserves requests that a reconstructed registry no longer holds.
    if (summary.historyRequestPayloadBytes !== undefined) {
      usage.payloadBytes -= summary.historyRequestPayloadBytes;
    } else {
      for (const state of summary.trackedUpdateStates.values()) {
        if (!state.rejected && state.stage === 'admitted') usage.payloadBytes -= state.requestPayloadBytes;
      }
    }
    const admittedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED;
    const acceptedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
    const completedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
      .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;

    for (const state of summary.localStates) {
      if (state.updateId === excludeUpdateId) continue;
      const committedState = committedWorkflowUpdateState(state);
      const previous = summary.trackedUpdateStates.get(state.updateId);
      const previousStage = previous?.stage === 'completed' ? completedStage
        : previous?.stage === 'accepted' ? acceptedStage : previous ? admittedStage : 0;
      if (committedState.stage < previousStage) continue;
      const nextStage: CachedWorkflowUpdateHistoryUsageState['stage'] = committedState.stage >= completedStage
        ? 'completed' : committedState.stage >= acceptedStage ? 'accepted' : 'admitted';
      const admissionOrigin = committedState.admissionOrigin ?? previous?.admissionOrigin;
      const next: CachedWorkflowUpdateHistoryUsageState = {
        stage: nextStage,
        ...(admissionOrigin === undefined ? {} : { admissionOrigin }),
        rejected: Boolean(committedState.rejection ?? previous?.rejected),
        requestPayloadBytes: nextStage === 'admitted' && committedState.requestPayloadInRegistry && committedState.request
          ? workflowUpdateRequestRegistrySize(committedState.request)
          : 0,
        serializationContextBytes: committedState.request
          ? workflowUpdateSerializationContextSize(committedState.request) : previous?.serializationContextBytes ?? 0,
      };
      if (previous) adjustWorkflowUpdateUsage(usage, state.updateId, { ...previous, requestPayloadBytes: 0 }, -1);
      adjustWorkflowUpdateUsage(usage, state.updateId, next, 1);
    }
    return usage;
  }

  private workflowUpdateUsage(history: readonly Uint8Array[], key: WorkflowKey, excludeUpdateId = ''): WorkflowUpdateUsage {
    const admittedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED;
    const acceptedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
    const completedStage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
    const states = new Map<string, WorkflowUpdateState>();

    for (const data of history) {
      // Only Update events contribute; the header read skips the full decode of every other event.
      const eventType = historyEventType(data);
      if (eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED &&
        eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED &&
        eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED &&
        eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) continue;
      const event = decodeHistoryEvent(data);
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) {
        const attrs = event.workflowExecutionUpdateAdmittedEventAttributes;
        const request = attrs?.request;
        const updateId = String(request?.meta?.updateId ?? '');
        if (!updateId) continue;
        const existing = states.get(updateId);
        if (!existing) {
          states.set(updateId, {
            key,
            updateId,
            ...(request ? { request } : {}),
            admittedEventId: Number(event.eventId),
            admittedAt: timestampMilliseconds(event.eventTime),
            admissionOrigin: Number(attrs?.origin ??
              temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_UNSPECIFIED),
            stage: admittedStage,
          });
        } else if (existing.stage === admittedStage && !existing.request && request) {
          existing.request = request;
          existing.admissionOrigin = Number(attrs?.origin ??
            temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_UNSPECIFIED);
        }
      } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) {
        const attrs = event.workflowExecutionUpdateAcceptedEventAttributes;
        const updateId = String(attrs?.protocolInstanceId ?? '');
        if (!updateId) continue;
        const existing = states.get(updateId);
        states.set(updateId, {
          ...existing,
          key,
          updateId,
          ...(existing?.request ? {} : attrs?.acceptedRequest ? { request: attrs.acceptedRequest } : {}),
          stage: Math.max(existing?.stage ?? admittedStage, acceptedStage),
          acceptedEventId: Number(event.eventId),
        });
      } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
        const attrs = event.workflowExecutionUpdateRejectedEventAttributes;
        const updateId = String(attrs?.protocolInstanceId ?? '');
        if (!updateId) continue;
        states.set(updateId, {
          ...states.get(updateId),
          key,
          updateId,
          stage: completedStage,
          rejection: attrs?.failure ?? { message: 'Workflow update was rejected' },
        });
      } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
        const attrs = event.workflowExecutionUpdateCompletedEventAttributes;
        const updateId = String(attrs?.meta?.updateId ?? '');
        if (!updateId) continue;
        states.set(updateId, {
          ...states.get(updateId),
          key,
          updateId,
          stage: completedStage,
          acceptedEventId: Number(attrs?.acceptedEventId ?? states.get(updateId)?.acceptedEventId ?? 0),
          ...(attrs?.outcome ? { outcome: attrs.outcome } : {}),
        });
      }
    }

    for (const state of workflowUpdateValuesForWorkflow(this.host.workflowUpdates, key)) {
      if (state.updateId === excludeUpdateId) continue;
      const existing = states.get(state.updateId);
      if (!existing || state.stage >= existing.stage) states.set(state.updateId, { ...existing, ...state });
    }

    let total = 0;
    let inFlight = 0;
    let payloadBytes = 0;
    for (const state of states.values()) {
      if (state.rejection) continue;
      if (state.stage < admittedStage) continue;
      total++;
      if (state.stage >= completedStage) continue;
      if (state.admissionOrigin !== temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY) {
        inFlight++;
      }
      const updateIdBytes = Buffer.byteLength(state.updateId, 'utf8');
      payloadBytes += updateIdBytes * 2;
      payloadBytes += workflowUpdateSerializationContextSize(state.request);
      if (state.stage === admittedStage && state.requestPayloadInRegistry && state.request) {
        payloadBytes += workflowUpdateRequestRegistrySize(state.request);
      }
    }
    return { total, inFlight, payloadBytes };
  }

  checkWorkflowUpdateAdmissionLimits(
    namespaceName: string,
    updateId: string,
    request: Temporal.api.update.v1.IRequest,
    usage: WorkflowUpdateUsage,
  ): void {
    const limits = this.workflowUpdateLimits(namespaceName);
    if (limits.maxInFlightUpdates > 0 && usage.inFlight >= limits.maxInFlightUpdates) {
      throw new RpcError(status.RESOURCE_EXHAUSTED,
        `limit on number of concurrent in-flight updates has been reached (${limits.maxInFlightUpdates})`);
    }
    if (limits.maxTotalUpdates > 0 && usage.total >= limits.maxTotalUpdates) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `The limit on the total number of distinct updates in this workflow has been reached (${limits.maxTotalUpdates}). ` +
        "Make sure any duplicate updates share an Update ID so the server can deduplicate them, and consider rejecting updates that you aren't going to process");
    }
    if (limits.maxInFlightUpdatePayloads > 0) {
      let requestBytes: number;
      try {
        requestBytes = temporal.api.update.v1.Request.encode(request).finish().byteLength;
      } catch (error) {
        throw new RpcError(status.INVALID_ARGUMENT, `Workflow Update request could not be encoded: ${String(error)}`);
      }
      const updateIdBytes = Buffer.byteLength(updateId, 'utf8');
      if (usage.payloadBytes + requestBytes + updateIdBytes * 2 >= limits.maxInFlightUpdatePayloads) {
        throw new RpcError(status.RESOURCE_EXHAUSTED,
          `limit on total payload size of in-flight updates has been reached (${limits.maxInFlightUpdatePayloads} bytes)`);
      }
    }
  }

  workflowTaskContinueAsNewReasons(
    key: WorkflowKey,
    workflow: WorkflowRecord,
    eventId: number,
    history: readonly Uint8Array[],
    namespaceName: string,
  ): temporalProtoTypes.api.enums.v1.SuggestContinueAsNewReason[] {
    const reasons: temporalProtoTypes.api.enums.v1.SuggestContinueAsNewReason[] = [];
    const historyLimits = this.host.workflowTaskCompletionPaginationConfigProvider
      .historyLimitsForNamespace(namespaceName);
    const historySizeBytes = workflow.historySizeBytes ?? 0;
    if (historySizeBytes >= historyLimits.sizeSuggestContinueAsNewBytes) {
      reasons.push(temporal.api.enums.v1.SuggestContinueAsNewReason
        .SUGGEST_CONTINUE_AS_NEW_REASON_HISTORY_SIZE_TOO_LARGE);
    }
    if (eventId >= historyLimits.countSuggestContinueAsNew) {
      reasons.push(temporal.api.enums.v1.SuggestContinueAsNewReason
        .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_HISTORY_EVENTS);
    }

    const updateLimits = this.workflowUpdateLimits(namespaceName);
    if (updateLimits.maxTotalUpdates > 0 &&
      updateLimits.maxTotalUpdatesSuggestContinueAsNewThreshold > 0) {
      const threshold = Math.ceil(
        updateLimits.maxTotalUpdates * updateLimits.maxTotalUpdatesSuggestContinueAsNewThreshold,
      );
      if (threshold > 0 && this.workflowUpdateUsage(history, key).total >= threshold) {
        reasons.push(temporal.api.enums.v1.SuggestContinueAsNewReason
          .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES);
      }
    }
    return reasons;
  }

  workflowUpdateState(
    history: Uint8Array[],
    updateId: string,
    key: WorkflowKey,
    committedOnly = false,
  ): WorkflowUpdateState | undefined {
    return workflowUpdateStateFromHistory(
      history,
      updateId,
      key,
      this.host.workflowUpdates.get(this.workflowUpdateKey(key, updateId)),
      committedOnly,
    );
  }

  pendingWorkflowUpdateMessages(
    key: WorkflowKey,
    history: Uint8Array[],
    taskToken: string,
    sequencingEventId: number,
    useRecoveredStateOnly = false,
  ): Array<ProtoMessage<Temporal.api.protocol.v1.IMessage>> {
    return pendingWorkflowUpdateMessages(this.host.workflowUpdates, key, history, taskToken, sequencingEventId, useRecoveredStateOnly);
  }

  applyWorkflowUpdateMessages(
    messages: WorkflowProtocolMessage[],
    history: Uint8Array[],
    firstEventId: number,
    key: WorkflowKey,
    workflowUpdateHistoryIndex?: WorkflowUpdateHistoryIndex,
    taskSequencingEventId?: number,
  ): { events: Uint8Array[]; rejectedUpdateIds: string[] } {
    return applyWorkflowUpdateMessages(
      this.host.workflowUpdates, messages, history, firstEventId, key, workflowUpdateHistoryIndex, taskSequencingEventId,
    );
  }

  hasWorkflowUpdateAfterStartedTask(
    key: WorkflowKey,
    startedEventId: number,
    taskToken: string,
    history: readonly Uint8Array[],
    workflowUpdateHistoryIndex?: WorkflowUpdateHistoryIndexProvider,
  ): boolean {
    return hasWorkflowUpdateAfterStartedTask(
      this.host.workflowUpdates, key, startedEventId, taskToken, history, workflowUpdateHistoryIndex,
    );
  }

  async rejectUnprocessedWorkflowUpdates(key: WorkflowKey, taskToken: string): Promise<void> {
    if (!this.hasUnprocessedWorkflowUpdateForTask(key, taskToken)) return;
    const record = await this.host.asyncStore.getWorkflow(key);
    const history = record ? await this.host.asyncStore.listHistory(key) : undefined;
    const rejectedUpdateIds = rejectUnprocessedWorkflowUpdates(this.host.workflowUpdates, key, taskToken, history);
    await this.discardWorkflowUpdateCallbackDeliveries(key, rejectedUpdateIds);
  }

  async discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateIds: string[]): Promise<void> {
    for (const updateId of new Set(updateIds)) {
      await this.host.asyncStore.discardWorkflowUpdateCallbackDeliveries(key, updateId);
    }
  }

  hasUnprocessedWorkflowUpdateForTask(key: WorkflowKey, taskToken: string): boolean {
    for (const state of workflowUpdateValuesForWorkflow(this.host.workflowUpdates, key)) {
      if (state.sentTaskToken === taskToken &&
        state.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
          .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED) return true;
    }
    return false;
  }

  discardUnacceptedWorkflowUpdates(key: WorkflowKey): void {
    discardUnacceptedWorkflowUpdates(this.host.workflowUpdates, key);
    this.host.speculativeWorkflowTasks.delete(this.host.workflowExecutionKey(key));
  }

  private finishWorkflowUpdateWait(key: WorkflowKey, updateId: string): void {
    finishWorkflowUpdateWait(this.host.workflowUpdates, key, updateId);
  }
}

function workflowUpdateRequestRegistrySize(request: Temporal.api.update.v1.IRequest): number {
  const value = temporal.api.update.v1.Request.encode(request).finish();
  return temporalProtoRoot.google.protobuf.Any.encode({
    type_url: 'type.googleapis.com/temporal.api.update.v1.Request',
    value,
  }).finish().byteLength;
}

function adjustWorkflowUpdateUsage(
  usage: WorkflowUpdateUsage,
  updateId: string,
  state: CachedWorkflowUpdateHistoryUsageState,
  direction: -1 | 1,
): void {
  if (state.rejected) return;
  usage.total += direction;
  if (state.stage !== 'completed') {
    if (state.admissionOrigin !== temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY) {
      usage.inFlight += direction;
    }
    usage.payloadBytes += direction * Buffer.byteLength(updateId, 'utf8') * 2;
    usage.payloadBytes += direction * (state.serializationContextBytes ?? 0);
  }
  if (state.stage === 'admitted') {
    usage.payloadBytes += direction * state.requestPayloadBytes;
  }
}
