import type { temporal as Temporal } from '@temporalio/proto';
import type { WorkflowKey } from '../domain.js';
import { temporal } from '../temporal-proto.js';
import { EventType, decodeHistoryEvent, historyEventType } from './events.js';

type UpdateRequest = Temporal.api.update.v1.IRequest;
/** An Update's outcome; null or undefined when a decoded completion event lacks one. */
type UpdateOutcome = Temporal.api.update.v1.IOutcome | null | undefined;
type UpdateRejection = Temporal.api.failure.v1.IFailure;

/** Temporal retains this context separately from the request after acceptance. */
export function workflowUpdateSerializationContextSize(request: UpdateRequest | null | undefined): number {
  const context = request?.propagatedNexusSerializationContext;
  return context ? temporal.api.nexus.v1.PropagatedSerializationContext.encode(context).finish().byteLength : 0;
}

export interface WorkflowUpdateState {
  key: WorkflowKey;
  updateId: string;
  request?: UpdateRequest;
  /** True while this service retains the request in its Update registry. */
  requestPayloadInRegistry?: boolean;
  admittedEventId?: number;
  admittedAt?: number;
  admissionOrigin?: number;
  stage: number;
  acceptedEventId?: number;
  outcome?: UpdateOutcome;
  rejection?: UpdateRejection;
  provisionalLifecycle?: WorkflowUpdateLifecycleSnapshot;
  requestedAfterStartedEventId?: number;
  requestedAfterTaskToken?: string;
  sentTaskToken?: string;
  sentSequencingEventId?: number;
  waiters?: number;
  preRegisteredWaiter?: boolean;
}

function workflowExecutionStorageKey(key: WorkflowKey): string {
  return JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
}

function sameWorkflowExecution(left: WorkflowKey, right: WorkflowKey): boolean {
  return left.namespaceId === right.namespaceId && left.workflowId === right.workflowId && left.runId === right.runId;
}

/** Stores every lifecycle state while indexing entries by workflow execution for scoped reads. */
export class WorkflowUpdateStateMap extends Map<string, WorkflowUpdateState> {
  private readonly storageKeysByExecution = new Map<string, Set<string>>();

  override set(storageKey: string, state: WorkflowUpdateState): this {
    const previous = super.get(storageKey);
    if (previous && !sameWorkflowExecution(previous.key, state.key)) {
      this.removeFromExecutionIndex(storageKey, previous.key);
    }
    super.set(storageKey, state);
    this.addToExecutionIndex(storageKey, state.key);
    return this;
  }

  override delete(storageKey: string): boolean {
    const previous = super.get(storageKey);
    const deleted = super.delete(storageKey);
    if (deleted && previous) this.removeFromExecutionIndex(storageKey, previous.key);
    return deleted;
  }

  override clear(): void {
    super.clear();
    this.storageKeysByExecution.clear();
  }

  *entriesForWorkflow(key: WorkflowKey): IterableIterator<[string, WorkflowUpdateState]> {
    const executionKey = workflowExecutionStorageKey(key);
    const storageKeys = this.storageKeysByExecution.get(executionKey);
    if (!storageKeys) return;
    for (const storageKey of storageKeys) {
      const state = super.get(storageKey);
      if (state && sameWorkflowExecution(state.key, key)) yield [storageKey, state];
      else storageKeys.delete(storageKey);
    }
    if (storageKeys.size === 0) this.storageKeysByExecution.delete(executionKey);
  }

  *valuesForWorkflow(key: WorkflowKey): IterableIterator<WorkflowUpdateState> {
    for (const [, state] of this.entriesForWorkflow(key)) yield state;
  }

  private addToExecutionIndex(storageKey: string, key: WorkflowKey): void {
    const executionKey = workflowExecutionStorageKey(key);
    const storageKeys = this.storageKeysByExecution.get(executionKey) ?? new Set<string>();
    storageKeys.add(storageKey);
    this.storageKeysByExecution.set(executionKey, storageKeys);
  }

  private removeFromExecutionIndex(storageKey: string, key: WorkflowKey): void {
    const executionKey = workflowExecutionStorageKey(key);
    const storageKeys = this.storageKeysByExecution.get(executionKey);
    storageKeys?.delete(storageKey);
    if (storageKeys?.size === 0) this.storageKeysByExecution.delete(executionKey);
  }
}

export function* workflowUpdateEntriesForWorkflow(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
): IterableIterator<[string, WorkflowUpdateState]> {
  if (workflowUpdates instanceof WorkflowUpdateStateMap) {
    yield* workflowUpdates.entriesForWorkflow(key);
    return;
  }
  for (const [storageKey, state] of workflowUpdates) {
    if (sameWorkflowExecution(state.key, key)) yield [storageKey, state];
  }
}

export function* workflowUpdateValuesForWorkflow(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
): IterableIterator<WorkflowUpdateState> {
  for (const [, state] of workflowUpdateEntriesForWorkflow(workflowUpdates, key)) yield state;
}

export interface WorkflowUpdateLifecycleSnapshot {
  stage: number;
  acceptedEventId?: number;
  outcome?: UpdateOutcome;
  rejection?: UpdateRejection;
}

export interface WorkflowUpdateSnapshot {
  states: Map<string, WorkflowUpdateState>;
}

function workflowUpdateLifecycleSnapshot(state: WorkflowUpdateState): WorkflowUpdateLifecycleSnapshot {
  return {
    stage: state.stage,
    ...(state.acceptedEventId === undefined ? {} : { acceptedEventId: state.acceptedEventId }),
    ...(state.outcome === undefined ? {} : { outcome: state.outcome }),
    ...(state.rejection === undefined ? {} : { rejection: state.rejection }),
  };
}

export function markWorkflowUpdateStateProvisional(state: WorkflowUpdateState): WorkflowUpdateState {
  return {
    ...state,
    provisionalLifecycle: state.provisionalLifecycle ?? workflowUpdateLifecycleSnapshot(state),
  };
}

export function committedWorkflowUpdateState(state: WorkflowUpdateState): WorkflowUpdateState {
  const { provisionalLifecycle, stage: _stage, acceptedEventId: _acceptedEventId,
    outcome: _outcome, rejection: _rejection, ...stable } = state;
  return provisionalLifecycle
    ? { ...stable, ...provisionalLifecycle }
    : { ...state };
}

export function finalizeWorkflowUpdateState(state: WorkflowUpdateState): WorkflowUpdateState {
  const { provisionalLifecycle: _provisionalLifecycle, ...committed } = state;
  return committed;
}

function timestampMilliseconds(value: { seconds?: unknown; nanos?: number | null } | null | undefined): number {
  return Number(value?.seconds ?? 0) * 1000 + Number(value?.nanos ?? 0) / 1_000_000;
}

export function workflowUpdateStateFromHistory(
  history: Uint8Array[],
  updateId: string,
  key: WorkflowKey,
  stored?: WorkflowUpdateState,
  committedOnly = false,
): WorkflowUpdateState | undefined {
  let state: WorkflowUpdateState | undefined = stored
    ? committedOnly ? committedWorkflowUpdateState(stored) : { ...stored }
    : undefined;
  for (const data of history) {
    const eventType = historyEventType(data);
    if (eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED &&
      eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED &&
      eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED &&
      eventType !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) continue;
    const event = decodeHistoryEvent(data);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) {
      const attrs = event.workflowExecutionUpdateAdmittedEventAttributes;
      const request = attrs?.request;
      if (request?.meta?.updateId === updateId) {
        state ??= {
          key,
          updateId,
          request,
          stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
        };
        state.admittedEventId = Number(event.eventId);
        state.admittedAt = timestampMilliseconds(event.eventTime);
        state.admissionOrigin = Number(attrs?.origin ??
          temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_UNSPECIFIED);
        if (!state.request) state.request = request;
      }
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) {
      const attrs = event.workflowExecutionUpdateAcceptedEventAttributes;
      if (attrs?.protocolInstanceId === updateId) {
        state ??= {
          key,
          updateId,
          admittedAt: timestampMilliseconds(event.eventTime),
          stage: 1,
          ...(attrs.acceptedRequest ? { request: attrs.acceptedRequest } : {}),
        };
        if (!state.request && attrs.acceptedRequest) state.request = attrs.acceptedRequest;
        state.stage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
        state.acceptedEventId = Number(event.eventId);
      }
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
      const attrs = event.workflowExecutionUpdateRejectedEventAttributes;
      if (attrs?.protocolInstanceId === updateId) {
        state ??= {
          key,
          updateId,
          stage: 1,
          ...(attrs.rejectedRequest ? { request: attrs.rejectedRequest } : {}),
        };
        state.stage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
        state.rejection = attrs.failure ?? { message: 'Workflow update was rejected' };
      }
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
      const attrs = event.workflowExecutionUpdateCompletedEventAttributes;
      if (attrs?.meta?.updateId === updateId) {
        state ??= { key, updateId, request: { meta: attrs.meta }, stage: 1 };
        state.stage = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
        state.acceptedEventId = Number(attrs.acceptedEventId ?? state.acceptedEventId ?? 0);
        state.outcome = attrs.outcome;
      }
    }
  }
  return state;
}

export function restoreWorkflowUpdateStates(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
  snapshot: WorkflowUpdateSnapshot,
  admittedStage: number,
): void {
  for (const [storageKey, state] of workflowUpdateEntriesForWorkflow(workflowUpdates, key)) {
    if (snapshot.states.has(storageKey)) continue;
    const {
      acceptedEventId: _acceptedEventId,
      outcome: _outcome,
      rejection: _rejection,
      provisionalLifecycle: _provisionalLifecycle,
      sentTaskToken: _sentTaskToken,
      ...pending
    } = state;
    workflowUpdates.set(storageKey, { ...pending, stage: admittedStage });
  }
  for (const [storageKey, state] of snapshot.states) {
    const current = workflowUpdates.get(storageKey);
    const restored = { ...state };
    if (current) {
      if (current.waiters === undefined) delete restored.waiters;
      else restored.waiters = current.waiters;
      if (current.preRegisteredWaiter === undefined) delete restored.preRegisteredWaiter;
      else restored.preRegisteredWaiter = current.preRegisteredWaiter;
    }
    workflowUpdates.set(storageKey, restored);
  }
}
