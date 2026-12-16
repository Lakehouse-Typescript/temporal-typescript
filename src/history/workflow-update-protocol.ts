import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import type { WorkflowKey } from '../domain.js';
import { temporal } from '../temporal-proto.js';
import { RpcError } from '../transport/grpc.js';
import type { ProtoMessage } from '../transport/proto-types.js';
import { EventType, eventAttributes, historyEvent, historyEventId, historyEventType } from './events.js';
import {
  markWorkflowUpdateStateProvisional,
  workflowUpdateEntriesForWorkflow,
  workflowUpdateStateFromHistory,
  workflowUpdateValuesForWorkflow,
  type WorkflowUpdateState,
} from './workflow-update-state.js';

type UpdateRequest = Temporal.api.update.v1.IRequest;

export interface WorkflowUpdateHistoryIndex {
  eventsByUpdateId: Map<string, Uint8Array[]>;
  admittedUpdateIds: string[];
  admittedEventIdsByUpdateId: Map<string, number[]>;
  admittedUpdateIdSet: Set<string>;
}

export type WorkflowUpdateHistoryIndexProvider = WorkflowUpdateHistoryIndex | (() => WorkflowUpdateHistoryIndex);

/** Indexes Update events once so lifecycle checks touch only events for the requested Update. */
export function indexWorkflowUpdateHistory(history: readonly Uint8Array[]): WorkflowUpdateHistoryIndex {
  const index: WorkflowUpdateHistoryIndex = {
    eventsByUpdateId: new Map(),
    admittedUpdateIds: [],
    admittedEventIdsByUpdateId: new Map(),
    admittedUpdateIdSet: new Set(),
  };
  for (const data of history) appendIndexedWorkflowUpdateEvent(index, data);
  return index;
}

function appendIndexedWorkflowUpdateEvent(index: WorkflowUpdateHistoryIndex, data: Uint8Array): void {
  let updateId: string | undefined;
  let admitted = false;
  switch (historyEventType(data)) {
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED: {
      const request = eventAttributes(data, 'workflowExecutionUpdateAdmittedEventAttributes')?.request;
      updateId = typeof request?.meta?.updateId === 'string' ? request.meta.updateId : undefined;
      admitted = Boolean(request);
      break;
    }
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED:
      updateId = eventAttributes(data, 'workflowExecutionUpdateAcceptedEventAttributes')?.protocolInstanceId ?? undefined;
      break;
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED:
      updateId = eventAttributes(data, 'workflowExecutionUpdateRejectedEventAttributes')?.protocolInstanceId ?? undefined;
      break;
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED:
      updateId = eventAttributes(data, 'workflowExecutionUpdateCompletedEventAttributes')?.meta?.updateId ?? undefined;
      break;
    default:
      return;
  }
  if (typeof updateId !== 'string' || updateId.length === 0) return;
  const events = index.eventsByUpdateId.get(updateId) ?? [];
  events.push(data);
  index.eventsByUpdateId.set(updateId, events);
  if (!admitted) return;
  const eventIds = index.admittedEventIdsByUpdateId.get(updateId) ?? [];
  eventIds.push(historyEventId(data));
  index.admittedEventIdsByUpdateId.set(updateId, eventIds);
  if (!index.admittedUpdateIdSet.has(updateId)) {
    index.admittedUpdateIdSet.add(updateId);
    index.admittedUpdateIds.push(updateId);
  }
}

/** The fields of a worker's protocol message (`temporal.api.protocol.v1.Message`) that the Update protocol reads. */
export interface WorkflowProtocolMessage {
  protocolInstanceId?: string | null | undefined;
  /** protobufjs decodes the Any's type URL as `type_url`; the camel-case `typeUrl` is read as well. */
  body?: {
    type_url?: string | null | undefined;
    typeUrl?: string | null | undefined;
    value?: Uint8Array | null | undefined;
  } | null | undefined;
}

export function workflowUpdateStorageKey(key: WorkflowKey, updateId: string): string {
  return JSON.stringify([key.namespaceId, key.workflowId, key.runId, updateId]);
}

export function workflowProtocolMessageTypeUrl(message: WorkflowProtocolMessage | undefined): string {
  return String(message?.body?.type_url ?? message?.body?.typeUrl ?? '');
}

function validateUpdateRequestCorrelation(
  updateId: string,
  state: WorkflowUpdateState,
  messageId: unknown,
  sequencingEventId: unknown,
  request: UpdateRequest | null | undefined,
  messageKind: 'acceptance' | 'rejection',
  taskSequencingEventId?: number,
): void {
  const expectedMessageId = `${updateId}/request`;
  const expectedSequencingEventId = Number(state.admittedEventId ?? taskSequencingEventId ?? state.sentSequencingEventId ?? 0);
  const actualSequencingEventId = Number(sequencingEventId ?? 0);
  if (String(messageId ?? '') !== expectedMessageId ||
    !Number.isSafeInteger(actualSequencingEventId) || actualSequencingEventId !== expectedSequencingEventId ||
    (request != null && String(request.meta?.updateId ?? '') !== updateId)) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `Workflow Update ${messageKind} does not match its admitted request`);
  }
}

function decodeUpdateProtocolMessage<T>(
  message: WorkflowProtocolMessage,
  messageKind: 'acceptance' | 'rejection' | 'response',
  decode: (value: Uint8Array) => T,
): T {
  const value = message.body?.value;
  if (!(value instanceof Uint8Array)) {
    throw new RpcError(status.INVALID_ARGUMENT, `Workflow Update ${messageKind} body must contain bytes`);
  }
  try {
    return decode(value);
  } catch (error) {
    const detail = error instanceof Error ? error.message : 'invalid protobuf payload';
    throw new RpcError(status.INVALID_ARGUMENT, `Workflow Update ${messageKind} body is malformed: ${detail}`);
  }
}

function resurrectAdmittedWorkflowUpdate(
  updateId: string,
  request: UpdateRequest,
  sequencingEventId: unknown,
  key: WorkflowKey,
): WorkflowUpdateState & { request: UpdateRequest } {
  if (String(request.meta?.updateId ?? '') !== updateId) {
    throw new RpcError(status.INVALID_ARGUMENT,
      'Resurrected Workflow Update request ID does not match its protocol instance ID');
  }
  const sentSequencingEventId = Number(sequencingEventId ?? 0);
  if (!Number.isSafeInteger(sentSequencingEventId) || sentSequencingEventId < 0) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Resurrected Workflow Update sequence ID is invalid');
  }
  return {
    key,
    updateId,
    request,
    requestPayloadInRegistry: true,
    ...(sentSequencingEventId > 0 ? { sentSequencingEventId } : {}),
    admittedAt: Date.now(),
    stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
  };
}

export function pendingWorkflowUpdateMessages(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
  history: Uint8Array[],
  taskToken: string,
  sequencingEventId: number,
  useRecoveredStateOnly = false,
): Array<ProtoMessage<Temporal.api.protocol.v1.IMessage>> {
  const candidates = new Map<string, WorkflowUpdateState>();
  const historyIndex = useRecoveredStateOnly ? undefined : indexWorkflowUpdateHistory(history);
  const reconstructedStates = new Map<string, WorkflowUpdateState | undefined>();
  const stateFromIndexedHistory = (updateId: string): WorkflowUpdateState | undefined => {
    if (reconstructedStates.has(updateId)) return reconstructedStates.get(updateId);
    const state = workflowUpdateStateFromHistory(
      historyIndex!.eventsByUpdateId.get(updateId) ?? [], updateId, key,
      workflowUpdates.get(workflowUpdateStorageKey(key, updateId)),
    );
    reconstructedStates.set(updateId, state);
    return state;
  };
  if (!useRecoveredStateOnly) {
    for (const updateId of historyIndex!.admittedUpdateIds) {
      const state = stateFromIndexedHistory(updateId);
      if (state?.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED &&
        state.request) {
        candidates.set(updateId, state);
      }
    }
  }
  for (const state of workflowUpdateValuesForWorkflow(workflowUpdates, key)) {
    if (state.stage !== temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED ||
      !state.request) continue;
    const current = useRecoveredStateOnly
      ? state
      : stateFromIndexedHistory(state.updateId);
    if (current?.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED &&
      current.request) {
      candidates.set(state.updateId, current);
    }
  }
  const messages: Array<ProtoMessage<Temporal.api.protocol.v1.IMessage>> = [];
  const orderedCandidates = [...candidates.values()].sort((left, right) =>
    (left.admittedAt ?? 0) - (right.admittedAt ?? 0));
  for (const state of orderedCandidates) {
    // The worker receives a durable admission through history, using its event ID for sequencing.
    if (!state.request || state.admittedEventId !== undefined) continue;
    messages.push({
      id: `${state.updateId}/request`,
      protocolInstanceId: state.updateId,
      sequencingId: 'eventId',
      eventId: sequencingEventId,
      body: {
        type_url: 'type.googleapis.com/temporal.api.update.v1.Request',
        value: temporal.api.update.v1.Request.encode(state.request).finish(),
      },
    });
    workflowUpdates.set(workflowUpdateStorageKey(key, state.updateId), {
      ...state, sentTaskToken: taskToken, sentSequencingEventId: sequencingEventId,
    });
  }
  return messages;
}

export function applyWorkflowUpdateMessages(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  messages: WorkflowProtocolMessage[],
  history: Uint8Array[],
  firstEventId: number,
  key: WorkflowKey,
  workflowUpdateHistoryIndex?: WorkflowUpdateHistoryIndex,
  taskSequencingEventId?: number,
): { events: Uint8Array[]; rejectedUpdateIds: string[] } {
  const events: Uint8Array[] = [];
  const rejectedUpdateIds: string[] = [];
  let eventId = firstEventId;
  let historyIndex = workflowUpdateHistoryIndex;
  for (const message of messages) {
    const typeUrl = workflowProtocolMessageTypeUrl(message);
    const protocolInstanceId = String(message.protocolInstanceId ?? '');
    if (!typeUrl.includes('temporal.api.update.v1.')) continue;
    if (!protocolInstanceId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Workflow Update protocol message instance ID is required');
    }
    const updateHistoryIndex = historyIndex ??= indexWorkflowUpdateHistory(history);
    if (typeUrl.endsWith('temporal.api.update.v1.Acceptance')) {
      const accepted = decodeUpdateProtocolMessage(message, 'acceptance', value =>
        temporal.api.update.v1.Acceptance.decode(value));
      let state = workflowUpdateStateFromHistory(
        updateHistoryIndex.eventsByUpdateId.get(protocolInstanceId) ?? [], protocolInstanceId, key,
        workflowUpdates.get(workflowUpdateStorageKey(key, protocolInstanceId)),
      );
      if ((!state?.request) && accepted.acceptedRequest) {
        const resurrected = resurrectAdmittedWorkflowUpdate(
          protocolInstanceId,
          accepted.acceptedRequest,
          accepted.acceptedRequestSequencingEventId,
          key,
        );
        const restoredState: WorkflowUpdateState = state === undefined
          ? resurrected
          : {
            ...resurrected,
            ...state,
            request: resurrected.request,
            ...(state.admittedEventId === undefined && resurrected.admittedEventId !== undefined
              ? { admittedEventId: resurrected.admittedEventId } : {}),
          };
        state = restoredState;
        workflowUpdates.set(workflowUpdateStorageKey(key, protocolInstanceId), restoredState);
      }
      if (!state?.request) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `Workflow Update acceptance references an unknown admitted request ${protocolInstanceId}`);
      }
      validateUpdateRequestCorrelation(
        protocolInstanceId,
        state,
        accepted.acceptedRequestMessageId,
        accepted.acceptedRequestSequencingEventId,
        accepted.acceptedRequest,
        'acceptance',
        taskSequencingEventId,
      );
      if (state.rejection) {
        throw new RpcError(status.INVALID_ARGUMENT, `Workflow Update ${protocolInstanceId} was already rejected`);
      }
      if (state.stage >= temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED) continue;
      const acceptedEventId = eventId;
      const acceptedEvent = historyEvent(eventId++, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
        'workflowExecutionUpdateAcceptedEventAttributes', {
          protocolInstanceId,
          acceptedRequestMessageId: accepted.acceptedRequestMessageId,
          acceptedRequestSequencingEventId: accepted.acceptedRequestSequencingEventId,
          ...(state.admittedEventId === undefined ? { acceptedRequest: state.request } : {}),
        });
      events.push(acceptedEvent);
      appendIndexedWorkflowUpdateEvent(updateHistoryIndex, acceptedEvent);
      workflowUpdates.set(workflowUpdateStorageKey(key, protocolInstanceId), {
        ...markWorkflowUpdateStateProvisional(state),
        stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
        acceptedEventId,
      });
    } else if (typeUrl.endsWith('temporal.api.update.v1.Rejection')) {
      let state = workflowUpdateStateFromHistory(
        updateHistoryIndex.eventsByUpdateId.get(protocolInstanceId) ?? [], protocolInstanceId, key,
        workflowUpdates.get(workflowUpdateStorageKey(key, protocolInstanceId)),
      );
      const rejected = decodeUpdateProtocolMessage(message, 'rejection', value =>
        temporal.api.update.v1.Rejection.decode(value));
      if ((!state?.request) && rejected.rejectedRequest) {
        const resurrected = resurrectAdmittedWorkflowUpdate(
          protocolInstanceId,
          rejected.rejectedRequest,
          rejected.rejectedRequestSequencingEventId,
          key,
        );
        const restoredState: WorkflowUpdateState = state === undefined
          ? resurrected
          : {
            ...resurrected,
            ...state,
            request: resurrected.request,
            ...(state.admittedEventId === undefined && resurrected.admittedEventId !== undefined
              ? { admittedEventId: resurrected.admittedEventId } : {}),
          };
        state = restoredState;
        workflowUpdates.set(workflowUpdateStorageKey(key, protocolInstanceId), restoredState);
      }
      if (!state?.request) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `Workflow Update rejection references an unknown admitted request ${protocolInstanceId}`);
      }
      validateUpdateRequestCorrelation(
        protocolInstanceId,
        state,
        rejected.rejectedRequestMessageId,
        rejected.rejectedRequestSequencingEventId,
        rejected.rejectedRequest,
        'rejection',
        taskSequencingEventId,
      );
      if (state.stage >= temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED) {
        if (state.rejection) continue;
        throw new RpcError(status.INVALID_ARGUMENT, `Accepted Workflow Update ${protocolInstanceId} cannot be rejected`);
      }
      const rejectedState: WorkflowUpdateState = {
        ...markWorkflowUpdateStateProvisional(state),
        stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
        rejection: rejected.failure ?? { message: 'Workflow update was rejected' },
      };
      const storageKey = workflowUpdateStorageKey(key, protocolInstanceId);
      if ((state.waiters ?? 0) > 0) workflowUpdates.set(storageKey, rejectedState);
      else workflowUpdates.delete(storageKey);
      rejectedUpdateIds.push(protocolInstanceId);
    } else if (typeUrl.endsWith('temporal.api.update.v1.Response')) {
      const response = decodeUpdateProtocolMessage(message, 'response', value =>
        temporal.api.update.v1.Response.decode(value));
      if (!response.meta?.updateId) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Workflow Update response meta.updateId is required');
      }
      if (response.meta.updateId !== protocolInstanceId) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'Workflow Update response ID does not match its protocol instance ID');
      }
      if (response.outcome == null) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Workflow Update response outcome is required');
      }
      const state = workflowUpdateStateFromHistory(
        updateHistoryIndex.eventsByUpdateId.get(protocolInstanceId) ?? [], protocolInstanceId, key,
        workflowUpdates.get(workflowUpdateStorageKey(key, protocolInstanceId)),
      );
      if (!state?.request ||
        state.stage < temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `Workflow Update response references an update that has not been accepted ${protocolInstanceId}`);
      }
      if (state.rejection) {
        throw new RpcError(status.INVALID_ARGUMENT, `Rejected Workflow Update ${protocolInstanceId} cannot complete`);
      }
      if (state.stage >= temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED) continue;
      const responseMeta = { ...response.meta, updateId: protocolInstanceId };
      const completedEvent = historyEvent(eventId++, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
        'workflowExecutionUpdateCompletedEventAttributes', {
          meta: responseMeta,
          acceptedEventId: state.acceptedEventId,
          outcome: response.outcome,
        });
      events.push(completedEvent);
      appendIndexedWorkflowUpdateEvent(updateHistoryIndex, completedEvent);
      workflowUpdates.set(workflowUpdateStorageKey(key, protocolInstanceId), {
        ...markWorkflowUpdateStateProvisional(state),
        stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
        ...(response.outcome ? { outcome: response.outcome } : {}),
      });
    } else {
      throw new RpcError(status.INVALID_ARGUMENT, `Unsupported Workflow Update protocol message type ${typeUrl}`);
    }
  }
  return { events, rejectedUpdateIds };
}

export function hasWorkflowUpdateAfterStartedTask(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
  startedEventId: number,
  taskToken: string,
  history: readonly Uint8Array[],
  workflowUpdateHistoryIndex?: WorkflowUpdateHistoryIndexProvider,
): boolean {
  for (const state of workflowUpdateValuesForWorkflow(workflowUpdates, key)) {
    if (state.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED &&
      (state.requestedAfterStartedEventId === startedEventId || state.requestedAfterTaskToken === taskToken)) return true;
  }
  const historyIndex = typeof workflowUpdateHistoryIndex === 'function'
    ? workflowUpdateHistoryIndex()
    : workflowUpdateHistoryIndex ?? indexWorkflowUpdateHistory(history);
  for (const updateId of historyIndex.admittedUpdateIds) {
    if (!(historyIndex.admittedEventIdsByUpdateId.get(updateId) ?? []).some(eventId => eventId > startedEventId)) continue;
    const state = workflowUpdateStateFromHistory(
      historyIndex.eventsByUpdateId.get(updateId) ?? [], updateId, key,
      workflowUpdates.get(workflowUpdateStorageKey(key, updateId)),
    );
    if (state?.stage === temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED &&
      state.request) return true;
  }
  return false;
}

export function rejectUnprocessedWorkflowUpdates(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
  taskToken: string,
  history?: Uint8Array[],
): string[] {
  const rejectedUpdateIds: string[] = [];
  let historyIndex: WorkflowUpdateHistoryIndex | undefined;
  for (const [storageKey, state] of workflowUpdateEntriesForWorkflow(workflowUpdates, key)) {
    if (state.sentTaskToken !== taskToken ||
      state.stage !== temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED) continue;
    if (history && !historyIndex) historyIndex = indexWorkflowUpdateHistory(history);
    const committed = historyIndex
      ? workflowUpdateStateFromHistory(historyIndex.eventsByUpdateId.get(state.updateId) ?? [], state.updateId, key, state, true)
      : state;
    if (committed?.stage !== temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED) continue;
    const failure = { message: 'The workflow worker did not process the update request' };
    const rejected: WorkflowUpdateState = {
      ...state,
      stage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
      rejection: failure,
    };
    if ((state.waiters ?? 0) > 0) workflowUpdates.set(storageKey, rejected);
    else workflowUpdates.delete(storageKey);
    rejectedUpdateIds.push(state.updateId);
  }
  return rejectedUpdateIds;
}

export function discardUnacceptedWorkflowUpdates(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
): void {
  for (const [storageKey, state] of workflowUpdateEntriesForWorkflow(workflowUpdates, key)) {
    if (state.stage < temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED) {
      workflowUpdates.delete(storageKey);
    }
  }
}

export function finishWorkflowUpdateWait(
  workflowUpdates: Map<string, WorkflowUpdateState>,
  key: WorkflowKey,
  updateId: string,
): void {
  const storageKey = workflowUpdateStorageKey(key, updateId);
  const state = workflowUpdates.get(storageKey);
  if (!state) return;
  const remainingWaiters = Math.max(0, (state.waiters ?? 0) - 1);
  if ((state.rejection && remainingWaiters === 0) ||
    state.stage >= temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED) {
    workflowUpdates.delete(storageKey);
    return;
  }
  const { waiters: _waiters, ...withoutWaiters } = state;
  workflowUpdates.set(storageKey, remainingWaiters > 0 ? { ...withoutWaiters, waiters: remainingWaiters } : withoutWaiters);
}
