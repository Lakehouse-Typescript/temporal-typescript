import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import type { WorkflowRecord, WorkflowStatus } from '../../domain.js';
import { eventAttributes, EventType, historyEventId } from '../events.js';
import { RpcError } from '../../transport/grpc.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import { historyEventType } from '../workflow-service-helpers.js';
import { syntheticWorkflowTypes } from '../../chasm/archetypes.js';

/**
 * Pure helpers over a workflow's History for Nexus operations: locating an operation's scheduled,
 * started, cancel-requested and terminal events by scheduled event ID, shaping the
 * `NexusOperationFailure` wrapper recorded on terminal events, classifying handler failures as
 * retryable, and encoding/decoding the completion token handed to Nexus handlers as their callback
 * credential. Shared by `NexusService` and the workflow command, reset and standalone-operation paths
 * that stay in `TemporalWorkflowService`.
 *
 * Invariants:
 * - A Nexus operation is identified within a run by its NEXUS_OPERATION_SCHEDULED event ID; every
 *   later event of the operation carries that ID in `scheduledEventId`.
 * - An operation is closed once any COMPLETED / FAILED / CANCELED / TIMED_OUT event names it; nothing
 *   is recorded for it afterwards.
 * - Completion tokens are either a bare task token (legacy) or `nexus-completion-v1.` + base64url JSON
 *   binding the task token to the operation's request ID; callbacks are only accepted when the bound
 *   request ID matches the scheduled operation.
 */

/** Synthetic workflow type of the internal run that backs an inbound Nexus HTTP request to a worker endpoint. */
export const internalNexusHttpWorkflowType = syntheticWorkflowTypes.internalNexusHttp;
export const internalNexusHttpWorkflowPrefix = '__temporal_nexus_http__/';
/** Synthetic workflow type of a standalone Nexus operation execution. */
export const standaloneNexusWorkflowType = syntheticWorkflowTypes.standaloneNexusOperation;
const standaloneNexusWorkflowPrefix = '__temporal_nexus_operation__/';
/**
 * Nexus header fields that carry the HTTP caller's callback URL, headers and links through the internal run's History.
 * A caller's own header must never be stored under a name with this prefix.
 */
export const internalNexusHttpFieldPrefix = '__temporal.internal.';
export const internalNexusHttpCallbackUrlField = `${internalNexusHttpFieldPrefix}callback-url`;
export const internalNexusHttpCallbackHeadersField = `${internalNexusHttpFieldPrefix}callback-headers`;
export const internalNexusHttpLinksField = `${internalNexusHttpFieldPrefix}links`;

/** The workflow ID under which the run of a standalone operation is stored. */
export function standaloneNexusWorkflowId(operationId: string): string {
  return `${standaloneNexusWorkflowPrefix}${Buffer.from(operationId).toString('base64url')}`;
}

export function standaloneNexusOperationId(record: Pick<WorkflowRecord, 'workflowId'>): string {
  return Buffer.from(record.workflowId.slice(standaloneNexusWorkflowPrefix.length), 'base64url').toString('utf8');
}

const nexusCompletionTokenPrefix = 'nexus-completion-v1.';

/** The attributes of an operation's NEXUS_OPERATION_SCHEDULED event. */
export type NexusOperationScheduledAttributes = Temporal.api.history.v1.INexusOperationScheduledEventAttributes;
/** The attributes of an operation's NEXUS_OPERATION_STARTED event. */
export type NexusOperationStartedAttributes = Temporal.api.history.v1.INexusOperationStartedEventAttributes;
/** A Temporal Failure as the Nexus code reads and builds it: int64 fields may be plain numbers. */
export type NexusFailure = ProtoMessage<Temporal.api.failure.v1.IFailure>;

/** Maximum total depth retained when a Nexus failure is stored or serialized. */
export const NEXUS_FAILURE_MAX_DEPTH = 64;

export function nexusCompletionToken(taskToken: string, requestId: string): string {
  if (!requestId) return taskToken;
  return `${nexusCompletionTokenPrefix}${Buffer.from(JSON.stringify({ taskToken, requestId })).toString('base64url')}`;
}

export function parseNexusCompletionToken(token: string): { taskToken: string; requestId?: string } {
  if (!token.startsWith(nexusCompletionTokenPrefix)) return { taskToken: token };
  try {
    const parsed: unknown = JSON.parse(Buffer.from(token.slice(nexusCompletionTokenPrefix.length), 'base64url').toString('utf8'));
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('invalid token payload');
    const payload = parsed as Record<string, unknown>;
    if (typeof payload.taskToken !== 'string' || !payload.taskToken ||
      (payload.requestId !== undefined && typeof payload.requestId !== 'string')) throw new Error('invalid token identity');
    return {
      taskToken: payload.taskToken,
      ...(typeof payload.requestId === 'string' ? { requestId: payload.requestId } : {}),
    };
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Nexus callback token is invalid');
  }
}

export function validateNexusCompletionTokenRequestId(token: string): void {
  if (!parseNexusCompletionToken(token).requestId) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Nexus callback token is invalid');
  }
}

export function nexusOperationScheduled(
  history: Uint8Array[],
  scheduledEventId: number,
): NexusOperationScheduledAttributes | null | undefined {
  const event = history.find(data => historyEventId(data) === scheduledEventId &&
    historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED);
  return event ? eventAttributes(event, 'nexusOperationScheduledEventAttributes') : undefined;
}

export function nexusOperationStarted(
  history: Uint8Array[],
  scheduledEventId: number,
): NexusOperationStartedAttributes | null | undefined {
  const event = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
    Number(eventAttributes(data, 'nexusOperationStartedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId);
  return event ? eventAttributes(event, 'nexusOperationStartedEventAttributes') : undefined;
}

export function nexusCancelRequested(
  history: Uint8Array[],
  scheduledEventId: number,
): { eventId: number; attributes: Temporal.api.history.v1.INexusOperationCancelRequestedEventAttributes } | undefined {
  const event = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED &&
    Number(eventAttributes(data, 'nexusOperationCancelRequestedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId);
  const attributes = event ? eventAttributes(event, 'nexusOperationCancelRequestedEventAttributes') : undefined;
  return event && attributes ? { eventId: historyEventId(event), attributes } : undefined;
}

export function nexusCancelRequestHasOutcome(history: Uint8Array[], scheduledEventId: number, requestedEventId: number): boolean {
  return history.some(data => {
    const type = historyEventType(data);
    if (type !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED &&
      type !== EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED) return false;
    const attributes = eventAttributes(data, type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED
      ? 'nexusOperationCancelRequestCompletedEventAttributes' : 'nexusOperationCancelRequestFailedEventAttributes');
    return Number(attributes?.scheduledEventId ?? 0) === scheduledEventId &&
      Number(attributes?.requestedEventId ?? 0) === requestedEventId;
  });
}

export function nexusOperationClosed(history: Uint8Array[], scheduledEventId: number): boolean {
  const terminalTypes = new Set([
    EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
    EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
    EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
    EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
  ]);
  return history.some(data => terminalTypes.has(historyEventType(data)) &&
    Number((eventAttributes(data, 'nexusOperationCompletedEventAttributes') ??
      eventAttributes(data, 'nexusOperationFailedEventAttributes') ??
      eventAttributes(data, 'nexusOperationCanceledEventAttributes') ??
      eventAttributes(data, 'nexusOperationTimedOutEventAttributes'))?.scheduledEventId ?? 0) === scheduledEventId);
}

export function nexusOperationFailure(
  scheduled: Pick<NexusOperationScheduledAttributes, 'endpoint' | 'service' | 'operation'>,
  scheduledEventId: number,
  cause: NexusFailure | undefined,
  started?: Pick<NexusOperationStartedAttributes, 'operationId' | 'operationToken'> | null,
): NexusFailure {
  const message = 'nexus operation completed unsuccessfully';
  const boundedCause = cause ? nexusFailureAtMostDepth(cause, NEXUS_FAILURE_MAX_DEPTH - 1) : undefined;
  return {
    message,
    ...(boundedCause ? { cause: boundedCause } : {}),
    nexusOperationExecutionFailureInfo: {
      scheduledEventId,
      endpoint: String(scheduled.endpoint ?? ''),
      service: String(scheduled.service ?? ''),
      operation: String(scheduled.operation ?? ''),
      operationId: String(started?.operationId ?? started?.operationToken ?? ''),
      operationToken: String(started?.operationToken ?? started?.operationId ?? ''),
    },
  };
}

/** A canceled operation always carries a cancellation failure as its cause. */
export function nexusCanceledFailure(cause: NexusFailure | undefined): NexusFailure {
  if (cause?.canceledFailureInfo) return cause;
  const fields = Object.fromEntries(Object.entries(cause ?? {}).filter(([key]) => !key.endsWith('FailureInfo') && key !== 'failureInfo'));
  return { ...fields, message: cause?.message ?? 'Nexus operation canceled', canceledFailureInfo: {} };
}

function nexusFailureAtMostDepth(failure: NexusFailure, maxDepth: number): NexusFailure {
  const { cause: firstCause, ...rootFields } = failure;
  const root: NexusFailure = { ...rootFields };
  let target = root;
  let current = firstCause;
  for (let depth = 1; current && depth < maxDepth; depth++) {
    const { cause: nextCause, ...fields } = current;
    const next: NexusFailure = { ...fields };
    target.cause = next;
    target = next;
    current = nextCause;
  }
  return root;
}

export function nexusHandlerFailureIsRetryable(failure: NexusFailure | null | undefined): boolean {
  const info = failure?.nexusHandlerFailureInfo;
  const RetryBehavior = temporal.api.enums.v1.NexusHandlerErrorRetryBehavior;
  if (Number(info?.retryBehavior ?? 0) === RetryBehavior.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE) return true;
  if (Number(info?.retryBehavior ?? 0) === RetryBehavior.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE) return false;
  const type = String(info?.type ?? '').toUpperCase();
  return !new Set(['BAD_REQUEST', 'UNAUTHENTICATED', 'UNAUTHORIZED', 'NOT_FOUND', 'CONFLICT', 'NOT_IMPLEMENTED']).has(type);
}

export function nexusCircuitDestination(scheduled: Pick<NexusOperationScheduledAttributes, 'endpointId' | 'endpoint'>): string {
  return String(scheduled.endpointId ?? scheduled.endpoint ?? '');
}

export function nexusTaskWorkflowStatus(record: WorkflowRecord, event: Uint8Array): WorkflowStatus | undefined {
  if (record.workflowType === internalNexusHttpWorkflowType) return 'completed';
  if (record.workflowType !== standaloneNexusWorkflowType) return undefined;
  switch (historyEventType(event)) {
    case EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED: return 'completed';
    case EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED: return 'failed';
    case EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED: return 'canceled';
    case EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT: return 'timed-out';
    default: return undefined;
  }
}
