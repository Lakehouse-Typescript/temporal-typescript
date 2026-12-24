import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { CallbackDeliveryRecord, NamespaceRecord, NewTask, WorkflowKey } from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import type { google, temporal as Temporal } from '@temporalio/proto';
import {
  decodeHistoryEvent,
  eventAttributes,
  EventType,
  historyEventId,
  type HistoryEventAttributeName,
  timestamp,
} from '../events.js';
import { RpcError, validateIdentifierLength } from '../../transport/grpc.js';
import type { Long } from '../../transport/proto-types.js';
import {
  exactHostAllowList,
  isDisallowedIpLiteral,
  NonPublicDestinationError,
} from '../../transport/ssrf-guard.js';
import { fetchPublicDestination } from '../../transport/guarded-fetch.js';
import { historyEventType, required, timestampMilliseconds, workflowKey } from '../workflow-service-helpers.js';
import {
  callbackAddressPatternMatchesUrl,
  type CallbackAllowedAddressRule,
  type WorkflowTaskCompletionPaginationConfigProvider,
} from '../workflow-task-completion-pagination.js';
import type { NexusDestinationCircuitBreaker } from '../nexus-circuit-breaker.js';
import { nexusOperationStarted } from '../nexus/nexus-history.js';
import {
  isNexusHttpHeaderValue, nexusHttpLinkHeader, nexusPayloadHttpContent, nexusTemporalFailureToJson,
} from '../nexus/nexus-http.js';
import { nexusLinksFromLinks } from '../nexus/nexus-links.js';

/** The History-store operations the completion-callback subsystem uses. */
export type CallbackStore = Pick<NativeAsyncEventStore,
  | 'finishCallbackDelivery'
  | 'getNamespaceById'
  | 'getWorkflow'
  | 'leaseCallbackDelivery'
  | 'listCallbackDeliveries'
  | 'listHistory'
  | 'scheduleCallbackHandlerTask'
>;

/**
 * Everything `CallbackService` needs from the rest of the History service. Completing a caller's
 * Nexus operation for an internal (`temporal://`) callback URL is owned by the Nexus subsystem.
 */
export interface CallbackServiceDependencies {
  /** History store; the workflow service passes its observed store so append side effects still fire. */
  readonly store: CallbackStore;
  /** Dynamic configuration: callback limits, allow-list, timeouts and retry backoff. */
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    | 'callbackAllowedAddressesForNamespace'
    | 'callbackHeaderMaxSizeForNamespace'
    | 'callbackMaxPerExecutionForNamespace'
    | 'callbackNexusHandlerSourceContextMaxSizeForNamespace'
    | 'callbackRequestTimeoutLeaseMsForNamespace'
    | 'callbackRequestTimeoutMsForDestination'
    | 'callbackRetryDelayMs'
    | 'callbackUrlMaxLengthForNamespace'
    | 'nexusOperationMaxOperationNameLengthForNamespace'
    | 'nexusOperationMaxServiceNameLengthForNamespace'
  >;
  /** Per-destination circuit breaker shared with Nexus operations. */
  readonly nexusCircuitBreaker: Pick<NexusDestinationCircuitBreaker, 'acquire' | 'recordSuccess' | 'recordRetryableFailure'>;
  /** Delivers a completion to a caller's Nexus operation in this cluster (internal callback URLs). */
  completeNexusOperationFromCallback(
    namespaceName: string,
    callbackToken: string,
    operationState: string,
    body: Uint8Array,
    contentType: string,
    headers: Record<string, string>,
  ): Promise<void>;
}

type Callback = Temporal.api.common.v1.ICallback;
type Failure = Temporal.api.failure.v1.IFailure;
type Payload = Temporal.api.common.v1.IPayload;

/** The NexusHandler StartOperation request a completion-callback delivery is handed to a worker as. */
export interface NexusHandlerCallbackRequest {
  taskQueue: string;
  service: string;
  operation: string;
  requestId: string;
  scheduledTime: google.protobuf.ITimestamp | null | undefined;
  /** An OnCompleteRequest, encoded as a system payload. */
  payload: { metadata: Record<string, Uint8Array>; data: Uint8Array };
  /** The link back to the callback that produced this request. */
  links: [Temporal.api.nexus.v1.ILink];
}

const temporalInternalCallbackUrls = new Set(['temporal://system', 'temporal://internal']);

function isTemporalInternalCallbackUrl(url: string): boolean {
  return temporalInternalCallbackUrls.has(url);
}

function callbackCommonInfo(delivery: CallbackDeliveryRecord): Record<string, unknown> {
  const state = temporal.api.enums.v1.CallbackState;
  const stateValue: Record<CallbackDeliveryRecord['state'], number> = {
    standby: state.CALLBACK_STATE_STANDBY,
    scheduled: state.CALLBACK_STATE_SCHEDULED,
    'backing-off': state.CALLBACK_STATE_BACKING_OFF,
    failed: state.CALLBACK_STATE_FAILED,
    succeeded: state.CALLBACK_STATE_SUCCEEDED,
    blocked: state.CALLBACK_STATE_BLOCKED,
  };
  return {
    callback: delivery.callback,
    registrationTime: timestamp(delivery.registrationTime),
    state: stateValue[delivery.state],
    attempt: delivery.attempt,
    ...(delivery.lastAttemptCompleteTime === undefined ? {} : {
      lastAttemptCompleteTime: timestamp(delivery.lastAttemptCompleteTime),
    }),
    ...(delivery.lastAttemptFailure ? { lastAttemptFailure: delivery.lastAttemptFailure } : {}),
    ...(delivery.nextAttemptScheduleTime === undefined ? {} : {
      nextAttemptScheduleTime: timestamp(delivery.nextAttemptScheduleTime),
    }),
    blockedReason: delivery.blockedReason,
    requestId: delivery.requestId,
  };
}

/**
 * The outcome fields of the closing events a callback reports. Each closing event carries only some of them, and
 * WorkflowExecutionTimedOut carries none, so every field is optional. `result` is read from the specific event's
 * attributes, since it is a Payloads for workflows and activities but a single Payload for Nexus operations.
 */
interface CallbackTerminalAttributes {
  failure?: Failure | null;
  reason?: string | null;
  outcome?: Temporal.api.update.v1.IOutcome | null;
  scheduledEventId?: Long | null;
}

/** The attribute field of each closing event a callback can report. */
const callbackTerminalAttributeNames = new Map<number, HistoryEventAttributeName>([
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, 'workflowExecutionCompletedEventAttributes'],
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, 'workflowExecutionFailedEventAttributes'],
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, 'workflowExecutionCanceledEventAttributes'],
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 'workflowExecutionTerminatedEventAttributes'],
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, 'workflowExecutionTimedOutEventAttributes'],
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW, 'workflowExecutionContinuedAsNewEventAttributes'],
  [EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, 'activityTaskCompletedEventAttributes'],
  [EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED, 'activityTaskFailedEventAttributes'],
  [EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED, 'activityTaskCanceledEventAttributes'],
  [EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, 'activityTaskTimedOutEventAttributes'],
  [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, 'workflowExecutionUpdateCompletedEventAttributes'],
  [EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, 'nexusOperationCompletedEventAttributes'],
  [EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED, 'nexusOperationFailedEventAttributes'],
  [EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED, 'nexusOperationCanceledEventAttributes'],
  [EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, 'nexusOperationTimedOutEventAttributes'],
]);

/** The attributes of `event` if it is a closing event a callback can report. */
function callbackTerminalAttributes(event: Temporal.api.history.v1.IHistoryEvent): CallbackTerminalAttributes | undefined {
  const name = callbackTerminalAttributeNames.get(Number(event.eventType));
  return name ? (event[name] ?? undefined) as CallbackTerminalAttributes | undefined : undefined;
}

function nexusCallbackFailure(failure: Failure | null | undefined, state: 'failed' | 'canceled'): Record<string, unknown> {
  const root: Record<string, unknown> = {
    metadata: { type: 'nexus.OperationError', 'unwrap-error': 'true' },
    message: String(failure?.message ?? (state === 'canceled' ? 'Operation canceled' : 'Operation failed')),
    details: { state },
  };
  if (failure) root.cause = nexusTemporalFailureToJson(failure);
  return root;
}

export function callbackCircuitDestination(callbackUrl: string): string {
  try {
    const destination = new URL(callbackUrl);
    destination.search = '';
    destination.hash = '';
    return destination.href;
  } catch {
    return callbackUrl;
  }
}

function callbackRequestTimeoutDestinations(callbackUrl: string): string[] {
  try {
    const url = new URL(callbackUrl);
    const host = url.host.toLowerCase();
    const port = url.port || (url.protocol === 'https:' ? '443' : '80');
    const hostWithPort = `${url.hostname.toLowerCase()}:${port}`;
    return host === hostWithPort ? [host] : [hostWithPort, host];
  } catch {
    return [callbackUrl];
  }
}

/**
 * The completion-callback subsystem of the History service: validates the completion callbacks a
 * workflow, standalone activity, standalone Nexus operation or Workflow Update registers, delivers
 * them once their trigger (execution close, Update completion, operation completion) is recorded, and
 * projects their state for Describe* responses.
 *
 * Two callback variants are delivered:
 * - `nexus`: an HTTP POST of the outcome to the callback URL in Nexus completion format, or, for the
 *   internal `temporal://` URLs, a direct completion of the caller's Nexus operation;
 * - `nexusHandler`: a `nexus-handler-callback` task on the handler's task queue, carrying an
 *   `OnCompleteRequest`; the worker's response is recorded by the Nexus subsystem.
 *
 * Invariants:
 * - Callback URLs must match the namespace's callback allow-list. IP literals that are non-public are
 *   rejected at registration unless an exact allow-list rule names them (`isDisallowedIpLiteral`), and
 *   the resolved destination is checked at connection time (`fetchPublicDestination`), so a
 *   wildcard rule never reaches private, loopback, link-local or metadata addresses.
 * - A delivery is only acted on while this processor holds its lease (`leaseOwner`); every outcome is
 *   recorded through `finishCallbackDelivery`, with jittered backoff for retryable failures and the
 *   circuit breaker deferring deliveries to failing destinations.
 */
export class CallbackService {
  private callbackDispatches = 0;

  constructor(private readonly deps: CallbackServiceDependencies) {}

  /**
   * Leases and delivers the namespace's due completion callbacks, at most `batchLimit` per pass and 8
   * concurrently across passes. NexusHandler callbacks are handed to a worker as a
   * `nexus-handler-callback` task; Nexus HTTP callbacks are POSTed here. Returns the number of
   * deliveries attempted.
   */
  async processDueCallbackDeliveries(namespace: NamespaceRecord, batchLimit: number): Promise<number> {
    let processed = 0;
    for (let count = 0; count < batchLimit; count++) {
      if (this.callbackDispatches >= 8) break;
      this.callbackDispatches++;
      let delivery: CallbackDeliveryRecord | undefined;
      try {
        const timeoutMs = this.deps.config
          .callbackRequestTimeoutLeaseMsForNamespace(namespace.name);
        delivery = await this.deps.store.leaseCallbackDelivery(namespace.id, Date.now(), timeoutMs + 5_000);
      } catch (error) {
        this.callbackDispatches--;
        throw error;
      }
      if (!delivery) {
        this.callbackDispatches--;
        break;
      }
      try {
        if (delivery.callback.nexusHandler) await this.scheduleNexusHandlerCallback(delivery);
        else await this.processCallbackDelivery(delivery, namespace.name);
      } catch (error) {
        console.error(`Callback delivery failed for namespace ${namespace.name}; it will be retried when its lease expires`, error);
      } finally {
        this.callbackDispatches--;
      }
      processed++;
    }
    return processed;
  }

  validateCompletionCallbacks(
    value: unknown,
    namespaceName: string,
    existingCount = 0,
    enabledCallbackKinds: readonly ('nexus' | 'nexusHandler')[] = [],
  ): void {
    if (value == null) return;
    if (!Array.isArray(value)) throw new RpcError(status.INVALID_ARGUMENT, 'completionCallbacks must be a list');
    const config = this.deps.config;
    const maxCallbacks = config.callbackMaxPerExecutionForNamespace(namespaceName);
    if (existingCount + value.length > maxCallbacks) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `cannot attach more than ${maxCallbacks} callbacks to an execution`);
    }
    const callbackUrlMaxLength = config.callbackUrlMaxLengthForNamespace(namespaceName);
    const callbackHeaderMaxSize = config.callbackHeaderMaxSizeForNamespace(namespaceName);
    const nexusHandlerSourceContextMaxSize =
      config.callbackNexusHandlerSourceContextMaxSizeForNamespace(namespaceName);
    const nexusOperationMaxServiceNameLength =
      config.nexusOperationMaxServiceNameLengthForNamespace(namespaceName);
    const nexusOperationMaxOperationNameLength =
      config.nexusOperationMaxOperationNameLengthForNamespace(namespaceName);
    const allowedAddresses = config.callbackAllowedAddressesForNamespace(namespaceName);
    for (const [index, item] of value.entries()) {
      if (!item || typeof item !== 'object' || Array.isArray(item)) {
        throw new RpcError(status.INVALID_ARGUMENT, `completionCallbacks[${index}] must be a callback object`);
      }
      const callback: Callback = item;
      if (callback.internal) {
        throw new RpcError(status.INVALID_ARGUMENT, `completionCallbacks[${index}] cannot use the internal callback variant`);
      }
      const callbackKind = callback.nexusHandler ? 'nexusHandler' : callback.nexus ? 'nexus' : undefined;
      if (callbackKind && !enabledCallbackKinds.includes(callbackKind)) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `${callbackKind} callbacks are not enabled for this execution type`);
      }
      if (callback.nexusHandler) {
        const handler = callback.nexusHandler;
        const taskQueueName = required(handler.taskQueueName, `completionCallbacks[${index}].nexusHandler.taskQueueName`);
        validateIdentifierLength(taskQueueName, 'TaskQueue', 'taskQueue');
        const service = required(handler.service, `completionCallbacks[${index}].nexusHandler.service`);
        const serviceLength = Buffer.byteLength(service, 'utf8');
        if (serviceLength > nexusOperationMaxServiceNameLength) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `service exceeds length limit. Length=${serviceLength} Limit=${nexusOperationMaxServiceNameLength}`);
        }
        const operation = required(handler.operation, `completionCallbacks[${index}].nexusHandler.operation`);
        const operationLength = Buffer.byteLength(operation, 'utf8');
        if (operationLength > nexusOperationMaxOperationNameLength) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `operation exceeds length limit. Length=${operationLength} Limit=${nexusOperationMaxOperationNameLength}`);
        }
        let sourceContextSize = 0;
        if (handler.sourceContext != null &&
          (typeof handler.sourceContext !== 'object' || Array.isArray(handler.sourceContext))) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `completionCallbacks[${index}].nexusHandler.sourceContext must be a Payload`);
        }
        if (handler.sourceContext != null) {
          try {
            sourceContextSize = temporal.api.common.v1.Payload.encode(handler.sourceContext).finish().length;
          } catch {
            throw new RpcError(status.INVALID_ARGUMENT,
              `completionCallbacks[${index}].nexusHandler.sourceContext must be a Payload`);
          }
        }
        if (sourceContextSize > nexusHandlerSourceContextMaxSize) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `source_context exceeds size limit. Length=${sourceContextSize} Limit=${nexusHandlerSourceContextMaxSize}`);
        }
        continue;
      }
      if (!callback.nexus) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `completionCallbacks[${index}] must use a supported callback variant`);
      }
      const nexus = callback.nexus;
      const rawUrl = required(nexus.url, `completionCallbacks[${index}].nexus.url`);
      const urlLength = Buffer.byteLength(rawUrl, 'utf8');
      if (urlLength > callbackUrlMaxLength) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `invalid url: url length longer than max length allowed of ${callbackUrlMaxLength}`);
      }
      if (!isTemporalInternalCallbackUrl(rawUrl)) {
        let url: URL;
        try { url = new URL(rawUrl); }
        catch (error) {
          if (error instanceof RpcError) throw error;
          throw new RpcError(status.INVALID_ARGUMENT, `completionCallbacks[${index}].nexus.url is invalid`);
        }
        if ((url.protocol !== 'https:' && url.protocol !== 'http:') || url.username || url.password || url.hash) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `completionCallbacks[${index}].nexus.url must be an HTTP(S) URL without credentials or a fragment`);
        }
        const host = url.host.toLowerCase();
        const matchingRule = allowedAddresses.find(rule => callbackAddressPatternMatchesUrl(rule.pattern, url));
        if (!matchingRule) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Callback URL host ${host} does not match a configured callback address`);
        }
        if (url.protocol === 'http:' && !matchingRule.allowInsecure) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Callback address ${host} does not allow insecure connections`);
        }
        const matchingExactHosts = exactHostAllowList(allowedAddresses
          .filter(rule => callbackAddressPatternMatchesUrl(rule.pattern, url))
          .map(rule => rule.pattern));
        if (isDisallowedIpLiteral(url.hostname, matchingExactHosts)) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Callback URL host ${host} is a non-public address; allow it with an exact callback address rule`);
        }
      }
      const headers: Record<string, unknown> | null | undefined = nexus.header;
      if (headers && (typeof headers !== 'object' || Array.isArray(headers))) {
        throw new RpcError(status.INVALID_ARGUMENT, `completionCallbacks[${index}].nexus.header must be a map`);
      }
      let headerSize = 0;
      try {
        for (const [name, headerValue] of Object.entries(headers ?? {})) {
          if (typeof headerValue !== 'string') throw new Error('header values must be strings');
          headerSize += Buffer.byteLength(name, 'utf8') + Buffer.byteLength(headerValue, 'utf8');
          new Headers([[name, headerValue]]);
          if (!isNexusHttpHeaderValue(headerValue)) throw new Error('header values must not contain control characters');
        }
      } catch {
        throw new RpcError(status.INVALID_ARGUMENT, `completionCallbacks[${index}].nexus.header contains an invalid header`);
      }
      if (headerSize > callbackHeaderMaxSize) {
        throw new RpcError(status.INVALID_ARGUMENT,
          `invalid header: header size longer than max allowed size of ${callbackHeaderMaxSize}`);
      }
    }
  }

  private callbackRequestTimeoutMs(namespaceName: string, callbackUrl: string): number {
    return this.deps.config.callbackRequestTimeoutMsForDestination(
      namespaceName,
      callbackRequestTimeoutDestinations(callbackUrl),
    );
  }

  async nexusHandlerCallbackRequest(delivery: CallbackDeliveryRecord): Promise<NexusHandlerCallbackRequest | undefined> {
    const key = workflowKey(delivery);
    const record = await this.deps.store.getWorkflow(key);
    const history = record ? await this.deps.store.listHistory(key) : [];
    const triggerEventId = delivery.triggerEventId;
    if (triggerEventId === undefined) return undefined;
    const terminal = history.find(event => historyEventId(event) === triggerEventId);
    if (!record || !terminal) return undefined;
    // The callback as registered, stored as JSON after validateCompletionCallbacks accepted it.
    const callback = delivery.callback as Callback;
    const handler = callback.nexusHandler;
    if (!handler?.taskQueueName || !handler.service || !handler.operation) return undefined;
    const terminalEvent = decodeHistoryEvent(terminal);
    const failed = (message: string, failureInfo: Failure = {}): Failure => ({
      message,
      source: 'Server',
      ...failureInfo,
    });
    const firstPayload = (payloads: Temporal.api.common.v1.IPayloads | null | undefined): Payload | undefined =>
      payloads?.payloads?.[0];
    const emptyPayload: Payload = { metadata: { encoding: Buffer.from('binary/null') } };
    let success: Payload | undefined;
    let failure: Failure | undefined;
    switch (delivery.trigger) {
      case 'workflow-closed': {
        if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED) {
          const attributes = eventAttributes(terminal, 'workflowExecutionCompletedEventAttributes');
          if (!attributes) return undefined;
          success = firstPayload(attributes.result) ?? emptyPayload;
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED) {
          const attributes = eventAttributes(terminal, 'workflowExecutionFailedEventAttributes');
          if (!attributes) return undefined;
          failure = attributes.failure ?? failed('Workflow failed');
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED) {
          const attributes = eventAttributes(terminal, 'workflowExecutionCanceledEventAttributes');
          if (!attributes) return undefined;
          failure = failed('Workflow canceled', {
            canceledFailureInfo: { details: attributes.details ?? { payloads: [] } },
          });
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT) {
          const attributes = eventAttributes(terminal, 'workflowExecutionTimedOutEventAttributes');
          if (!attributes) return undefined;
          // WorkflowExecutionTimedOut carries no failure; the timeout is the failure.
          failure = failed('Workflow timed out', {
            timeoutFailureInfo: {
              timeoutType: temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
            },
          });
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED) {
          const attributes = eventAttributes(terminal, 'workflowExecutionTerminatedEventAttributes');
          if (!attributes) return undefined;
          failure = failed(String(attributes.reason || 'Workflow terminated'), {
            applicationFailureInfo: {
              type: 'WorkflowTerminated',
              ...(attributes.details ? { details: attributes.details } : {}),
            },
          });
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW) {
          failure = failed('Workflow continued as new', {
            applicationFailureInfo: { type: 'WorkflowContinuedAsNew' },
          });
        }
        break;
      }
      case 'activity-closed': {
        if (terminalEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED) {
          const attributes = eventAttributes(terminal, 'activityTaskCompletedEventAttributes');
          if (!attributes) return undefined;
          success = firstPayload(attributes.result) ?? emptyPayload;
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED) {
          const attributes = eventAttributes(terminal, 'activityTaskFailedEventAttributes');
          if (!attributes) return undefined;
          failure = attributes.failure ?? failed('Activity failed');
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) {
          const attributes = eventAttributes(terminal, 'activityTaskCanceledEventAttributes');
          if (!attributes) return undefined;
          failure = failed('Activity canceled', {
            canceledFailureInfo: { details: attributes.details ?? { payloads: [] } },
          });
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) {
          const attributes = eventAttributes(terminal, 'activityTaskTimedOutEventAttributes');
          if (!attributes) return undefined;
          failure = attributes.failure ?? failed('Activity timed out', {
            // TimeoutFailureInfo has no retry state field, so the encoded completion never carried one.
            timeoutFailureInfo: {
              timeoutType: temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
            },
          });
        }
        break;
      }
      case 'nexus-operation-completed': {
        const attributes: CallbackTerminalAttributes | null | undefined =
          terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED
          ? eventAttributes(terminal, 'nexusOperationCompletedEventAttributes')
          : terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED
            ? eventAttributes(terminal, 'nexusOperationFailedEventAttributes')
            : terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED
              ? eventAttributes(terminal, 'nexusOperationCanceledEventAttributes')
              : terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
                ? eventAttributes(terminal, 'nexusOperationTimedOutEventAttributes')
                : undefined;
        if (!attributes) return undefined;
        if (terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED) {
          success = terminalEvent.nexusOperationCompletedEventAttributes?.result ?? emptyPayload;
        } else {
          failure = attributes.failure ?? failed('Nexus operation failed');
        }
        break;
      }
      case 'workflow-update-completed': {
        if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
          const attributes = eventAttributes(terminal, 'workflowExecutionUpdateCompletedEventAttributes');
          if (!attributes) return undefined;
          const outcome = attributes.outcome;
          const updateSuccess = outcome?.success;
          failure = outcome?.failure ?? undefined;
          if (updateSuccess) success = firstPayload(updateSuccess) ?? emptyPayload;
          else if (!failure) return undefined;
        } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED ||
          terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED ||
          terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED ||
          terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED ||
          terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT ||
          terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW) {
          failure = failed('Workflow Update failed because the Workflow completed before the Update completed.', {
            applicationFailureInfo: {
              type: 'AcceptedUpdateCompletedWorkflow',
              nonRetryable: true,
            },
          });
        }
        break;
      }
    }
    if (!success && !failure) return undefined;
    const executionPath = delivery.trigger === 'activity-closed'
      ? 'activities'
      : delivery.trigger === 'nexus-operation-completed' ? 'nexus-operations' : 'workflows';
    const namespace = await this.deps.store.getNamespaceById(delivery.namespaceId);
    const pathSegments = [
      namespace?.name ?? delivery.namespaceId,
      executionPath,
      delivery.workflowId,
      delivery.runId,
      'callbacks',
      delivery.requestId,
    ];
    const callbackUrl = `temporal:/${pathSegments.map(segment => encodeURIComponent(segment)).join('/')}`;
    const componentPath = delivery.trigger === 'workflow-update-completed' && delivery.updateId
      ? ['Update', delivery.updateId] : [];
    const callbackQuery = componentPath.map(segment => `componentPath=${encodeURIComponent(segment)}`).join('&');
    const callbackLink = {
      type: 'temporal.api.common.v1.Link.Callback',
      url: `${callbackUrl}${callbackQuery ? `?${callbackQuery}` : ''}`,
    };
    const sourceContext = handler.sourceContext ? { sourceContext: handler.sourceContext } : {};
    const completionRequest = success
      ? temporal.api.notificationservice.v1.OnCompleteRequest.encode({
        result: 'success', success, ...sourceContext,
      }).finish()
      : failure
        ? temporal.api.notificationservice.v1.OnCompleteRequest.encode({
          result: 'failure', failure, ...sourceContext,
        }).finish()
        : undefined;
    if (!completionRequest) return undefined;
    return {
      taskQueue: String(handler.taskQueueName),
      service: String(handler.service),
      operation: String(handler.operation),
      requestId: delivery.requestId,
      scheduledTime: terminalEvent.eventTime,
      payload: {
        metadata: {
          encoding: Buffer.from('binary/protobuf'),
          messageType: Buffer.from('temporal.api.notificationservice.v1.OnCompleteRequest'),
          __temporal_system_payload: Buffer.from('true'),
        },
        data: completionRequest,
      },
      links: [callbackLink],
    };
  }

  private async scheduleNexusHandlerCallback(delivery: CallbackDeliveryRecord): Promise<void> {
    const leaseOwner = delivery.leaseOwner;
    if (!leaseOwner) return;
    const triggerEventId = delivery.triggerEventId;
    const request = await this.nexusHandlerCallbackRequest(delivery);
    const fail = async (message: string): Promise<void> => {
      await this.deps.store.finishCallbackDelivery(delivery.id, leaseOwner, Date.now(), {
        success: false,
        permanentFailure: true,
        failure: {
          message,
          source: 'typescript',
          applicationFailureInfo: { type: 'CallbackDeliveryFailure' },
        },
      });
    };
    if (!request || triggerEventId === undefined) {
      await fail('NexusHandler callback source operation is unavailable');
      return;
    }
    const task: NewTask = {
      ...workflowKey(delivery),
      kind: 'nexus-handler-callback',
      taskQueue: String(request.taskQueue),
      scheduledEventId: triggerEventId,
      triggerEventId,
      availableAt: Date.now(),
      callbackDeliveryId: delivery.id,
      callbackDeliveryAttempt: delivery.attempt + 1,
    };
    if (!await this.deps.store.scheduleCallbackHandlerTask(delivery.id, leaseOwner, task)) {
      console.warn('NexusHandler callback task could not be scheduled', {
        namespaceId: delivery.namespaceId,
        workflowId: delivery.workflowId,
        runId: delivery.runId,
        requestId: delivery.requestId,
      });
    }
  }

  async workflowCallbackInfosAsync(key: WorkflowKey): Promise<Record<string, unknown>[]> {
    const [workflowDeliveries, updateDeliveries] = await Promise.all([
      this.deps.store.listCallbackDeliveries(key, 'workflow-closed'),
      this.deps.store.listCallbackDeliveries(key, 'workflow-update-completed'),
    ]);
    // temporal.api.workflow.v1.CallbackInfo is flat, unlike the activity and Nexus operation variants, which nest
    // the common fields under `info`.
    return [
      ...workflowDeliveries.map(delivery => ({
        ...callbackCommonInfo(delivery),
        trigger: { workflowClosed: {} },
      })),
      ...updateDeliveries.flatMap(delivery => delivery.updateId ? [{
        ...callbackCommonInfo(delivery),
        trigger: { updateWorkflowExecutionCompleted: { updateId: delivery.updateId } },
      }] : []),
    ];
  }

  async activityCallbackInfosAsync(key: WorkflowKey): Promise<Record<string, unknown>[]> {
    const deliveries = await this.deps.store.listCallbackDeliveries(key, 'activity-closed');
    return deliveries.map(delivery => ({
      trigger: { activityClosed: {} },
      info: callbackCommonInfo(delivery),
    }));
  }

  async nexusCallbackInfos(key: WorkflowKey): Promise<Record<string, unknown>[]> {
    return (await this.deps.store.listCallbackDeliveries(key, 'nexus-operation-completed')).map(delivery => ({
      trigger: { operationCompleted: {} },
      info: callbackCommonInfo(delivery),
    }));
  }

  private async processCallbackDelivery(delivery: CallbackDeliveryRecord, namespaceName: string): Promise<void> {
    const leaseOwner = delivery.leaseOwner;
    if (!leaseOwner) return;
    const key = workflowKey(delivery);
    const record = await this.deps.store.getWorkflow(key);
    const history = record ? await this.deps.store.listHistory(key) : [];
    const terminal = delivery.triggerEventId === undefined
      ? undefined : history.find(event => historyEventId(event) === delivery.triggerEventId);
    const fail = async (message: string, permanentFailure: boolean): Promise<void> => {
      const completedAt = Date.now();
      const failure: Record<string, unknown> = {
        message,
        source: 'typescript',
        applicationFailureInfo: { type: 'CallbackDeliveryFailure' },
      };
      const retryDelay = this.deps.config.callbackRetryDelayMs(delivery.attempt);
      const retryAt = permanentFailure ? undefined
        : completedAt + Math.max(1, Math.round(retryDelay * (0.8 + Math.random() * 0.4)));
      console.warn('Completion callback delivery failed', {
        namespaceId: delivery.namespaceId,
        workflowId: delivery.workflowId,
        runId: delivery.runId,
        requestId: delivery.requestId,
        attempt: delivery.attempt + 1,
        message,
        retryAt: retryAt ?? null,
      });
      await this.deps.store.finishCallbackDelivery(delivery.id, leaseOwner, completedAt, {
        success: false, permanentFailure, ...(retryAt === undefined ? {} : { retryAt }), failure,
      });
    };
    if (!record || !terminal) {
      await fail('Callback completion event is unavailable', true);
      return;
    }
    // The callback as registered, stored as JSON after validateCompletionCallbacks accepted it.
    const callback = delivery.callback as Callback;
    const nexus = callback.nexus;
    const callbackUrl = typeof nexus?.url === 'string' ? nexus.url : '';
    if (!nexus || !callbackUrl) {
      await fail('Callback is not a Nexus HTTP callback', true);
      return;
    }
    let callbackAllowedExactHosts = new Set<string>();
    if (!isTemporalInternalCallbackUrl(callbackUrl)) {
      let parsedUrl: URL;
      try {
        parsedUrl = new URL(callbackUrl);
      } catch {
        await fail('Callback URL is invalid', true);
        return;
      }
      if ((parsedUrl.protocol !== 'https:' && parsedUrl.protocol !== 'http:') ||
        parsedUrl.username || parsedUrl.password || parsedUrl.hash) {
        await fail('Callback URL must be an HTTP(S) URL without credentials or a fragment', true);
        return;
      }
      const allowedAddresses = this.deps.config.callbackAllowedAddressesForNamespace(namespaceName);
      const matchingRule = allowedAddresses.find(rule => callbackAddressPatternMatchesUrl(rule.pattern, parsedUrl));
      if (!matchingRule) {
        await fail(`Callback URL host ${parsedUrl.host.toLowerCase()} no longer matches a configured callback address`, true);
        return;
      }
      if (parsedUrl.protocol === 'http:' && !matchingRule.allowInsecure) {
        await fail(`Callback address ${parsedUrl.host.toLowerCase()} no longer allows insecure connections`, true);
        return;
      }
      callbackAllowedExactHosts = this.callbackExactHosts(parsedUrl, allowedAddresses);
    }

    const terminalEvent = decodeHistoryEvent(terminal);
    const attributes = callbackTerminalAttributes(terminalEvent);
    if (!attributes) {
      await fail('Callback completion event has no outcome', true);
      return;
    }

    let operationState: 'succeeded' | 'failed' | 'canceled' = 'failed';
    let payload: Payload | null | undefined;
    let failure: Failure | null | undefined;
    if (delivery.trigger === 'workflow-closed') {
      if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED) {
        operationState = 'succeeded';
        payload = terminalEvent.workflowExecutionCompletedEventAttributes?.result?.payloads?.[0];
      } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED) {
        operationState = 'canceled';
        failure = { message: 'operation canceled', canceledFailureInfo: {
          details: terminalEvent.workflowExecutionCanceledEventAttributes?.details ?? null,
        } };
      } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED) {
        failure = attributes.failure;
      } else if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT) {
        // WorkflowExecutionTimedOut carries no failure.
        failure = { message: 'operation exceeded internal timeout', timeoutFailureInfo: {} };
      } else {
        failure = { message: 'operation terminated', terminatedFailureInfo: {} };
      }
    } else if (delivery.trigger === 'activity-closed') {
      if (terminalEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED) {
        operationState = 'succeeded';
        payload = terminalEvent.activityTaskCompletedEventAttributes?.result?.payloads?.[0];
      } else if (terminalEvent.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED) {
        operationState = 'canceled';
        failure = { message: 'Activity canceled', canceledFailureInfo: {
          details: terminalEvent.activityTaskCanceledEventAttributes?.details ?? null,
        } };
      } else {
        failure = attributes.failure;
      }
    } else if (delivery.trigger === 'workflow-update-completed') {
      if (terminalEvent.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
        const outcome = attributes.outcome;
        const success = outcome?.success;
        failure = outcome?.failure;
        if (success) {
          operationState = 'succeeded';
          payload = (success.payloads ?? [])[0];
        } else if (!failure) {
          await fail('Workflow Update completion event has no outcome', true);
          return;
        }
      } else {
        failure = {
          message: 'Workflow Update failed because the Workflow completed before the Update completed.',
          source: 'Server',
          applicationFailureInfo: {
            type: 'AcceptedUpdateCompletedWorkflow',
            nonRetryable: true,
          },
        };
      }
    } else {
      if (terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED) {
        operationState = 'succeeded';
        payload = terminalEvent.nexusOperationCompletedEventAttributes?.result;
      } else {
        failure = attributes.failure;
        const cause = failure?.cause;
        if (terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
          terminalEvent.eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT &&
          String(cause?.canceledFailureInfo ?? '').length > 0) operationState = 'canceled';
      }
    }

    const headers = new Headers();
    try {
      for (const [name, value] of Object.entries(nexus.header ?? {})) {
        if (!isNexusHttpHeaderValue(value)) throw new Error('header values must not contain control characters');
        // Content headers describe the body built below, never the registered callback.
        if (!name.toLowerCase().startsWith('content-')) headers.set(name, value);
      }
    } catch {
      await fail('Callback contains an invalid HTTP header', true);
      return;
    }
    const closeTime = decodeHistoryEvent(terminal).eventTime;
    let operationToken = '';
    let startTime: number | undefined = record.startTime;
    if (delivery.trigger === 'nexus-operation-completed') {
      const scheduledEventId = Number(attributes.scheduledEventId ?? 0);
      const started = nexusOperationStarted(history, scheduledEventId);
      operationToken = String(started?.operationToken ?? started?.operationId ?? '');
      const startedEvent = history.find(event => started && historyEventType(event) === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
        Number(eventAttributes(event, 'nexusOperationStartedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId);
      startTime = startedEvent ? timestampMilliseconds(decodeHistoryEvent(startedEvent).eventTime) : undefined;
    } else if (delivery.trigger === 'workflow-update-completed' && delivery.updateId) {
      const acceptedEvent = history.find(event =>
        historyEventType(event) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED &&
        String(eventAttributes(event, 'workflowExecutionUpdateAcceptedEventAttributes')?.protocolInstanceId ?? '') ===
          delivery.updateId);
      const admittedEvent = history.find(event => {
        if (historyEventType(event) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) return false;
        const request = eventAttributes(event, 'workflowExecutionUpdateAdmittedEventAttributes')?.request;
        return String(request?.meta?.updateId ?? '') === delivery.updateId;
      });
      const startEvent = acceptedEvent ?? admittedEvent;
      startTime = startEvent ? timestampMilliseconds(decodeHistoryEvent(startEvent).eventTime) : undefined;
    }
    if (operationToken) {
      if (!isNexusHttpHeaderValue(operationToken)) {
        await fail('Nexus operation token cannot be sent in an HTTP header', true);
        return;
      }
      headers.set('Nexus-Operation-Token', operationToken);
    }
    headers.set('Nexus-Operation-State', operationState);
    if (startTime !== undefined) headers.set('Nexus-Operation-Start-Time', new Date(startTime).toUTCString());
    headers.set('Nexus-Operation-Close-Time', new Date(timestampMilliseconds(closeTime)).toISOString());
    if (delivery.trigger === 'workflow-closed') {
      // A caller that has not yet recorded the operation's start records this link to the run with it.
      const registration = history.find(event => historyEventId(event) === delivery.registrationEventId);
      const attachedRequestId = registration &&
        eventAttributes(registration, 'workflowExecutionOptionsUpdatedEventAttributes')?.attachedRequestId;
      const linkHeader = nexusHttpLinkHeader(nexusLinksFromLinks([{ workflowEvent: {
        namespace: namespaceName, workflowId: delivery.workflowId, runId: delivery.runId,
        ...(attachedRequestId ? {
          requestIdRef: {
            requestId: attachedRequestId, eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
          },
        } : { eventRef: { eventId: 1, eventType: EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED } }),
      } }]));
      if (linkHeader) headers.set('Nexus-Link', linkHeader);
    }
    const { body, contentType, headers: contentHeaders } = operationState === 'succeeded' ? nexusPayloadHttpContent(payload) : {
      body: Buffer.from(JSON.stringify(nexusCallbackFailure(failure, operationState))), contentType: 'application/json', headers: {},
    };
    if (contentType) headers.set('content-type', contentType);
    for (const [name, value] of Object.entries(contentHeaders ?? {})) headers.set(name, value);

    if (isTemporalInternalCallbackUrl(callbackUrl)) {
      const callbackToken = headers.get('Nexus-Callback-Token') ?? headers.get('Temporal-Callback-Token') ?? '';
      try {
        await this.deps.completeNexusOperationFromCallback(
          namespaceName, callbackToken, operationState, body, contentType, Object.fromEntries(headers.entries()),
        );
        await this.deps.store.finishCallbackDelivery(delivery.id, leaseOwner, Date.now(), { success: true });
      } catch (error) {
        const code = error instanceof RpcError ? error.code : status.INTERNAL;
        const retryable = code === status.INTERNAL || code === status.UNKNOWN || code === status.UNAVAILABLE ||
          code === status.DEADLINE_EXCEEDED || code === status.RESOURCE_EXHAUSTED;
        await fail(error instanceof Error ? error.message : 'Internal Nexus callback failed', !retryable);
      }
      return;
    }

    const requestTimeoutMs = this.callbackRequestTimeoutMs(namespaceName, callbackUrl);
    const circuitDestination = callbackCircuitDestination(callbackUrl);
    const circuitAdmission = this.deps.nexusCircuitBreaker.acquire(delivery.namespaceId, circuitDestination, requestTimeoutMs + 1_000);
    if (!circuitAdmission.allowed) {
      await this.deps.store.finishCallbackDelivery(delivery.id, leaseOwner, Date.now(), {
        success: false,
        retryAt: circuitAdmission.retryAt,
        blockedReason: 'The circuit breaker is open.',
      });
      return;
    }
    const circuitPermit = circuitAdmission.permit;

    let response: Response;
    try {
      // The guarded request checks every DNS answer immediately before connecting.
      response = await fetchPublicDestination(callbackUrl, {
        method: 'POST',
        headers,
        body,
        signal: AbortSignal.timeout(requestTimeoutMs),
      }, { allowedExactHosts: callbackAllowedExactHosts });
    } catch (error) {
      if (error instanceof NonPublicDestinationError && !error.transient) {
        this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
        await fail(error.message, true);
        return;
      }
      this.deps.nexusCircuitBreaker.recordRetryableFailure(circuitPermit);
      await fail('Callback request failed before receiving a response', false);
      return;
    }
    try { await response.body?.cancel(); } catch { /* The response status still determines delivery state. */ }
    if (response.ok) {
      this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
      await this.deps.store.finishCallbackDelivery(delivery.id, leaseOwner, Date.now(), { success: true });
      return;
    }
    const retryable = response.status === 408 || response.status === 425 || response.status === 429 ||
      response.status >= 500 && response.status !== 501;
    if (retryable) this.deps.nexusCircuitBreaker.recordRetryableFailure(circuitPermit);
    else this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
    await fail(`Callback returned HTTP ${response.status}`, !retryable);
  }

  /**
   * Hosts the namespace's callback allow-list names exactly (any port). Only these may resolve to private, loopback,
   * link-local, or metadata addresses; a wildcard host rule never reaches them.
   */
  callbackExactHosts(url: URL, allowedAddresses: readonly CallbackAllowedAddressRule[]): Set<string> {
    return exactHostAllowList(allowedAddresses
      .filter(rule => callbackAddressPatternMatchesUrl(rule.pattern, url))
      .map(rule => rule.pattern));
  }
}
