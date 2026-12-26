import type { temporal as Temporal } from '@temporalio/proto';
import { nexusRequestTimeoutMs } from '../../config/runtime-settings.js';
import { parseDateTimeString } from '../../datetime.js';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import type { temporal as temporalProtoTypes } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import type { NexusHandlerCallbackRequest } from '../callbacks/callback-service.js';
import type {
  CallbackDeliveryRecord,
  LeasedTask,
  NamespaceRecord,
  NewTask,
  WorkflowKey,
  WorkflowRecord,
} from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  EventType,
  historyEvent,
  historyEventId,
  timestamp,
} from '../events.js';
import { type ApiRequest, type RpcCallContext, RpcError, type RpcRequest, validateIdentifierLength } from '../../transport/grpc.js';
import { isDisallowedIpLiteral, NonPublicDestinationError } from '../../transport/ssrf-guard.js';
import { fetchPublicDestination } from '../../transport/guarded-fetch.js';
import type { MatchingPollClient } from '../../matching/matching-service.js';
import type { NexusTaskPollRequest } from '../../matching/matching-rpc-types.js';
import type { ProtoMessage } from '../../transport/proto-types.js';
import { parseNexusDispatchTaskToken } from '../../matching/nexus-dispatch-token.js';
import { parseWorkerCommandTaskToken } from '../../matching/worker-command-token.js';
import {
  decodeMessage,
  durationSeconds,
  historyEventType,
  isOpenWorkflow,
  required,
  taskTokenBytes,
  taskTokenString,
  timestampMilliseconds,
  workflowKey,
} from '../workflow-service-helpers.js';
import {
  connectionNominatedHeaderNames,
  isForwardableNexusHeader,
  isHopByHopHeader,
  stripConnectionNominatedHeaders,
} from '../nexus-http-headers.js';
import type { NexusCircuitBreakerPermit, NexusDestinationCircuitBreaker } from '../nexus-circuit-breaker.js';
import type { NexusRetryPolicyProvider } from '../nexus-retry-policy.js';
import {
  callbackAddressPatternMatchesUrl,
  type CallbackAllowedAddressRule,
  type WorkflowTaskCompletionPaginationConfigProvider,
} from '../workflow-task-completion-pagination.js';
import {
  internalNexusHttpCallbackHeadersField,
  internalNexusHttpFieldPrefix,
  internalNexusHttpLinksField,
  internalNexusHttpCallbackUrlField,
  internalNexusHttpWorkflowPrefix,
  internalNexusHttpWorkflowType,
  standaloneNexusOperationId,
  standaloneNexusWorkflowType,
  nexusCancelRequested,
  nexusCanceledFailure,
  nexusCircuitDestination,
  nexusCompletionToken,
  type NexusFailure,
  nexusHandlerFailureIsRetryable,
  nexusOperationClosed,
  nexusOperationFailure,
  nexusOperationScheduled,
  type NexusOperationScheduledAttributes,
  nexusOperationStarted,
  nexusTaskWorkflowStatus,
  parseNexusCompletionToken,
} from './nexus-history.js';
import {
  type NexusFailureJson,
  type NexusHttpResponse,
  isNexusHttpHeaderValue,
  nexusCallbackUrl,
  nexusExternalAllowedAddressesFromEnvironment,
  nexusExternalExactHosts,
  nexusExternalFailureFromJson,
  nexusProtoFailureToJson,
  nexusExternalHandlerFailure,
  nexusExternalRequestTimeout,
  nexusHttpDuration,
  nexusHttpError,
  nexusHttpRequestTimeoutMs,
  nexusHttpLinkHeader,
  nexusHttpLinksFromHeader,
  nexusHttpOperationToken,
  nexusHttpContentHeaders,
  nexusHttpPayload,
  nexusHttpResponseFromDirectDispatch,
  nexusHttpResponseFromHistory,
  nexusHttpRetryableOverride,
  nexusHttpStoredValue,
  nexusOperationStartedLinks,
  nexusPayloadHttpContent,
  nexusWorkerHeader,
  readNexusHttpResponseBody,
} from './nexus-http.js';
import { linksFromNexusLinks, nexusLinksFromLinks } from './nexus-links.js';

type EndpointTarget = temporalProtoTypes.api.nexus.v1.IEndpointTarget;
const nexusTaskCircuitPermitCleanupIntervalMs = 60_000;
const { TimeoutType } = temporal.api.enums.v1;

function nexusTimeoutType(task: Pick<LeasedTask, 'timeoutType'>): Temporal.api.enums.v1.TimeoutType {
  if (task.timeoutType === 'nexus-schedule-to-close') return TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE;
  if (task.timeoutType === 'nexus-schedule-to-start') return TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START;
  return TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE;
}

/**
 * The links sent to a handler with the request that starts an operation: for an operation scheduled by a workflow, one to
 * its NEXUS_OPERATION_SCHEDULED event; for a standalone operation, one to the operation; and for one started over HTTP,
 * the HTTP caller's own.
 */
function nexusCallerLinks(
  record: WorkflowRecord,
  namespace: string,
  scheduledEventId: number,
  scheduled: NexusOperationScheduledAttributes,
): Temporal.api.nexus.v1.ILink[] {
  const { workflowId, runId } = record;
  if (record.workflowType === internalNexusHttpWorkflowType) {
    return nexusHandlerLinks(nexusHttpStoredValue(scheduled, internalNexusHttpLinksField));
  }
  if (record.workflowType === standaloneNexusWorkflowType) {
    return nexusLinksFromLinks([{ nexusOperation: { namespace, operationId: standaloneNexusOperationId(record), runId } }]);
  }
  return nexusLinksFromLinks([{ workflowEvent: {
    namespace, workflowId, runId,
    eventRef: { eventId: scheduledEventId, eventType: EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED },
  } }]);
}

/** The links of a `Nexus-Link` header. They are no part of an operation's outcome, so a malformed header has none. */
function nexusHandlerLinks(header: string | null): Temporal.api.nexus.v1.ILink[] {
  try {
    return nexusHttpLinksFromHeader(header ?? undefined);
  } catch (error) {
    console.debug(`Ignored a malformed Nexus-Link header: ${error instanceof Error ? error.message : String(error)}`);
    return [];
  }
}

/** Headers, besides those describing the body, that a proxied Nexus response passes to the caller. */
const proxiedNexusResponseHeaders = new Set([
  'nexus-operation-state', 'nexus-request-retryable', 'nexus-link', 'retry-after',
]);

function nexusAbortError(): Error {
  const error = new Error('The operation was aborted');
  error.name = 'AbortError';
  return error;
}

function throwIfNexusRequestAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw nexusAbortError();
}

/** The fields of a worker's Nexus task response that name its namespace. */
type NamespacedRequest = Pick<ApiRequest<Temporal.api.workflowservice.v1.IRespondNexusTaskCompletedRequest>, 'namespace'>;
/** The PollNexusTaskQueue fields a Nexus task's poll response echoes. */
type NexusPollRequest = Pick<NexusTaskPollRequest, 'pollerGroupId'>;

/** The JSON body of an external endpoint's response: an operation (`token`, `state`) or a Nexus failure. */
type NexusEndpointResponseJson = NexusFailureJson & { token?: unknown; state?: unknown };

/** The internal HandleNexusHttpRequest RPC (`server.api.historyservice.v1.HandleNexusHttpRequestRequest`). */
export interface HistoryNexusHttpRequest {
  endpointId?: string | null;
  service?: string | null;
  operation?: string | null;
  cancel?: boolean | null;
  url?: string | null;
  headersJson?: string | null;
  body?: Uint8Array | null;
  namespaceName?: string | null;
  taskQueue?: string | null;
}

/** The internal CompleteNexusOperationFromCallback RPC (`server.api.historyservice.v1.CompleteNexusOperationFromCallbackRequest`). */
export interface HistoryNexusCallbackRequest {
  namespaceName?: string | null;
  callbackToken?: string | null;
  operationState?: string | null;
  body?: Uint8Array | null;
  contentType?: string | null;
  headersJson?: string | null;
}

/** The History-store operations the Nexus subsystem uses. */
export type NexusStore = Pick<NativeAsyncEventStore,
  | 'appendHistory'
  | 'completeTask'
  | 'completeTaskAndAppendHistory'
  | 'finishCallbackHandlerTask'
  | 'getCallbackDelivery'
  | 'getNamespaceById'
  | 'getNexusEndpoint'
  | 'getNexusEndpointByName'
  | 'getNexusTaskByToken'
  | 'getTaskByToken'
  | 'getWorkflow'
  | 'getWorkflowHistoryChangeVersion'
  | 'listHistory'
  | 'startWorkflow'
  | 'waitForWorkflowHistoryChange'
>;

/**
 * Everything `NexusService` needs from the rest of the History service. Namespace resolution,
 * request/namespace authorization, workflow task scheduling and the completion-callback subsystem
 * stay owned by `TemporalWorkflowService`; Nexus only reaches them through these callbacks.
 */
export interface NexusServiceDependencies {
  /** Per-server callback base, when supplied by the host. */
  readonly callbackUrl?: string | undefined;
  /** History store; the workflow service passes its observed store so append side effects still fire. */
  readonly store: NexusStore;
  /** Dynamic configuration for Nexus payload limits and completion-callback retry backoff. */
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    'callbackRetryDelayMs' | 'workflowExecutionLimitsForNamespace'>;
  /** Matching client for direct (task-queue addressed) Nexus dispatch; undefined in single-process mode. */
  readonly matchingClient: Pick<MatchingPollClient,
    'dispatchNexusTask' | 'respondNexusTaskDispatch' | 'respondWorkerCommand'> | undefined;
  /** Per-destination circuit breaker shared by worker dispatch, external endpoints and callbacks. */
  readonly nexusCircuitBreaker: Pick<NexusDestinationCircuitBreaker, 'acquire' | 'recordSuccess' | 'recordRetryableFailure'>;
  /** Retry backoff for Nexus tasks whose attempt failed retryably. */
  readonly nexusRetryPolicyProvider: Pick<NexusRetryPolicyProvider, 'get'>;
  /** Origins an inbound endpoint request may name as its `callback` (TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS). */
  readonly nexusCallbackAllowedOrigins: ReadonlySet<string>;
  /**
   * Host patterns external endpoints may reach at non-public addresses; only hosts named exactly count
   * (TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES, read when the service is constructed if omitted).
   */
  readonly nexusExternalAllowedAddresses?: readonly string[];
  /** Resolves a request's namespace name (NOT_FOUND when it does not exist). */
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  /** Rejects a worker request whose namespace does not match the task token's namespace. */
  assertRequestNamespaceId(request: NamespacedRequest, namespaceId: string): Promise<void>;
  assertRequestTaskNamespace(request: NamespacedRequest, task: Pick<LeasedTask, 'namespaceId'>): Promise<void>;
  /** The workflow task (if any) to schedule after an operation event is appended to a run. */
  nextWorkflowTask(record: WorkflowRecord, history: Uint8Array[], key: WorkflowKey): NewTask[];
  workflowTaskScheduledEvent(eventId: number, record: WorkflowRecord, history: readonly Uint8Array[]): Promise<Uint8Array>;
  /** Hosts the namespace's callback allow-list names exactly; only these may be non-public addresses. */
  callbackExactHosts(url: URL, rules: readonly CallbackAllowedAddressRule[]): Set<string>;
  /** Callback destination patterns and their insecure HTTP policy. */
  callbackAllowedAddressRules(namespaceName: string): readonly CallbackAllowedAddressRule[];
  /** Circuit-breaker destination key for a callback URL. */
  callbackCircuitDestination(callbackUrl: string): string;
  /** Builds the NexusHandler start request for a completion-callback delivery, if its source is available. */
  nexusHandlerCallbackRequest(delivery: CallbackDeliveryRecord): Promise<NexusHandlerCallbackRequest | undefined>;
}

/** A circuit-breaker permit held while a worker-dispatched Nexus task is outstanding. */
interface NexusTaskCircuitPermit {
  permit: NexusCircuitBreakerPermit;
  expiresAt: number;
  namespaceId: string;
  destination: string;
  key: WorkflowKey;
  scheduledEventId: number;
}

/**
 * The Nexus subsystem of the History service: the caller-side state machine of Nexus operations
 * scheduled by workflows (and by standalone operations and inbound HTTP requests), from dispatch to
 * close.
 *
 * - Dispatch: builds the task for an operation's endpoint target (a worker task queue in some
 *   namespace, or an external HTTP endpoint), re-derives pending operation tasks for task refresh and
 *   reset, and admits worker-dispatched tasks through the per-destination circuit breaker.
 * - Worker path: the poll response for `nexus`, `nexus-cancel` and `nexus-handler-callback` tasks, and
 *   RespondNexusTaskCompleted/Failed (including direct-dispatch and worker-command task tokens).
 * - External endpoints: sends start/cancel requests to `external` endpoint targets and records the
 *   outcome, retrying retryable failures with the Nexus retry policy.
 * - Inbound HTTP: serves Nexus HTTP requests addressed to an endpoint (proxying external targets, or
 *   running an internal run that dispatches to the worker target and waits for its outcome) or
 *   directly to a namespace task queue, async completion callbacks from handlers
 *   (`completeNexusOperationFromCallback`), and delivers an internal run's outcome to the HTTP caller's
 *   callback URL.
 * - Timeouts: schedule-to-start, start-to-close and schedule-to-close.
 *
 * Invariants:
 * - Every outcome event is appended together with completing the task that produced it
 *   (`completeTaskAndAppendHistory`); losing that race means another worker already completed the
 *   task and is reported as NOT_FOUND. Terminal outcomes also invalidate the operation's other
 *   queued Nexus tasks.
 * - An operation's outcome is only recorded while it is open and its run is open; late results for a
 *   closed operation are acknowledged without effect.
 * - Callback URLs supplied by inbound callers are restricted to public destinations: IP literals are
 *   checked when the request is accepted (`isDisallowedIpLiteral`) and the resolved address again
 *   at connection time (`fetchPublicDestination`); only hosts the namespace allow-list names exactly may
 *   be non-public. Only forwardable headers (`isForwardableNexusHeader`) are passed between callers,
 *   workers and external endpoints.
 * - Every request to an external endpoint (start, cancel, and proxied inbound HTTP requests) goes
 *   through `fetchPublicDestination`, which checks the address the connection uses; only hosts that
 *   TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES names exactly may be non-public. A refused
 *   destination fails the request without retrying.
 * - A circuit-breaker permit is held per outstanding worker task and resolved exactly once: by the
 *   worker's response, a schedule-to-start timeout, or expiry.
 */
export class NexusService {
  private readonly nexusTaskCircuitPermits = new Map<string, NexusTaskCircuitPermit>();
  private readonly nexusTaskCircuitPermitsByOperation = new Map<string, Set<string>>();
  private nexusTaskCircuitPermitCleanupTimer: ReturnType<typeof setInterval> | undefined;
  private readonly nexusExternalAllowedAddresses: readonly string[];

  constructor(private readonly deps: NexusServiceDependencies) {
    this.nexusExternalAllowedAddresses = deps.nexusExternalAllowedAddresses ?? nexusExternalAllowedAddressesFromEnvironment();
  }

  private payloadExceedsBlobSizeLimit(
    namespaceName: string,
    payload: temporalProtoTypes.api.common.v1.IPayload,
  ): boolean {
    const { blobSizeLimitErrorBytes } = this.deps.config.workflowExecutionLimitsForNamespace(namespaceName);
    return temporal.api.common.v1.Payload.encode(payload).finish().byteLength > blobSizeLimitErrorBytes;
  }

  /**
   * Sends a request to an external endpoint, refusing it at connection time when the destination resolves to a
   * non-public address that TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES does not name exactly. Redirects
   * are returned, not followed.
   */
  private fetchExternalEndpoint(
    url: URL,
    init: { headers: Headers; body?: Uint8Array; signal: AbortSignal },
  ): Promise<Response> {
    // Workflow-supplied Nexus headers must not set connection-level headers such as Host or Transfer-Encoding.
    const headers = new Headers();
    const connectionOptions = connectionNominatedHeaderNames(init.headers.entries());
    init.headers.forEach((value, name) => {
      if (!isHopByHopHeader(name) && !connectionOptions.has(name.toLowerCase())) headers.append(name, value);
    });
    return fetchPublicDestination(url, { ...init, method: 'POST', headers },
      { allowedExactHosts: nexusExternalExactHosts(this.nexusExternalAllowedAddresses, url) });
  }

  async handleHistoryNexusHttpRequest(
    request: HistoryNexusHttpRequest,
    cancelled: () => boolean = () => false,
    onCancelled?: NonNullable<RpcCallContext['onCancelled']>,
  ): Promise<Record<string, unknown>> {
    const abortController = new AbortController();
    const removeCancellationListener = onCancelled?.(() => abortController.abort());
    if (cancelled()) abortController.abort();
    try {
      let headers: Record<string, string>;
      let requestUrl: URL;
      try {
        const parsedHeaders = JSON.parse(String(request.headersJson ?? '{}')) as unknown;
        if (!parsedHeaders || typeof parsedHeaders !== 'object' || Array.isArray(parsedHeaders)) {
          throw new Error('headersJson must contain an object');
        }
        headers = Object.fromEntries(Object.entries(parsedHeaders).map(([name, value]) => [name, String(value)]));
        requestUrl = new URL(required(request.url, 'url'));
      } catch (error) {
        throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : 'Invalid HTTP request data');
      }
      const response = request.namespaceName && request.taskQueue
        ? await this.handleNexusHttpRequestByNamespaceAndTaskQueue(
          required(request.namespaceName, 'namespaceName'),
          required(request.taskQueue, 'taskQueue'),
          required(request.service, 'service'),
          required(request.operation, 'operation'),
          request.cancel === true,
          requestUrl,
          headers,
          request.body instanceof Uint8Array ? request.body : new Uint8Array(),
          abortController.signal,
        )
        : await this.handleNexusHttpRequest(
          required(request.endpointId, 'endpointId'),
          required(request.service, 'service'),
          required(request.operation, 'operation'),
          request.cancel === true,
          requestUrl,
          headers,
          request.body instanceof Uint8Array ? request.body : new Uint8Array(),
          abortController.signal,
        );
      return {
        statusCode: response.statusCode,
        headersJson: JSON.stringify(response.headers),
        body: response.body,
      };
    } finally {
      removeCancellationListener?.();
    }
  }

  async getNexusEndpointAuthorizationNamespace(endpointId: string): Promise<string> {
    const record = await this.deps.store.getNexusEndpoint(endpointId);
    if (!record) return '';
    const endpoint = decodeMessage<temporalProtoTypes.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, record.endpointData);
    const namespace = endpoint.spec?.target?.worker?.namespace;
    return typeof namespace === 'string' ? namespace : '';
  }

  async completeHistoryNexusCallback(
    request: HistoryNexusCallbackRequest,
    cancelled: () => boolean = () => false,
    onCancelled?: NonNullable<RpcCallContext['onCancelled']>,
  ): Promise<Record<string, boolean>> {
    const abortController = new AbortController();
    const removeCancellationListener = onCancelled?.(() => abortController.abort());
    if (cancelled()) abortController.abort();
    let headers: Record<string, string>;
    try {
      try {
        const parsedHeaders = JSON.parse(String(request.headersJson ?? '{}')) as unknown;
        if (!parsedHeaders || typeof parsedHeaders !== 'object' || Array.isArray(parsedHeaders)) {
          throw new Error('headersJson must contain an object');
        }
        headers = Object.fromEntries(Object.entries(parsedHeaders).map(([name, value]) => [name, String(value)]));
      } catch (error) {
        throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : 'Invalid callback headers');
      }
      await this.completeNexusOperationFromCallback(
        required(request.namespaceName, 'namespaceName'),
        String(request.callbackToken ?? ''),
        String(request.operationState ?? ''),
        request.body instanceof Uint8Array ? request.body : new Uint8Array(),
        String(request.contentType ?? ''),
        headers,
        abortController.signal,
      );
      return { success: true };
    } finally {
      removeCancellationListener?.();
    }
  }

  async processExternalNexusTask(task: LeasedTask): Promise<void> {
    const record = await this.deps.store.getWorkflow(task);
    if (!record || !isOpenWorkflow(record.status)) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    let history = await this.deps.store.listHistory(task);
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!scheduled || nexusOperationClosed(history, task.scheduledEventId)) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const cancel = task.kind === 'nexus-external-cancel';
    const started = nexusOperationStarted(history, task.scheduledEventId);
    const cancelRequested = nexusCancelRequested(history, task.scheduledEventId);
    if (cancel && (!started || !cancelRequested)) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    if (!cancel && cancelRequested && !started) {
      const failure = nexusOperationFailure(scheduled, task.scheduledEventId, {
        message: 'Nexus operation was canceled before it started',
      });
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
        'nexusOperationCanceledEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          failure,
          requestId: String(scheduled.requestId ?? ''),
        });
      await this.appendNexusTaskResult(task, record, history, event, true);
      return;
    }

    const endpointId = String(scheduled.endpointId ?? '');
    const endpointRecord = endpointId ? await this.deps.store.getNexusEndpoint(endpointId) : undefined;
    const endpoint = endpointRecord
      ? decodeMessage<temporalProtoTypes.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, endpointRecord.endpointData)
      : undefined;
    const external = endpoint?.spec?.target?.external;
    let endpointUrl: URL;
    try {
      if (!external?.url) throw new Error('Nexus endpoint does not have an external URL target');
      const base = new URL(String(external.url));
      if (!['http:', 'https:'].includes(base.protocol) || !base.hostname || base.username || base.password || base.search || base.hash) {
        throw new Error('Nexus external endpoint URL must be an HTTP(S) URL prefix without credentials, query, or fragment');
      }
      const encodeSegment = (value: string): string => encodeURIComponent(value).replace(/[!'()*]/g,
        character => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
      const suffix = `${encodeSegment(String(scheduled.service ?? ''))}/${encodeSegment(String(scheduled.operation ?? ''))}${cancel ? '/cancel' : ''}`;
      endpointUrl = new URL(`${base.href.endsWith('/') ? base.href : `${base.href}/`}${suffix}`);
      if (cancel) {
        const operationToken = String(started?.operationToken ?? started?.operationId ?? '');
        if (!operationToken) throw new Error('Started Nexus operation has no operation token');
        endpointUrl.searchParams.set('token', operationToken);
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Nexus external endpoint URL is invalid';
      if (cancel) {
        await this.failNexusCancelRequest(task, { failure: nexusExternalHandlerFailure(400, { message }) });
      } else {
        const failure = nexusOperationFailure(scheduled, task.scheduledEventId,
          nexusExternalHandlerFailure(400, { message }));
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure,
            requestId: String(scheduled.requestId ?? ''),
          });
        await this.appendNexusTaskResult(task, record, history, event, true);
      }
      return;
    }

    const requestTimeoutMs = nexusExternalRequestTimeout(task, scheduled, history);
    const headers = new Headers();
    try {
      for (const [name, value] of Object.entries(nexusWorkerHeader(scheduled.nexusHeader))) headers.set(name, value);
      headers.set('Nexus-Request-Id', String(scheduled.requestId ?? ''));
      headers.set('Request-Timeout', `${requestTimeoutMs}ms`);
      if (!cancel) {
        const callerNamespace = await this.deps.store.getNamespaceById(record.namespaceId);
        if (!callerNamespace) throw new Error('Caller namespace was not found');
        const callbackUrl = new URL(nexusCallbackUrl(callerNamespace.name, this.deps.callbackUrl));
        callbackUrl.searchParams.set('callback', 'true');
        endpointUrl.searchParams.set('callback', callbackUrl.toString());
        headers.set('Nexus-Callback-Token', nexusCompletionToken(task.taskToken, String(scheduled.requestId ?? '')));
        const operationTimeoutMs = durationMilliseconds(scheduled.scheduleToCloseTimeout);
        if (operationTimeoutMs > 0) headers.set('Operation-Timeout', `${operationTimeoutMs}ms`);
        const linkHeader = nexusHttpLinkHeader(nexusCallerLinks(record, callerNamespace.name, task.scheduledEventId, scheduled));
        if (linkHeader) headers.set('Nexus-Link', linkHeader);
      } else {
        headers.set('Nexus-Operation-Token', String(started?.operationToken ?? started?.operationId ?? ''));
      }
      // Headers accepts control characters that no request can carry.
      for (const [name, value] of headers) {
        if (!isNexusHttpHeaderValue(value)) throw new Error(`Nexus header ${name} contains an invalid character`);
      }
    } catch (error) {
      const failure = nexusExternalHandlerFailure(400, {
        message: error instanceof Error ? error.message : 'Nexus request contains an invalid header',
      });
      if (cancel) {
        await this.failNexusCancelRequest(task, { failure });
      } else {
        const operationFailure = nexusOperationFailure(scheduled, task.scheduledEventId, failure);
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: operationFailure,
            requestId: String(scheduled.requestId ?? ''),
          });
        await this.appendNexusTaskResult(task, record, history, event, true);
      }
      return;
    }

    const input = cancel ? { body: new Uint8Array(), contentType: '' } : nexusPayloadHttpContent(scheduled.input);
    const inputBytes = Buffer.from(input.body);
    if (!cancel) {
      if (input.contentType) headers.set('Content-Type', input.contentType);
      for (const [name, value] of Object.entries(input.headers ?? {})) headers.set(name, value);
    }

    const circuitDestination = nexusCircuitDestination(scheduled) || endpointUrl.origin;
    const circuitAdmission = this.deps.nexusCircuitBreaker.acquire(record.namespaceId, circuitDestination, requestTimeoutMs + 1_000);
    if (!circuitAdmission.allowed) {
      await this.deferNexusTaskForCircuitBreaker(task, circuitAdmission.retryAt);
      return;
    }
    const circuitPermit = circuitAdmission.permit;

    let response: Response;
    let responseBody: Uint8Array;
    try {
      response = await this.fetchExternalEndpoint(endpointUrl, {
        headers,
        ...(cancel ? {} : { body: inputBytes }),
        signal: AbortSignal.timeout(requestTimeoutMs),
      });
      responseBody = await readNexusHttpResponseBody(response);
    } catch (error) {
      // A refused destination is a configuration problem, not an unhealthy endpoint: fail without retrying.
      const refused = error instanceof NonPublicDestinationError && !error.transient;
      const retryable = !(error instanceof RangeError) && !refused;
      if (retryable) this.deps.nexusCircuitBreaker.recordRetryableFailure(circuitPermit);
      else this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
      if (!await this.deps.store.getTaskByToken(task.taskToken)) return;
      const failure = nexusExternalHandlerFailure(retryable ? 503 : refused ? 400 : 413, {
        message: error instanceof Error ? error.message : 'Nexus endpoint request failed',
      }, retryable);
      if (cancel) await this.failNexusCancelRequest(task, { failure });
      else {
        const currentRecord = await this.deps.store.getWorkflow(task);
        if (!currentRecord || !isOpenWorkflow(currentRecord.status)) {
          await this.deps.store.completeTask(task.taskToken);
          return;
        }
        const currentHistory = await this.deps.store.listHistory(task);
        if (nexusOperationClosed(currentHistory, task.scheduledEventId)) {
          await this.deps.store.completeTask(task.taskToken);
          return;
        }
        const operationFailure = nexusOperationFailure(scheduled, task.scheduledEventId, failure);
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: operationFailure,
            requestId: String(scheduled.requestId ?? ''),
          });
        if (retryable) await this.retryNexusTask(task);
        else await this.appendNexusTaskResult(task, currentRecord, currentHistory, event, true);
      }
      return;
    }

    if (!await this.deps.store.getTaskByToken(task.taskToken)) return;
    const currentRecord = await this.deps.store.getWorkflow(task);
    if (!currentRecord || !isOpenWorkflow(currentRecord.status)) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    history = await this.deps.store.listHistory(task);
    if (nexusOperationClosed(history, task.scheduledEventId)) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const currentScheduled = nexusOperationScheduled(history, task.scheduledEventId) ?? scheduled;
    const responseLinks = linksFromNexusLinks(nexusHandlerLinks(response.headers.get('Nexus-Link')));
    const responseText = Buffer.from(responseBody).toString('utf8');
    const responseJson = (): NexusEndpointResponseJson | undefined => {
      if (!responseText) return undefined;
      try {
        const parsed: unknown = JSON.parse(responseText);
        // Untrusted JSON from the endpoint: every field is read defensively.
        return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed as NexusEndpointResponseJson : undefined;
      } catch { return undefined; }
    };
    const retryableHttpFailure = response.status >= 400 && response.status !== 424 &&
      nexusHandlerFailureIsRetryable(nexusExternalHandlerFailure(
        response.status,
        responseJson(),
        nexusHttpRetryableOverride(response),
        responseText || response.statusText,
      ));
    if (retryableHttpFailure) this.deps.nexusCircuitBreaker.recordRetryableFailure(circuitPermit);
    else this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
    if (cancel) {
      if (response.status === 202) {
        await this.completeNexusCancelRequest(task, { response: { cancelOperation: {} } });
        return;
      }
      const failure = nexusExternalHandlerFailure(response.status, responseJson(),
        nexusHttpRetryableOverride(response), responseText || response.statusText);
      await this.failNexusCancelRequest(task, { failure });
      return;
    }

    const requestId = String(currentScheduled.requestId ?? '');
    if (response.status === 200) {
      const operationState = response.headers.get('Nexus-Operation-State')?.toLowerCase();
      if (operationState && operationState !== 'succeeded') {
        const failure = nexusExternalHandlerFailure(400, {
          message: `Nexus endpoint returned HTTP 200 with operation state ${operationState}`,
        });
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: nexusOperationFailure(currentScheduled, task.scheduledEventId, failure),
            requestId,
          });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      let result: temporalProtoTypes.api.common.v1.IPayload | undefined;
      try {
        const contentType = response.headers.get('content-type') ?? '';
        const contentHeaders = nexusHttpContentHeaders(response.headers);
        if (responseBody.length || contentType || Object.keys(contentHeaders).length) {
          result = nexusHttpPayload(responseBody, contentType, contentHeaders);
        }
      } catch {
        const failure = nexusExternalHandlerFailure(400, { message: 'Nexus endpoint returned an invalid Temporal payload' }, false);
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: nexusOperationFailure(currentScheduled, task.scheduledEventId, failure),
            requestId,
          });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
        'nexusOperationCompletedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          result,
          requestId,
        }, Date.now(), { links: responseLinks });
      await this.appendNexusTaskResult(task, currentRecord, history, event, true);
      return;
    }
    if (response.status === 201) {
      const operationInfo = responseJson();
      const operationToken = String(operationInfo?.token ?? '');
      const operationState = String(operationInfo?.state ?? 'running').toLowerCase();
      if (!['running', 'succeeded', 'failed', 'canceled'].includes(operationState)) {
        const failure = nexusExternalHandlerFailure(400, {
          message: `Nexus endpoint returned unsupported operation state ${operationState}`,
        });
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: nexusOperationFailure(currentScheduled, task.scheduledEventId, failure),
            requestId,
          });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      if (operationState === 'succeeded') {
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
          'nexusOperationCompletedEventAttributes', { scheduledEventId: task.scheduledEventId, requestId },
          Date.now(), { links: responseLinks });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      if (operationState === 'failed' || operationState === 'canceled') {
        const cause = {
          message: `Nexus operation reported state ${operationState}`,
        };
        const failure = nexusOperationFailure(currentScheduled, task.scheduledEventId,
          operationState === 'canceled' ? nexusCanceledFailure(cause) : cause);
        const canceled = operationState === 'canceled';
        const event = historyEvent(currentRecord.nextEventId,
          canceled ? EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED : EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          canceled ? 'nexusOperationCanceledEventAttributes' : 'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure,
            requestId,
          });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      if (!operationToken) {
        const failure = nexusExternalHandlerFailure(400, {
          message: 'Nexus endpoint returned HTTP 201 without an operation token',
        });
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: nexusOperationFailure(currentScheduled, task.scheduledEventId, failure),
            requestId,
          });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      const existingStarted = nexusOperationStarted(history, task.scheduledEventId);
      if (existingStarted) {
        const existingToken = String(existingStarted.operationToken ?? existingStarted.operationId ?? '');
        if (existingToken === operationToken) {
          await this.deps.store.completeTask(task.taskToken);
          return;
        }
        const failure = nexusOperationFailure(currentScheduled, task.scheduledEventId, {
          message: 'Nexus endpoint returned a different operation token for the replayed request ID',
        }, existingStarted);
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', { scheduledEventId: task.scheduledEventId, failure, requestId });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      const startedAt = Date.now();
      const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
        'nexusOperationStartedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          operationId: operationToken,
          operationToken,
          requestId,
        }, startedAt, { links: responseLinks });
      const startToCloseMs = durationMilliseconds(currentScheduled.startToCloseTimeout);
      const additionalTasks: NewTask[] = startToCloseMs > 0 ? [{
        ...workflowKey(currentRecord), kind: 'timeout', taskQueue: '', scheduledEventId: task.scheduledEventId,
        timeoutType: 'nexus-start-to-close', availableAt: startedAt + startToCloseMs,
      }] : [];
      const pendingCancel = nexusCancelRequested(history, task.scheduledEventId);
      if (pendingCancel) additionalTasks.push(await this.nexusCancelTask(currentRecord, currentScheduled, task.scheduledEventId, pendingCancel.eventId));
      await this.appendNexusTaskResult(task, currentRecord, history, event, false, additionalTasks);
      return;
    }
    if (response.status === 424) {
      const operationFailure = responseJson();
      const operationDetails = operationFailure?.details as { state?: unknown } | null | undefined;
      const operationState = String(operationDetails?.state ?? response.headers.get('Nexus-Operation-State') ?? '').toLowerCase();
      if (!['failed', 'canceled'].includes(operationState)) {
        const handlerFailure = nexusExternalHandlerFailure(424, operationFailure, false,
          responseText || 'Nexus endpoint returned HTTP 424 without a failed or canceled operation state');
        const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', {
            scheduledEventId: task.scheduledEventId,
            failure: nexusOperationFailure(currentScheduled, task.scheduledEventId, handlerFailure),
            requestId,
          });
        await this.appendNexusTaskResult(task, currentRecord, history, event, true);
        return;
      }
      const canceled = operationState === 'canceled';
      const cause = nexusExternalFailureFromJson(operationFailure ?? { message: `Nexus operation ${operationState}` });
      const failure = nexusOperationFailure(currentScheduled, task.scheduledEventId, canceled ? nexusCanceledFailure(cause) : cause);
      const event = historyEvent(currentRecord.nextEventId,
        canceled ? EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED : EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
        canceled ? 'nexusOperationCanceledEventAttributes' : 'nexusOperationFailedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          failure,
          requestId,
        });
      await this.appendNexusTaskResult(task, currentRecord, history, event, true);
      return;
    }

    const failure = nexusExternalHandlerFailure(response.status, responseJson(), nexusHttpRetryableOverride(response),
      responseText || response.statusText || `Unexpected Nexus HTTP status ${response.status}`);
    if (nexusHandlerFailureIsRetryable(failure)) {
      await this.retryNexusTask(task);
      return;
    }
    const event = historyEvent(currentRecord.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
      'nexusOperationFailedEventAttributes', {
        scheduledEventId: task.scheduledEventId,
        failure: nexusOperationFailure(currentScheduled, task.scheduledEventId, failure),
        requestId,
      });
    await this.appendNexusTaskResult(task, currentRecord, history, event, true);
  }

  async processNexusTimeout(task: LeasedTask, record: WorkflowRecord, history: Uint8Array[]): Promise<void> {
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!scheduled || nexusOperationClosed(history, task.scheduledEventId)) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const started = nexusOperationStarted(history, task.scheduledEventId);
    if (task.timeoutType === 'nexus-schedule-to-start' && started) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    if (task.timeoutType === 'nexus-start-to-close' && !started) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const scheduledEvent = history.find(data => historyEventId(data) === task.scheduledEventId);
    const startedEvent = started && history.find(data => historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
      Number(eventAttributes(data, 'nexusOperationStartedEventAttributes')?.scheduledEventId ?? 0) === task.scheduledEventId);
    const configuredTimeout = task.timeoutType === 'nexus-schedule-to-close'
      ? scheduled.scheduleToCloseTimeout
      : task.timeoutType === 'nexus-schedule-to-start'
        ? scheduled.scheduleToStartTimeout
        : scheduled.startToCloseTimeout;
    const timeoutMs = durationMilliseconds(configuredTimeout);
    if (timeoutMs <= 0) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const baseEvent = task.timeoutType === 'nexus-start-to-close' ? startedEvent : scheduledEvent;
    if (!baseEvent) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const eventTime = timestampMilliseconds(decodeHistoryEvent(baseEvent).eventTime);
    const deadline = Math.max(eventTime + timeoutMs, task.availableAt ?? 0);
    if (deadline > Date.now()) {
      await this.deps.store.completeTaskAndAppendHistory(task.taskToken, record, [], {
        newTasks: [{
          ...workflowKey(record),
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: task.scheduledEventId,
          timeoutType: task.timeoutType!,
          availableAt: deadline,
          attempt: Math.max(0, task.attempt - 1),
        }],
      });
      return;
    }
    if (task.timeoutType === 'nexus-schedule-to-start') {
      await this.recordNexusScheduleToStartCircuitFailure(record, scheduled, task);
    }
    const requestId = String(scheduled.requestId ?? '');
    const failure = nexusOperationFailure(scheduled, task.scheduledEventId,
      { message: 'operation timed out', timeoutFailureInfo: { timeoutType: nexusTimeoutType(task) } }, started);
    const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
      'nexusOperationTimedOutEventAttributes', {
        scheduledEventId: task.scheduledEventId,
        failure,
        requestId,
      });
    const events = [event];
    const workflowTasks = this.deps.nextWorkflowTask(record, history, record);
    if (workflowTasks.length) {
      const scheduledEventId = record.nextEventId + events.length;
      events.push(await this.deps.workflowTaskScheduledEvent(scheduledEventId, record, history));
      for (const workflowTask of workflowTasks) workflowTask.scheduledEventId = scheduledEventId;
    }
    const callbackTasks = record.workflowType === internalNexusHttpWorkflowType && started
      ? this.nexusHttpCallbackTasks(record, history, task.scheduledEventId)
      : [];
    await this.deps.store.completeTaskAndAppendHistory(task.taskToken, record, events, {
      newTasks: [...workflowTasks, ...callbackTasks],
      status: nexusTaskWorkflowStatus(record, event),
      invalidateTasks: [
        { kind: 'nexus', scheduledEventId: task.scheduledEventId, includeQueued: true },
        { kind: 'nexus-cancel', scheduledEventId: task.scheduledEventId, includeQueued: true },
        { kind: 'nexus-external', scheduledEventId: task.scheduledEventId, includeQueued: true },
        { kind: 'nexus-external-cancel', scheduledEventId: task.scheduledEventId, includeQueued: true },
      ],
    });
  }

  async handleNexusHttpRequestByNamespaceAndTaskQueue(
    namespaceName: string,
    taskQueue: string,
    service: string,
    operation: string,
    cancel: boolean,
    requestUrl: URL,
    requestHeaders: Record<string, string>,
    body: Uint8Array,
    signal?: AbortSignal,
  ): Promise<NexusHttpResponse> {
    requestHeaders = stripConnectionNominatedHeaders(requestHeaders);
    if (!service || !operation) return nexusHttpError(400, 'BAD_REQUEST', 'Service and operation names are required');
    validateIdentifierLength(namespaceName, 'Namespace', 'namespace');
    validateIdentifierLength(taskQueue, 'TaskQueue', 'taskQueue');
    validateIdentifierLength(service, 'Service', 'service');
    validateIdentifierLength(operation, 'Operation', 'operation');

    let namespace: NamespaceRecord;
    let requestTimeoutMs: number;
    let operationTimeoutMs: number;
    try {
      namespace = await this.deps.getNamespaceAsync(namespaceName);
      requestTimeoutMs = nexusHttpRequestTimeoutMs(requestHeaders['request-timeout']);
      operationTimeoutMs = cancel ? 0 : nexusHttpDuration(requestHeaders['operation-timeout'], 0);
    } catch (error) {
      if (error instanceof RpcError && error.code === status.NOT_FOUND) {
        return nexusHttpError(404, 'NOT_FOUND', error.message);
      }
      return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid Nexus request');
    }

    const requestId = requestHeaders['nexus-request-id'] || randomUUID();
    try {
      validateIdentifierLength(requestId, 'RequestId', 'requestId');
    } catch (error) {
      return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid request ID');
    }

    const callbackHeaders: Record<string, string> = {};
    const nexusHeaders: Record<string, string> = {};
    let requestLinks: temporalProtoTypes.api.nexus.v1.ILink[];
    try {
      requestLinks = cancel ? [] : nexusHttpLinksFromHeader(requestHeaders['nexus-link']);
    } catch (error) {
      return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid Nexus-Link header');
    }
    const protocolHeaders = new Set([
      'content-type', 'request-timeout', 'operation-timeout', 'nexus-request-id',
      'nexus-operation-token', 'nexus-operation-state', 'nexus-callback-url', 'nexus-link',
    ]);
    const connectionOptions = connectionNominatedHeaderNames(Object.entries(requestHeaders));
    for (const [name, value] of Object.entries(requestHeaders)) {
      const lowerName = name.toLowerCase();
      if (connectionOptions.has(lowerName)) continue;
      if (lowerName.startsWith('nexus-callback-')) {
        if (lowerName !== 'nexus-callback-url') callbackHeaders[name.slice('nexus-callback-'.length)] = value;
        continue;
      }
      if (!isForwardableNexusHeader(lowerName, connectionOptions) || protocolHeaders.has(lowerName)) continue;
      nexusHeaders[name] = value;
    }

    let request: RpcRequest;
    if (cancel) {
      const operationToken = requestHeaders['nexus-operation-token'] || requestUrl.searchParams.get('token') || '';
      if (!operationToken) {
        return nexusHttpError(400, 'BAD_REQUEST', 'Nexus-Operation-Token or token query parameter is required');
      }
      request = {
        header: JSON.stringify(nexusHeaders),
        scheduledTime: timestamp(Date.now()),
        capabilities: { temporalFailureResponses: requestHeaders['temporal-nexus-failure-support'] === 'true' },
        cancelOperation: { service, operation, operationId: operationToken, operationToken },
      };
    } else {
      const callbackUrl = requestUrl.searchParams.get('callback') || requestHeaders['nexus-callback-url'] || '';
      if (callbackUrl) {
        try {
          const parsed = new URL(callbackUrl);
          if (!['http:', 'https:'].includes(parsed.protocol) || !parsed.hostname || parsed.username || parsed.password || parsed.hash) {
            throw new Error('callback must be an HTTP(S) URL without credentials');
          }
          const rules = this.deps.callbackAllowedAddressRules(namespace.name);
          const host = parsed.host.toLowerCase();
          let allowed = false;
          for (const rule of rules) {
            if (!callbackAddressPatternMatchesUrl(rule.pattern, parsed)) continue;
            if (parsed.protocol === 'http:' && !rule.allowInsecure) {
              throw new Error(`callback address ${host} does not allow insecure connections`);
            }
            allowed = true;
            break;
          }
          if (!allowed) throw new Error(`callback host ${host} does not match the namespace callback allow-list`);
          if (isDisallowedIpLiteral(parsed.hostname, this.deps.callbackExactHosts(parsed, rules))) {
            throw new Error('callback host is a non-public address that the namespace callback allow-list does not name exactly');
          }
        } catch (error) {
          return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid callback URL');
        }
      }
      const payload = nexusHttpPayload(body, requestHeaders['content-type'] ?? '', nexusHttpContentHeaders(requestHeaders));
      if (this.payloadExceedsBlobSizeLimit(namespace.name, payload)) {
        return nexusHttpError(400, 'BAD_REQUEST', 'input exceeds size limit');
      }
      request = {
        header: JSON.stringify(nexusHeaders),
        scheduledTime: timestamp(Date.now()),
        capabilities: { temporalFailureResponses: requestHeaders['temporal-nexus-failure-support'] === 'true' },
        startOperation: {
          service,
          operation,
          requestId,
          ...(callbackUrl ? { callback: callbackUrl } : {}),
          payload,
          ...(requestLinks.length ? { links: requestLinks } : {}),
          ...(Object.keys(callbackHeaders).length ? { callbackHeader: JSON.stringify(callbackHeaders) } : {}),
        },
      };
    }

    if (!this.deps.matchingClient) return nexusHttpError(503, 'UNAVAILABLE', 'Nexus Matching service is unavailable', true);
    const dispatch = await this.deps.matchingClient.dispatchNexusTask(
      namespace.id, taskQueue, request, requestTimeoutMs, signal, operationTimeoutMs,
    );
    if (dispatch.timedOut) return nexusHttpError(520, 'UPSTREAM_TIMEOUT', 'upstream timeout', true);

    let failure: NexusFailure | undefined;
    if (typeof dispatch.failureJson === 'string' && dispatch.failureJson) {
      try {
        const parsed = JSON.parse(dispatch.failureJson) as unknown;
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('failure must be an object');
        // The worker's Failure, which Matching relayed as JSON.
        failure = parsed as NexusFailure;
      } catch {
        return nexusHttpError(500, 'INTERNAL', 'Nexus worker returned an invalid failure');
      }
    }
    return nexusHttpResponseFromDirectDispatch(dispatch.response, failure);
  }

  async handleNexusHttpRequest(
    endpointId: string,
    service: string,
    operation: string,
    cancel: boolean,
    requestUrl: URL,
    requestHeaders: Record<string, string>,
    body: Uint8Array,
    signal?: AbortSignal,
  ): Promise<NexusHttpResponse> {
    requestHeaders = stripConnectionNominatedHeaders(requestHeaders);
    if (!service || !operation) return nexusHttpError(400, 'BAD_REQUEST', 'Service and operation names are required');
    throwIfNexusRequestAborted(signal);
    const endpointRecord = await this.deps.store.getNexusEndpoint(endpointId);
    throwIfNexusRequestAborted(signal);
    if (!endpointRecord) return nexusHttpError(404, 'NOT_FOUND', `Nexus endpoint ${endpointId} was not found`);
    const endpoint = decodeMessage<temporalProtoTypes.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, endpointRecord.endpointData);
    const worker = endpoint.spec?.target?.worker;
    const external = endpoint.spec?.target?.external;
    if (external) {
      return this.proxyNexusHttpRequest(String(external.url ?? ''), service, operation, cancel,
        requestUrl, requestHeaders, body, signal);
    }
    if (!worker) return nexusHttpError(501, 'NOT_IMPLEMENTED', 'Nexus endpoint has no supported target');

    let workerNamespace: NamespaceRecord;
    let taskQueue: string;
    let requestTimeoutMs: number;
    let operationTimeoutMs: number;
    let callbackUrl: string;
    try {
      workerNamespace = await this.deps.getNamespaceAsync(required(worker.namespace, 'Nexus endpoint target namespace'));
      throwIfNexusRequestAborted(signal);
      taskQueue = required(worker.taskQueue, 'Nexus endpoint target taskQueue');
      requestTimeoutMs = nexusHttpRequestTimeoutMs(requestHeaders['request-timeout']);
      operationTimeoutMs = cancel ? 0 : nexusHttpDuration(requestHeaders['operation-timeout'], 0);
      const callback = cancel ? '' : requestUrl.searchParams.get('callback') ?? '';
      if (callback) {
        const parsed = new URL(callback);
        if (!['http:', 'https:'].includes(parsed.protocol) || !parsed.hostname || parsed.username || parsed.password || parsed.hash) {
          throw new Error('callback must be an HTTP(S) URL without credentials');
        }
        if (!this.deps.nexusCallbackAllowedOrigins.has(parsed.origin)) {
          throw new Error(`callback origin ${parsed.origin} is not in TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS`);
        }
      }
      callbackUrl = callback;
    } catch (error) {
      throwIfNexusRequestAborted(signal);
      return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid Nexus request');
    }

    if (cancel) {
      return this.cancelNexusHttpOperation(endpointId, service, operation, requestUrl, requestHeaders, signal);
    }

    let inputPayload: temporalProtoTypes.api.common.v1.IPayload;
    try {
      inputPayload = nexusHttpPayload(body, requestHeaders['content-type'] ?? '', nexusHttpContentHeaders(requestHeaders));
    }
    catch { return nexusHttpError(400, 'BAD_REQUEST', 'Invalid Nexus payload'); }
    if (this.payloadExceedsBlobSizeLimit(workerNamespace.name, inputPayload)) {
      return nexusHttpError(400, 'BAD_REQUEST', 'input exceeds size limit');
    }

    const runId = randomUUID();
    const workflowId = `${internalNexusHttpWorkflowPrefix}${randomUUID()}`;
    const requestId = requestHeaders['nexus-request-id'] || randomUUID();
    try {
      validateIdentifierLength(requestId, 'RequestId', 'requestId');
    } catch (error) {
      return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid request ID');
    }
    const startedAt = Date.now();
    const key: WorkflowKey = { namespaceId: workerNamespace.id, workflowId, runId };
    // NexusOperationScheduledEventAttributes.nexus_header is a map<string, string>; the server also keeps the HTTP
    // caller's callback URL and headers there, under fields `nexusWorkerHeader` removes before forwarding.
    const nexusHeader: Record<string, string> = {};
    const callbackHeaders: Record<string, string> = {};
    const connectionOptions = connectionNominatedHeaderNames(Object.entries(requestHeaders));
    for (const [name, value] of Object.entries(requestHeaders)) {
      const lowerName = name.toLowerCase();
      if (connectionOptions.has(lowerName)) continue;
      if (lowerName.startsWith('nexus-callback-')) {
        callbackHeaders[name.slice('nexus-callback-'.length)] = value;
        continue;
      }
      if (!isForwardableNexusHeader(lowerName, connectionOptions) || lowerName === 'content-type' || lowerName === 'request-timeout' ||
        lowerName === 'operation-timeout' || lowerName === 'nexus-request-id' || lowerName === 'nexus-operation-token' ||
        lowerName === 'nexus-operation-state' || lowerName.startsWith(internalNexusHttpFieldPrefix)) continue;
      if (lowerName === 'nexus-link') {
        try {
          nexusHttpLinksFromHeader(value);
        } catch (error) {
          return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid Nexus-Link header');
        }
        nexusHeader[internalNexusHttpLinksField] = value;
        continue;
      }
      nexusHeader[name] = value;
    }
    if (callbackUrl) nexusHeader[internalNexusHttpCallbackUrlField] = callbackUrl;
    if (Object.keys(callbackHeaders).length) nexusHeader[internalNexusHttpCallbackHeadersField] = JSON.stringify(callbackHeaders);

    const scheduleToStartTimeout = durationSeconds(requestTimeoutMs);
    const scheduleToCloseTimeout = operationTimeoutMs > 0 ? durationSeconds(operationTimeoutMs) : undefined;
    const scheduledAttributes = {
      endpoint: endpointRecord.name,
      endpointId,
      service,
      operation,
      input: inputPayload,
      scheduleToStartTimeout,
      ...(scheduleToCloseTimeout ? { scheduleToCloseTimeout } : {}),
      nexusHeader,
      requestId,
    };
    const startedEvent = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      'workflowExecutionStartedEventAttributes', {
        workflowType: { name: internalNexusHttpWorkflowType },
        taskQueue: { name: taskQueue },
        workflowTaskTimeout: durationSeconds(10_000),
        originalExecutionRunId: runId,
        firstExecutionRunId: runId,
        attempt: 1,
        requestId,
        identity: 'nexus-http',
        propagatedNexusSerializationContext: {
          endpoint: endpointRecord.name,
          service,
          operation,
        },
      }, startedAt);
    const scheduledEvent = historyEvent(2, EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
      'nexusOperationScheduledEventAttributes', scheduledAttributes, startedAt);
    const additionalTasks: NewTask[] = [{
      ...key,
      kind: 'nexus',
      taskQueue,
      taskQueueNamespaceId: workerNamespace.id,
      scheduledEventId: 2,
      availableAt: startedAt,
    }, {
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 2,
      timeoutType: 'nexus-schedule-to-start',
      availableAt: startedAt + requestTimeoutMs,
    }];
    if (operationTimeoutMs > 0) additionalTasks.push({
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 2,
      timeoutType: 'nexus-schedule-to-close',
      availableAt: startedAt + operationTimeoutMs,
    });
    throwIfNexusRequestAborted(signal);
    const created = await this.deps.store.startWorkflow({
      ...key,
      requestId,
      workflowType: internalNexusHttpWorkflowType,
      taskQueue,
      startedAt,
      events: [startedEvent, scheduledEvent],
      taskScheduledEventId: 2,
      additionalTasks,
      scheduleWorkflowTask: false,
    });
    if (!created) return nexusHttpError(409, 'CONFLICT', 'Nexus operation could not be admitted');

    const deadline = startedAt + requestTimeoutMs;
    const clientToken = nexusHttpOperationToken(key, 2, endpointId);
    throwIfNexusRequestAborted(signal);
    let historyChangeVersion = await this.deps.store.getWorkflowHistoryChangeVersion(key);
    for (;;) {
      throwIfNexusRequestAborted(signal);
      const record = await this.deps.store.getWorkflow(key);
      const history = record ? await this.deps.store.listHistory(key) : [];
      throwIfNexusRequestAborted(signal);
      const outcome = nexusHttpResponseFromHistory(record, history, 2, endpointId, clientToken);
      if (outcome) return outcome;
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throwIfNexusRequestAborted(signal);
        await this.expireNexusHttpRequest(key, endpointId, 2);
        const latest = await this.deps.store.getWorkflow(key);
        const latestHistory = latest ? await this.deps.store.listHistory(key) : [];
        return nexusHttpResponseFromHistory(latest, latestHistory, 2, endpointId, clientToken) ??
          nexusHttpError(408, 'REQUEST_TIMEOUT', 'Nexus request timed out');
      }
      await this.deps.store.waitForWorkflowHistoryChange(key, historyChangeVersion, Math.min(1_000, remaining), signal);
      throwIfNexusRequestAborted(signal);
      historyChangeVersion = await this.deps.store.getWorkflowHistoryChangeVersion(key);
    }
  }

  private async proxyNexusHttpRequest(
    endpointPrefix: string,
    service: string,
    operation: string,
    cancel: boolean,
    requestUrl: URL,
    requestHeaders: Record<string, string>,
    body: Uint8Array,
    callerSignal?: AbortSignal,
  ): Promise<NexusHttpResponse> {
    let target: URL;
    let timeoutMs: number;
    try {
      const base = new URL(endpointPrefix);
      if (!['http:', 'https:'].includes(base.protocol) || !base.hostname || base.username || base.password || base.search || base.hash) {
        throw new Error('Nexus external endpoint URL must be an HTTP(S) URL prefix without credentials, query, or fragment');
      }
      const encodeSegment = (value: string): string => encodeURIComponent(value).replace(/[!'()*]/g,
        character => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
      const suffix = `${encodeSegment(service)}/${encodeSegment(operation)}${cancel ? '/cancel' : ''}`;
      target = new URL(`${base.href.endsWith('/') ? base.href : `${base.href}/`}${suffix}`);
      for (const [name, value] of requestUrl.searchParams) target.searchParams.append(name, value);
      timeoutMs = nexusHttpRequestTimeoutMs(requestHeaders['request-timeout']);
    } catch (error) {
      return nexusHttpError(400, 'BAD_REQUEST', error instanceof Error ? error.message : 'Invalid Nexus endpoint URL');
    }
    const headers = new Headers();
    const connectionOptions = connectionNominatedHeaderNames(Object.entries(requestHeaders));
    try {
      for (const [name, value] of Object.entries(requestHeaders)) {
        if (isForwardableNexusHeader(name, connectionOptions)) headers.set(name, value);
      }
      headers.set('request-timeout', `${timeoutMs}ms`);
      const response = await this.fetchExternalEndpoint(target, {
        headers,
        body,
        signal: callerSignal
          ? AbortSignal.any([callerSignal, AbortSignal.timeout(timeoutMs)])
          : AbortSignal.timeout(timeoutMs),
      });
      const responseBody = await readNexusHttpResponseBody(response);
      const responseHeaders: Record<string, string> = {};
      const responseConnectionOptions = connectionNominatedHeaderNames(response.headers.entries());
      for (const [name, value] of response.headers) {
        if (responseConnectionOptions.has(name)) continue;
        // The body is relayed as received, so the headers that describe it (such as content-encoding) go with it.
        if (proxiedNexusResponseHeaders.has(name) || (name.startsWith('content-') && name !== 'content-length')) {
          responseHeaders[name] = value;
        }
      }
      return { statusCode: response.status, headers: responseHeaders, body: responseBody };
    } catch (error) {
      if (callerSignal?.aborted) throw nexusAbortError();
      if (error instanceof NonPublicDestinationError && !error.transient) {
        return nexusHttpError(400, 'BAD_REQUEST', error.message, false);
      }
      const timedOut = error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError');
      return nexusHttpError(timedOut ? 408 : 502, timedOut ? 'REQUEST_TIMEOUT' : 'UPSTREAM_TIMEOUT',
        error instanceof Error ? error.message : 'Nexus endpoint request failed', true);
    }
  }

  private async cancelNexusHttpOperation(
    endpointId: string,
    service: string,
    operation: string,
    requestUrl: URL,
    requestHeaders: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<NexusHttpResponse> {
    throwIfNexusRequestAborted(signal);
    const token = requestHeaders['nexus-operation-token'] || requestUrl.searchParams.get('token') || '';
    if (!token.startsWith('nx1.')) return nexusHttpError(400, 'BAD_REQUEST', 'A valid Nexus-Operation-Token or token query parameter is required');
    let decoded: { version: number; namespaceId: string; workflowId: string; runId: string; scheduledEventId: number; endpointId: string };
    try {
      decoded = JSON.parse(Buffer.from(token.slice(4), 'base64url').toString('utf8')) as typeof decoded;
    } catch {
      return nexusHttpError(400, 'BAD_REQUEST', 'Nexus operation token is malformed');
    }
    if (decoded.version !== 1 || decoded.endpointId !== endpointId || !decoded.namespaceId || !decoded.workflowId ||
      !decoded.runId || !Number.isSafeInteger(decoded.scheduledEventId) || decoded.scheduledEventId <= 0) {
      return nexusHttpError(404, 'NOT_FOUND', 'Nexus operation token was not found');
    }
    const key: WorkflowKey = { namespaceId: decoded.namespaceId, workflowId: decoded.workflowId, runId: decoded.runId };
    const record = await this.deps.store.getWorkflow(key);
    throwIfNexusRequestAborted(signal);
    const history = record ? await this.deps.store.listHistory(key) : [];
    throwIfNexusRequestAborted(signal);
    const scheduled = nexusOperationScheduled(history, decoded.scheduledEventId);
    if (!record || record.workflowType !== internalNexusHttpWorkflowType || !scheduled ||
      String(scheduled.endpointId ?? '') !== endpointId || String(scheduled.service ?? '') !== service ||
      String(scheduled.operation ?? '') !== operation) {
      return nexusHttpError(404, 'NOT_FOUND', 'Nexus operation token was not found');
    }
    if (nexusOperationClosed(history, decoded.scheduledEventId)) return { statusCode: 202, headers: {}, body: new Uint8Array() };
    const started = nexusOperationStarted(history, decoded.scheduledEventId);
    if (!started) return nexusHttpError(409, 'CONFLICT', 'Nexus operation has not started');
    if (nexusCancelRequested(history, decoded.scheduledEventId)) return { statusCode: 202, headers: {}, body: new Uint8Array() };
    try {
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
        'nexusOperationCancelRequestedEventAttributes', {
          scheduledEventId: decoded.scheduledEventId,
          workflowTaskCompletedEventId: 0,
        });
      const cancelTask = await this.nexusCancelTask(record, scheduled, decoded.scheduledEventId, record.nextEventId);
      throwIfNexusRequestAborted(signal);
      await this.deps.store.appendHistory(key, [event], [cancelTask]);
      return { statusCode: 202, headers: {}, body: new Uint8Array() };
    } catch (error) {
      if (signal?.aborted) throw nexusAbortError();
      return nexusHttpError(409, 'CONFLICT', error instanceof Error ? error.message : 'Nexus cancellation could not be queued');
    }
  }

  private async expireNexusHttpRequest(key: WorkflowKey, endpointId: string, scheduledEventId: number): Promise<void> {
    const record = await this.deps.store.getWorkflow(key);
    if (!record || !isOpenWorkflow(record.status)) return;
    const history = await this.deps.store.listHistory(key);
    if (nexusOperationClosed(history, scheduledEventId)) return;
    const scheduled = nexusOperationScheduled(history, scheduledEventId);
    if (!scheduled || nexusOperationStarted(history, scheduledEventId)) return;
    const handlerFailure = nexusExternalHandlerFailure(408, { message: 'Nexus request timed out before the operation started' }, false);
    const failure = nexusOperationFailure(scheduled, scheduledEventId, handlerFailure);
    const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
      'nexusOperationTimedOutEventAttributes', {
        scheduledEventId,
        failure,
        requestId: String(scheduled.requestId ?? ''),
      });
    await this.deps.store.appendHistory(key, [event], [], 'completed');
  }

  private nexusHttpCallbackTasks(record: WorkflowRecord, history: Uint8Array[], scheduledEventId: number): NewTask[] {
    const scheduled = nexusOperationScheduled(history, scheduledEventId);
    if (!scheduled || !nexusHttpStoredValue(scheduled, internalNexusHttpCallbackUrlField)) return [];
    return [{ ...workflowKey(record), kind: 'nexus-http-callback', taskQueue: '', scheduledEventId }];
  }

  async processNexusHttpCallbackTask(task: LeasedTask): Promise<void> {
    const record = await this.deps.store.getWorkflow(task);
    const history = record ? await this.deps.store.listHistory(task) : [];
    const scheduled = record ? nexusOperationScheduled(history, task.scheduledEventId) : undefined;
    const callbackUrl = scheduled ? nexusHttpStoredValue(scheduled, internalNexusHttpCallbackUrlField) : '';
    if (!record || !scheduled || !callbackUrl) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const token = nexusHttpOperationToken(workflowKey(record), task.scheduledEventId, String(scheduled.endpointId ?? ''));
    const response = nexusHttpResponseFromHistory(record, history, task.scheduledEventId, String(scheduled.endpointId ?? ''), token);
    if (!response || response.statusCode === 201) {
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    const terminalType = response.statusCode === 200 ? 'succeeded'
      : String(response.headers['nexus-operation-state'] ?? 'failed');
    const startedEvent = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
      Number(eventAttributes(data, 'nexusOperationStartedEventAttributes')?.scheduledEventId ?? 0) === task.scheduledEventId);
    const terminalEvent = history.find(data => [EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT].includes(historyEventType(data)) &&
      Number((eventAttributes(data, 'nexusOperationCompletedEventAttributes') ??
        eventAttributes(data, 'nexusOperationFailedEventAttributes') ??
        eventAttributes(data, 'nexusOperationCanceledEventAttributes') ??
        eventAttributes(data, 'nexusOperationTimedOutEventAttributes'))?.scheduledEventId ?? 0) === task.scheduledEventId);
    const startedTime = startedEvent ? decodeHistoryEvent(startedEvent).eventTime : undefined;
    const closeTime = terminalEvent ? decodeHistoryEvent(terminalEvent).eventTime : undefined;
    const headers = new Headers();
    const callbackHeadersJson = nexusHttpStoredValue(scheduled, internalNexusHttpCallbackHeadersField);
    if (callbackHeadersJson) {
      try {
        const callbackHeaders = JSON.parse(callbackHeadersJson) as Record<string, string>;
        for (const [name, value] of Object.entries(callbackHeaders)) headers.set(name, value);
      } catch { /* Invalid persisted callback metadata is ignored. */ }
    }
    headers.set('Nexus-Operation-Token', token);
    headers.set('Nexus-Operation-State', terminalType);
    if (startedTime) headers.set('Nexus-Operation-Start-Time', new Date(timestampMilliseconds(startedTime)).toUTCString());
    headers.set('Nexus-Operation-Close-Time', new Date(timestampMilliseconds(closeTime)).toISOString());
    const linkHeader = nexusHttpLinkHeader(nexusOperationStartedLinks(history, task.scheduledEventId));
    if (linkHeader) headers.set('Nexus-Link', linkHeader);
    for (const [name, value] of Object.entries(response.headers)) {
      if (name.startsWith('content-')) headers.set(name, value);
    }
    if (!headers.has('content-type') && terminalType !== 'succeeded') headers.set('content-type', 'application/json');
    const callbackNamespace = await this.deps.store.getNamespaceById(task.namespaceId);
    let callbackAllowedExactHosts: Set<string>;
    try {
      const parsedCallbackUrl = new URL(callbackUrl);
      if ((parsedCallbackUrl.protocol !== 'https:' && parsedCallbackUrl.protocol !== 'http:') ||
        parsedCallbackUrl.username || parsedCallbackUrl.password || parsedCallbackUrl.hash) {
        throw new Error('Callback URL must be an HTTP(S) URL without credentials or a fragment');
      }
      const allowedAddresses = callbackNamespace
        ? this.deps.callbackAllowedAddressRules(callbackNamespace.name) : [];
      const matchingRule = allowedAddresses.find(rule => callbackAddressPatternMatchesUrl(rule.pattern, parsedCallbackUrl));
      if (!matchingRule) {
        throw new Error(`Callback URL host ${parsedCallbackUrl.host.toLowerCase()} no longer matches the namespace allow-list`);
      }
      if (parsedCallbackUrl.protocol === 'http:' && !matchingRule.allowInsecure) {
        throw new Error(`Callback address ${parsedCallbackUrl.host.toLowerCase()} no longer allows insecure connections`);
      }
      callbackAllowedExactHosts = this.deps.callbackExactHosts(parsedCallbackUrl, allowedAddresses);
    } catch (error) {
      console.warn(`Dropping Nexus callback for ${record.workflowId}/${record.runId} (event ${task.scheduledEventId}): ${
        error instanceof Error ? error.message : String(error)}`);
      await this.deps.store.completeTask(task.taskToken);
      return;
    }
    let callbackResponse: Response;
    const timeoutMs = nexusRequestTimeoutMs();
    const circuitAdmission = this.deps.nexusCircuitBreaker.acquire(
      task.namespaceId,
      this.deps.callbackCircuitDestination(callbackUrl),
      timeoutMs + 1_000,
    );
    if (!circuitAdmission.allowed) {
      await this.deferNexusTaskForCircuitBreaker(task, circuitAdmission.retryAt);
      return;
    }
    const circuitPermit = circuitAdmission.permit;
    try {
      // The guarded request checks every DNS answer immediately before connecting.
      callbackResponse = await fetchPublicDestination(callbackUrl, {
        method: 'POST',
        headers,
        body: response.body,
        signal: AbortSignal.timeout(timeoutMs),
      }, { allowedExactHosts: callbackAllowedExactHosts });
      await readNexusHttpResponseBody(callbackResponse);
    } catch (error) {
      if (error instanceof NonPublicDestinationError && !error.transient) {
        this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
        console.warn(`Dropping Nexus callback for ${record.workflowId}/${record.runId} (event ${task.scheduledEventId}): ${
          error.message}`);
        await this.deps.store.completeTask(task.taskToken);
        return;
      }
      if (error instanceof RangeError) this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
      else this.deps.nexusCircuitBreaker.recordRetryableFailure(circuitPermit);
      if (await this.deps.store.getTaskByToken(task.taskToken)) await this.retryNexusTask(task);
      return;
    }
    if (!callbackResponse.ok) {
      const retryable = callbackResponse.status === 408 || callbackResponse.status === 425 ||
        callbackResponse.status === 429 || callbackResponse.status >= 500 && callbackResponse.status !== 501;
      if (retryable) this.deps.nexusCircuitBreaker.recordRetryableFailure(circuitPermit);
      else this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
      await this.retryNexusTask(task);
      return;
    }
    this.deps.nexusCircuitBreaker.recordSuccess(circuitPermit);
    await this.deps.store.completeTask(task.taskToken);
  }

  private async nexusEndpointTarget(
    scheduled: Pick<NexusOperationScheduledAttributes, 'endpointId' | 'endpoint'>,
  ): Promise<{ worker?: NonNullable<EndpointTarget['worker']>; external?: NonNullable<EndpointTarget['external']> }> {
    const endpointId = String(scheduled.endpointId ?? '');
    const endpointName = String(scheduled.endpoint ?? '');
    const endpointRecord = endpointId
      ? await this.deps.store.getNexusEndpoint(endpointId)
      : endpointName ? await this.deps.store.getNexusEndpointByName(endpointName) : undefined;
    if (!endpointRecord) throw new RpcError(status.FAILED_PRECONDITION,
      `Nexus endpoint ${endpointId || endpointName || '(unknown)'} was not found`);
    const endpoint = decodeMessage<temporalProtoTypes.api.nexus.v1.IEndpoint>(temporal.api.nexus.v1.Endpoint, endpointRecord.endpointData);
    const worker = endpoint.spec?.target?.worker;
    const external = endpoint.spec?.target?.external;
    if (!worker && !external) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus endpoint has no valid target');
    return { ...(worker ? { worker } : {}), ...(external ? { external } : {}) };
  }

  private async nexusDispatchTask(
    key: WorkflowKey,
    scheduled: Pick<NexusOperationScheduledAttributes, 'endpointId' | 'endpoint'>,
    scheduledEventId: number,
    availableAt: number,
  ): Promise<NewTask> {
    const target = await this.nexusEndpointTarget(scheduled);
    if (target.worker) {
      const namespace = await this.deps.getNamespaceAsync(required(target.worker.namespace, 'Nexus endpoint target namespace'));
      return {
        ...key,
        kind: 'nexus',
        taskQueue: required(target.worker.taskQueue, 'Nexus endpoint target taskQueue'),
        taskQueueNamespaceId: namespace.id,
        scheduledEventId,
        availableAt,
      };
    }
    return { ...key, kind: 'nexus-external', taskQueue: '', scheduledEventId, availableAt };
  }

  async nexusCancelTask(
    key: WorkflowKey,
    scheduled: Pick<NexusOperationScheduledAttributes, 'endpointId' | 'endpoint'>,
    scheduledEventId: number,
    requestedEventId: number,
  ): Promise<NewTask> {
    const target = await this.nexusEndpointTarget(scheduled);
    const { worker, external } = target;
    if (external) {
      return {
        ...key,
        kind: 'nexus-external-cancel',
        taskQueue: '',
        scheduledEventId,
        triggerEventId: requestedEventId,
      };
    }
    if (!worker) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus endpoint has no valid target');
    const namespace = await this.deps.getNamespaceAsync(worker.namespace);
    return {
      ...key,
      kind: 'nexus-cancel',
      taskQueue: required(worker.taskQueue, 'Nexus endpoint target taskQueue'),
      taskQueueNamespaceId: namespace.id,
      scheduledEventId,
      triggerEventId: requestedEventId,
    };
  }

  async pendingNexusOperationTasks(
    key: WorkflowKey,
    history: Uint8Array[],
    now: number,
  ): Promise<NewTask[]> {
    const tasks: NewTask[] = [];
    const scheduledEvents: Array<{
      scheduledEventId: number;
      scheduled: NexusOperationScheduledAttributes;
      scheduledAt: number;
    }> = [];
    const startedAtByScheduledEventId = new Map<number, number>();
    const closedScheduledEventIds = new Set<number>();
    const cancelRequestEventIdsByScheduledEventId = new Map<number, number>();
    const cancelOutcomeRequestedEventIdsByScheduledEventId = new Map<number, Set<number>>();
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED) {
        const event = decodeHistoryEvent(data);
        const scheduled = event.nexusOperationScheduledEventAttributes;
        if (scheduled) scheduledEvents.push({
          scheduledEventId: historyEventId(data),
          scheduled,
          scheduledAt: timestampMilliseconds(event.eventTime),
        });
      } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED) {
        const event = decodeHistoryEvent(data);
        const scheduledEventId = Number(event.nexusOperationStartedEventAttributes?.scheduledEventId ?? 0);
        if (scheduledEventId > 0 && !startedAtByScheduledEventId.has(scheduledEventId)) {
          startedAtByScheduledEventId.set(scheduledEventId, timestampMilliseconds(event.eventTime));
        }
      } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT) {
        const event = decodeHistoryEvent(data);
        const attributes = event.nexusOperationCompletedEventAttributes ?? event.nexusOperationFailedEventAttributes ??
          event.nexusOperationCanceledEventAttributes ?? event.nexusOperationTimedOutEventAttributes;
        const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
        if (scheduledEventId > 0) closedScheduledEventIds.add(scheduledEventId);
      } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED) {
        const event = decodeHistoryEvent(data);
        const scheduledEventId = Number(event.nexusOperationCancelRequestedEventAttributes?.scheduledEventId ?? 0);
        if (scheduledEventId > 0 && !cancelRequestEventIdsByScheduledEventId.has(scheduledEventId)) {
          cancelRequestEventIdsByScheduledEventId.set(scheduledEventId, historyEventId(data));
        }
      } else if (type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED ||
        type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED) {
        const event = decodeHistoryEvent(data);
        const attributes = type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED
          ? event.nexusOperationCancelRequestCompletedEventAttributes
          : event.nexusOperationCancelRequestFailedEventAttributes;
        const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
        if (scheduledEventId > 0) {
          let outcomes = cancelOutcomeRequestedEventIdsByScheduledEventId.get(scheduledEventId);
          if (!outcomes) {
            outcomes = new Set();
            cancelOutcomeRequestedEventIdsByScheduledEventId.set(scheduledEventId, outcomes);
          }
          outcomes.add(Number(attributes?.requestedEventId ?? 0));
        }
      }
    }
    for (const { scheduledEventId, scheduled, scheduledAt } of scheduledEvents) {
      if (closedScheduledEventIds.has(scheduledEventId)) continue;
      const startedAt = startedAtByScheduledEventId.get(scheduledEventId);
      const started = startedAt !== undefined;
      const deadlines: number[] = [];
      const scheduleToCloseMs = durationMilliseconds(scheduled.scheduleToCloseTimeout);
      const scheduleToStartMs = durationMilliseconds(scheduled.scheduleToStartTimeout);
      const startToCloseMs = durationMilliseconds(scheduled.startToCloseTimeout);

      if (scheduleToCloseMs > 0) {
        const availableAt = scheduledAt + scheduleToCloseMs;
        deadlines.push(availableAt);
        tasks.push({ ...key, kind: 'timeout', taskQueue: '', scheduledEventId,
          timeoutType: 'nexus-schedule-to-close', availableAt });
      }
      if (startedAt !== undefined) {
        if (startToCloseMs > 0) {
          const availableAt = startedAt + startToCloseMs;
          deadlines.push(availableAt);
          tasks.push({ ...key, kind: 'timeout', taskQueue: '', scheduledEventId,
            timeoutType: 'nexus-start-to-close', availableAt });
        }
      } else if (scheduleToStartMs > 0) {
        const availableAt = scheduledAt + scheduleToStartMs;
        deadlines.push(availableAt);
        tasks.push({ ...key, kind: 'timeout', taskQueue: '', scheduledEventId,
          timeoutType: 'nexus-schedule-to-start', availableAt });
      }

      const timeoutAlreadyElapsed = deadlines.some(deadline => deadline <= now);
      if (!timeoutAlreadyElapsed) tasks.push(await this.nexusDispatchTask(key, scheduled, scheduledEventId, now));

      if (started && !timeoutAlreadyElapsed) {
        const cancelRequestEventId = cancelRequestEventIdsByScheduledEventId.get(scheduledEventId);
        if (cancelRequestEventId !== undefined &&
          !cancelOutcomeRequestedEventIdsByScheduledEventId.get(scheduledEventId)?.has(cancelRequestEventId)) {
          tasks.push(await this.nexusCancelTask(key, scheduled, scheduledEventId, cancelRequestEventId));
        }
      }
    }
    return tasks;
  }

  private async retryNexusTask(task: LeasedTask): Promise<void> {
    const retryPolicy = this.deps.nexusRetryPolicyProvider.get();
    const previousAttempts = Math.max(0, Math.floor(Number(task.attempt) || 1) - 1);
    const exponentialDelay = retryPolicy.initialIntervalMs * 2 ** previousAttempts;
    const retryDelay = Number.isFinite(exponentialDelay)
      ? Math.min(retryPolicy.maximumIntervalMs, exponentialDelay)
      : retryPolicy.maximumIntervalMs;
    const retry: NewTask = {
      ...workflowKey(task),
      kind: task.kind,
      taskQueue: task.taskQueue,
      ...(task.taskQueueNamespaceId ? { taskQueueNamespaceId: task.taskQueueNamespaceId } : {}),
      scheduledEventId: task.scheduledEventId,
      ...(task.triggerEventId !== undefined ? { triggerEventId: task.triggerEventId } : {}),
      availableAt: Date.now() + retryDelay,
      attempt: task.attempt,
    };
    const saved = await this.deps.store.completeTaskAndAppendHistory(task.taskToken, task, [], {
      newTasks: [retry],
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Nexus task token was completed by another worker');
  }

  private async deferNexusTaskForCircuitBreaker(task: LeasedTask, retryAt: number): Promise<void> {
    const deferred: NewTask = {
      ...workflowKey(task),
      kind: task.kind,
      taskQueue: task.taskQueue,
      ...(task.taskQueueNamespaceId ? { taskQueueNamespaceId: task.taskQueueNamespaceId } : {}),
      scheduledEventId: task.scheduledEventId,
      ...(task.triggerEventId !== undefined ? { triggerEventId: task.triggerEventId } : {}),
      ...(task.callbackDeliveryId ? { callbackDeliveryId: task.callbackDeliveryId } : {}),
      ...(task.callbackDeliveryAttempt !== undefined ? { callbackDeliveryAttempt: task.callbackDeliveryAttempt } : {}),
      availableAt: Math.max(Date.now(), retryAt),
      attempt: Math.max(0, task.attempt - 1),
    };
    const saved = await this.deps.store.completeTaskAndAppendHistory(task.taskToken, task, [], {
      newTasks: [deferred],
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Nexus task token was completed by another worker');
  }

  private rememberNexusTaskCircuitPermit(
    task: LeasedTask,
    namespaceId: string,
    destination: string,
    permit: NexusCircuitBreakerPermit,
  ): void {
    const now = Date.now();
    const entry: NexusTaskCircuitPermit = {
      permit,
      expiresAt: Math.max(now + 1_000, Number(task.leaseUntil ?? now + 60_000)),
      namespaceId,
      destination,
      key: workflowKey(task),
      scheduledEventId: task.scheduledEventId,
    };
    const previous = this.nexusTaskCircuitPermits.get(task.taskToken);
    const operationKey = this.nexusTaskCircuitPermitOperationKey(entry.key, entry.scheduledEventId);
    const previousOperationKey = previous
      ? this.nexusTaskCircuitPermitOperationKey(previous.key, previous.scheduledEventId)
      : undefined;
    if (previous && previousOperationKey !== operationKey) {
      this.removeNexusTaskCircuitPermitIndex(task.taskToken, previous);
    }
    this.nexusTaskCircuitPermits.set(task.taskToken, entry);
    const tokens = this.nexusTaskCircuitPermitsByOperation.get(operationKey) ?? new Set<string>();
    tokens.add(task.taskToken);
    this.nexusTaskCircuitPermitsByOperation.set(operationKey, tokens);
    this.startNexusTaskCircuitPermitCleanup();
  }

  private recordNexusTaskCircuitResult(task: LeasedTask, retryableFailure: boolean): void {
    const entry = this.removeNexusTaskCircuitPermit(task.taskToken);
    this.stopNexusTaskCircuitPermitCleanupIfEmpty();
    if (!entry || entry.expiresAt <= Date.now()) return;
    if (retryableFailure) this.deps.nexusCircuitBreaker.recordRetryableFailure(entry.permit);
    else this.deps.nexusCircuitBreaker.recordSuccess(entry.permit);
  }

  private clearNexusTaskCircuitPermits(key: WorkflowKey, scheduledEventId: number): void {
    const operationKey = this.nexusTaskCircuitPermitOperationKey(key, scheduledEventId);
    const tokens = this.nexusTaskCircuitPermitsByOperation.get(operationKey);
    if (tokens) for (const token of tokens) this.removeNexusTaskCircuitPermit(token);
    this.stopNexusTaskCircuitPermitCleanupIfEmpty();
  }

  private startNexusTaskCircuitPermitCleanup(): void {
    if (this.nexusTaskCircuitPermitCleanupTimer) return;
    this.nexusTaskCircuitPermitCleanupTimer = setInterval(() => {
      const now = Date.now();
      for (const [token, entry] of this.nexusTaskCircuitPermits) {
        if (entry.expiresAt <= now) this.removeNexusTaskCircuitPermit(token);
      }
      this.stopNexusTaskCircuitPermitCleanupIfEmpty();
    }, nexusTaskCircuitPermitCleanupIntervalMs);
    this.nexusTaskCircuitPermitCleanupTimer.unref();
  }

  private stopNexusTaskCircuitPermitCleanupIfEmpty(): void {
    if (this.nexusTaskCircuitPermits.size > 0 || !this.nexusTaskCircuitPermitCleanupTimer) return;
    clearInterval(this.nexusTaskCircuitPermitCleanupTimer);
    this.nexusTaskCircuitPermitCleanupTimer = undefined;
  }

  private removeNexusTaskCircuitPermit(taskToken: string): NexusTaskCircuitPermit | undefined {
    const entry = this.nexusTaskCircuitPermits.get(taskToken);
    if (!entry) return undefined;
    this.nexusTaskCircuitPermits.delete(taskToken);
    this.removeNexusTaskCircuitPermitIndex(taskToken, entry);
    return entry;
  }

  private removeNexusTaskCircuitPermitIndex(taskToken: string, entry: NexusTaskCircuitPermit): void {
    const operationKey = this.nexusTaskCircuitPermitOperationKey(entry.key, entry.scheduledEventId);
    const tokens = this.nexusTaskCircuitPermitsByOperation.get(operationKey);
    tokens?.delete(taskToken);
    if (tokens?.size === 0) this.nexusTaskCircuitPermitsByOperation.delete(operationKey);
  }

  private nexusTaskCircuitPermitOperationKey(key: WorkflowKey, scheduledEventId: number): string {
    return JSON.stringify([key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
  }

  private async recordNexusScheduleToStartCircuitFailure(
    record: WorkflowRecord,
    scheduled: Pick<NexusOperationScheduledAttributes, 'endpointId' | 'endpoint'>,
    task: LeasedTask,
  ): Promise<void> {
    const destination = nexusCircuitDestination(scheduled);
    if (!destination) return;
    const operationKey = this.nexusTaskCircuitPermitOperationKey(workflowKey(task), task.scheduledEventId);
    const tokens = this.nexusTaskCircuitPermitsByOperation.get(operationKey);
    let pendingPermit: NexusTaskCircuitPermit | undefined;
    for (const token of tokens ?? []) {
      const entry = this.nexusTaskCircuitPermits.get(token);
      if (entry?.namespaceId === record.namespaceId && entry.destination === destination) {
        pendingPermit = entry;
        break;
      }
    }
    if (pendingPermit) this.deps.nexusCircuitBreaker.recordRetryableFailure(pendingPermit.permit);
    else {
      const admission = this.deps.nexusCircuitBreaker.acquire(record.namespaceId, destination, 1_000);
      if (admission.allowed) this.deps.nexusCircuitBreaker.recordRetryableFailure(admission.permit);
    }
    this.clearNexusTaskCircuitPermits(workflowKey(record), task.scheduledEventId);
  }

  private async appendNexusTaskResult(
    task: LeasedTask,
    record: WorkflowRecord,
    history: Uint8Array[],
    event: Uint8Array,
    terminal: boolean,
    additionalTasks: NewTask[] = [],
  ): Promise<void> {
    const events = [event];
    const eventType = historyEventType(event);
    const scheduleWorkflowTask = terminal || eventType === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED;
    const workflowTasks = scheduleWorkflowTask ? this.deps.nextWorkflowTask(record, history, record) : [];
    if (workflowTasks.length) {
      const scheduledEventId = record.nextEventId + events.length;
      events.push(await this.deps.workflowTaskScheduledEvent(scheduledEventId, record, history));
      for (const task of workflowTasks) task.scheduledEventId = scheduledEventId;
    }
    const saved = await this.deps.store.completeTaskAndAppendHistory(task.taskToken, task, events, {
      newTasks: [...additionalTasks, ...workflowTasks],
      status: terminal ? nexusTaskWorkflowStatus(record, event) : undefined,
      invalidateTasks: terminal ? [
        { kind: 'nexus', scheduledEventId: task.scheduledEventId, includeQueued: true },
        { kind: 'nexus-cancel', scheduledEventId: task.scheduledEventId, includeQueued: true },
        { kind: 'nexus-external', scheduledEventId: task.scheduledEventId, includeQueued: true },
        { kind: 'nexus-external-cancel', scheduledEventId: task.scheduledEventId, includeQueued: true },
      ] : undefined,
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Nexus task token was completed by another worker');
  }

  private async nexusHandlerCallbackPollResponse(task: LeasedTask, request: NexusPollRequest): Promise<Record<string, unknown>> {
    const emptyResponse = { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
    const delivery = task.callbackDeliveryId ? await this.deps.store.getCallbackDelivery(task.callbackDeliveryId) : undefined;
    if (!delivery || delivery.state !== 'scheduled' ||
      task.callbackDeliveryAttempt !== delivery.attempt + 1) {
      await this.deps.store.completeTask(task.taskToken);
      return emptyResponse;
    }
    const callbackRequest = await this.deps.nexusHandlerCallbackRequest(delivery);
    if (!callbackRequest) {
      await this.deps.store.finishCallbackHandlerTask(task.taskToken, Date.now(), {
        success: false,
        permanentFailure: true,
        failure: {
          message: 'NexusHandler callback source operation is unavailable',
          source: 'typescript',
          applicationFailureInfo: { type: 'CallbackDeliveryFailure' },
        },
      });
      return emptyResponse;
    }
    return {
      taskToken: taskTokenBytes(task.taskToken),
      pollerGroupId: String(request.pollerGroupId ?? ''),
      pollerGroupInfos: [],
      request: {
        variant: 'startOperation',
        endpoint: 'temporal://system',
        header: {},
        scheduledTime: callbackRequest.scheduledTime,
        startOperation: {
          service: callbackRequest.service,
          operation: callbackRequest.operation,
          requestId: callbackRequest.requestId,
          callback: '',
          callbackHeader: {},
          payload: callbackRequest.payload,
          links: callbackRequest.links,
        },
      },
    };
  }

  async nexusTaskPollResponse(task: LeasedTask, request: NexusPollRequest): Promise<Record<string, unknown>> {
    if (task.kind === 'nexus-handler-callback') return this.nexusHandlerCallbackPollResponse(task, request);
    const record = await this.deps.store.getWorkflow(task);
    if (!record || !isOpenWorkflow(record.status)) {
      await this.deps.store.completeTask(task.taskToken);
      return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
    }
    const history = await this.deps.store.listHistory(task);
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!scheduled || nexusOperationClosed(history, task.scheduledEventId)) {
      await this.deps.store.completeTask(task.taskToken);
      return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
    }
    const scheduledEvent = history.find(data => historyEventId(data) === task.scheduledEventId);
    const started = nexusOperationStarted(history, task.scheduledEventId);
    if (task.kind === 'nexus' && nexusCancelRequested(history, task.scheduledEventId) && !started) {
      const failure = nexusOperationFailure(scheduled, task.scheduledEventId, {
        message: 'Nexus operation was canceled before it started',
      });
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
        'nexusOperationCanceledEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          failure,
          requestId: String(scheduled.requestId ?? ''),
        });
      await this.appendNexusTaskResult(task, record, history, event, true);
      return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
    }
    const callerNamespace = await this.deps.store.getNamespaceById(record.namespaceId);
    if (!callerNamespace) {
      await this.deps.store.completeTask(task.taskToken);
      return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
    }
    if (task.kind === 'nexus-cancel') {
      if (!started) {
        await this.deps.store.completeTask(task.taskToken);
        return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
      }
      const cancelRequested = nexusCancelRequested(history, task.scheduledEventId);
      if (!cancelRequested) {
        await this.deps.store.completeTask(task.taskToken);
        return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
      }
      if (!await this.admitNexusWorkerTask(task, record, scheduled)) {
        return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
      }
      return {
        taskToken: taskTokenBytes(task.taskToken),
        pollerGroupId: String(request.pollerGroupId ?? ''),
        pollerGroupInfos: [],
        request: {
          variant: 'cancelOperation',
          endpoint: String(scheduled.endpoint ?? ''),
          header: nexusWorkerHeader(scheduled.nexusHeader),
          scheduledTime: scheduledEvent ? decodeHistoryEvent(scheduledEvent).eventTime : timestamp(),
          cancelOperation: {
            service: String(scheduled.service ?? ''),
            operation: String(scheduled.operation ?? ''),
            operationId: String(started.operationId ?? started.operationToken ?? ''),
            operationToken: String(started.operationToken ?? started.operationId ?? ''),
          },
        },
      };
    }
    if (!await this.admitNexusWorkerTask(task, record, scheduled)) {
      return { taskToken: new Uint8Array(), pollerGroupId: '', pollerGroupInfos: [] };
    }
    return {
      taskToken: taskTokenBytes(task.taskToken),
      pollerGroupId: String(request.pollerGroupId ?? ''),
      pollerGroupInfos: [],
      request: {
        variant: 'startOperation',
        endpoint: String(scheduled.endpoint ?? ''),
        header: nexusWorkerHeader(scheduled.nexusHeader),
        scheduledTime: scheduledEvent ? decodeHistoryEvent(scheduledEvent).eventTime : timestamp(),
        startOperation: {
          service: String(scheduled.service ?? ''),
          operation: String(scheduled.operation ?? ''),
          requestId: String(scheduled.requestId ?? ''),
          callback: 'temporal://system',
          callbackHeader: {
            'Temporal-Callback-Token': nexusCompletionToken(task.taskToken, String(scheduled.requestId ?? '')),
          },
          payload: scheduled.input,
          links: nexusCallerLinks(record, callerNamespace.name, task.scheduledEventId, scheduled),
        },
      },
    };
  }

  private async admitNexusWorkerTask(
    task: LeasedTask,
    record: WorkflowRecord,
    scheduled: Pick<NexusOperationScheduledAttributes, 'endpointId' | 'endpoint'>,
  ): Promise<boolean> {
    const destination = nexusCircuitDestination(scheduled);
    if (!destination) return true;
    const now = Date.now();
    const leaseMs = Math.max(1_000, Number(task.leaseUntil ?? now + 60_000) - now);
    const admission = this.deps.nexusCircuitBreaker.acquire(record.namespaceId, destination, leaseMs, now);
    if (!admission.allowed) {
      await this.deferNexusTaskForCircuitBreaker(task, admission.retryAt);
      return false;
    }
    this.rememberNexusTaskCircuitPermit(task, record.namespaceId, destination, admission.permit);
    return true;
  }

  private async finishNexusHandlerCallbackTask(
    task: LeasedTask,
    outcome: { success: boolean; permanentFailure?: boolean; failure?: Record<string, unknown> },
  ): Promise<void> {
    const completedAt = Date.now();
    const attempt = Math.max(1, task.callbackDeliveryAttempt ?? 1);
    const retryDelay = this.deps.config
      .callbackRetryDelayMs(Math.max(0, attempt - 1));
    const retryAt = outcome.success || outcome.permanentFailure
      ? undefined : completedAt + Math.max(1, Math.round(retryDelay * (0.8 + Math.random() * 0.4)));
    const saved = await this.deps.store.finishCallbackHandlerTask(task.taskToken, completedAt, {
      ...outcome,
      ...(retryAt === undefined ? {} : { retryAt }),
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'NexusHandler callback task was completed by another request');
  }

  private assertNexusWorkerNamespace(request: NamespacedRequest, task: LeasedTask): Promise<void> {
    return this.deps.assertRequestTaskNamespace(request, { namespaceId: task.taskQueueNamespaceId ?? task.namespaceId });
  }

  async respondNexusTaskCompleted(request: ApiRequest<Temporal.api.workflowservice.v1.IRespondNexusTaskCompletedRequest>): Promise<unknown> {
    const nexusDispatch = parseNexusDispatchTaskToken(request.taskToken ?? new Uint8Array());
    if (nexusDispatch) {
      await this.deps.assertRequestNamespaceId(request, nexusDispatch.namespaceId);
      if (!this.deps.matchingClient) throw new RpcError(status.UNAVAILABLE, 'Nexus Matching service is unavailable');
      const response = request.response;
      if (!response) throw new RpcError(status.INVALID_ARGUMENT, 'response is required');
      await this.deps.matchingClient.respondNexusTaskDispatch(
        nexusDispatch.namespaceId,
        nexusDispatch.taskQueue,
        nexusDispatch.dispatchId,
        response,
      );
      return {};
    }
    const workerCommand = parseWorkerCommandTaskToken(request.taskToken ?? new Uint8Array());
    if (workerCommand) {
      await this.deps.assertRequestNamespaceId(request, workerCommand.namespaceId);
      if (!this.deps.matchingClient) throw new RpcError(status.UNAVAILABLE, 'Worker command Matching service is unavailable');
      const start = request.response?.startOperation;
      const payload = start?.syncSuccess?.payload;
      const failure = start?.failure ?? start?.operationError?.failure;
      await this.deps.matchingClient.respondWorkerCommand(
        workerCommand.namespaceId,
        workerCommand.taskQueue,
        workerCommand.dispatchId,
        payload?.data instanceof Uint8Array ? payload.data : new Uint8Array(),
        failure ? JSON.stringify(failure) : payload?.data instanceof Uint8Array ? '' : 'Worker command response is missing',
      );
      return {};
    }
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const task = await this.deps.store.getTaskByToken(token);
    if (!task) {
      const completed = await this.deps.store.getNexusTaskByToken(token);
      if (completed) await this.assertNexusWorkerNamespace(request, completed);
      if (completed?.kind === 'nexus-handler-callback') return {};
      if (completed && nexusOperationClosed(await this.deps.store.listHistory(completed), completed.scheduledEventId)) return {};
      throw new RpcError(status.NOT_FOUND, 'Nexus task token is unknown or expired');
    }
    await this.assertNexusWorkerNamespace(request, task);
    if (task.kind === 'nexus-handler-callback') {
      const start = request.response?.startOperation;
      if (start?.syncSuccess) {
        await this.finishNexusHandlerCallbackTask(task, { success: true });
      } else if (start?.failure) {
        const failure: NexusFailure = start.failure;
        await this.finishNexusHandlerCallbackTask(task, {
          success: false,
          permanentFailure: !nexusHandlerFailureIsRetryable(failure),
          failure,
        });
      } else if (start?.operationError) {
        const operationError: ProtoMessage<temporalProtoTypes.api.nexus.v1.IUnsuccessfulOperationError> = start.operationError;
        await this.finishNexusHandlerCallbackTask(task, {
          success: false,
          permanentFailure: true,
          failure: operationError.failure ?? operationError,
        });
      } else {
        await this.finishNexusHandlerCallbackTask(task, {
          success: false,
          permanentFailure: true,
          failure: {
            message: start?.asyncSuccess
              ? 'NexusHandler callbacks must complete synchronously'
              : 'NexusHandler callback response is missing a synchronous result',
            source: 'typescript',
            applicationFailureInfo: { type: 'CallbackDeliveryFailure' },
          },
        });
      }
      return {};
    }
    if (task.kind === 'nexus-cancel') return this.completeNexusCancelRequest(task, request);
    if (task.kind !== 'nexus') throw new RpcError(status.NOT_FOUND, 'Nexus task token is unknown or expired');
    const record = await this.deps.store.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    const history = await this.deps.store.listHistory(task);
    if (nexusOperationClosed(history, task.scheduledEventId) || !isOpenWorkflow(record.status)) {
      this.recordNexusTaskCircuitResult(task, false);
      await this.deps.store.completeTask(token);
      return {};
    }
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus operation schedule event is missing');
    const response = request.response;
    const start = response?.startOperation;
    if (!start) throw new RpcError(status.INVALID_ARGUMENT, 'response.startOperation is required');
    const requestId = String(scheduled.requestId ?? '');

    if (start.asyncSuccess) {
      const asyncSuccess = start.asyncSuccess;
      const operationToken = String(asyncSuccess.operationToken || asyncSuccess.operationId || '');
      if (!operationToken) throw new RpcError(status.INVALID_ARGUMENT, 'asyncSuccess.operationToken is required');
      this.recordNexusTaskCircuitResult(task, false);
      const existingStarted = nexusOperationStarted(history, task.scheduledEventId);
      if (existingStarted) {
        const existingToken = String(existingStarted.operationToken ?? existingStarted.operationId ?? '');
        if (existingToken === operationToken) {
          await this.deps.store.completeTask(token);
          return {};
        }
        const failure = nexusOperationFailure(scheduled, task.scheduledEventId, {
          message: 'Nexus handler returned a different operation token for the replayed request ID',
        }, existingStarted);
        const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
          'nexusOperationFailedEventAttributes', { scheduledEventId: task.scheduledEventId, failure, requestId });
        await this.appendNexusTaskResult(task, record, history, event, true);
        return {};
      }
      const startedAt = Date.now();
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
        'nexusOperationStartedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          operationId: String(asyncSuccess.operationId || operationToken),
          operationToken,
          requestId,
        }, startedAt, { links: linksFromNexusLinks(asyncSuccess.links) });
      const startToCloseMs = durationMilliseconds(scheduled.startToCloseTimeout);
      const timeoutTasks: NewTask[] = startToCloseMs > 0 ? [{
        ...workflowKey(record), kind: 'timeout', taskQueue: '', scheduledEventId: task.scheduledEventId,
        timeoutType: 'nexus-start-to-close', availableAt: startedAt + startToCloseMs,
      }] : [];
      const cancelRequested = nexusCancelRequested(history, task.scheduledEventId);
      if (cancelRequested) timeoutTasks.push(await this.nexusCancelTask(record, scheduled, task.scheduledEventId, cancelRequested.eventId));
      await this.appendNexusTaskResult(task, record, history, event, false, timeoutTasks);
      return {};
    }

    if (start.syncSuccess) {
      const syncSuccess = start.syncSuccess;
      this.recordNexusTaskCircuitResult(task, false);
      const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
        'nexusOperationCompletedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          result: syncSuccess.payload,
          requestId,
        }, Date.now(), { links: linksFromNexusLinks(syncSuccess.links) });
      await this.appendNexusTaskResult(task, record, history, event, true);
      return {};
    }

    const operationFailure = start.failure;
    const operationError = start.operationError;
    if (operationFailure || operationError) {
      // The operation itself failed or was canceled, which, as in Temporal, is its final outcome. Handler errors
      // reach History through RespondNexusTaskFailed instead; one sent here is still judged by its retry behavior.
      // The deprecated operationError carries a Nexus Failure, whose message, stack trace and cause are the Temporal
      // Failure fields of the same name. An operationError without one has none of a Failure's fields, so it is
      // recorded as an empty cause.
      let suppliedFailure: NexusFailure = operationFailure ?? {};
      if (!operationFailure && operationError?.failure) {
        try {
          suppliedFailure = nexusExternalFailureFromJson(nexusProtoFailureToJson(operationError.failure));
        } catch {
          throw new RpcError(status.INVALID_ARGUMENT, 'Nexus operation failure is invalid');
        }
      }
      const retryable = Boolean(suppliedFailure.nexusHandlerFailureInfo) && nexusHandlerFailureIsRetryable(suppliedFailure);
      this.recordNexusTaskCircuitResult(task, retryable);
      if (retryable) {
        await this.retryNexusTask(task);
        return {};
      }
      const canceled = String(operationError?.operationState ?? '').toLowerCase() === 'canceled' ||
        Boolean(operationFailure?.canceledFailureInfo);
      const failure = nexusOperationFailure(scheduled, task.scheduledEventId, canceled ? nexusCanceledFailure(suppliedFailure) : suppliedFailure);
      const event = historyEvent(record.nextEventId,
        canceled ? EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED : EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
        canceled ? 'nexusOperationCanceledEventAttributes' : 'nexusOperationFailedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          failure,
          requestId,
        });
      await this.appendNexusTaskResult(task, record, history, event, true);
      return {};
    }
    this.recordNexusTaskCircuitResult(task, false);
    throw new RpcError(status.INVALID_ARGUMENT, 'response.startOperation must contain a result variant');
  }

  private async completeNexusCancelRequest(
    task: LeasedTask,
    request: Pick<ApiRequest<Temporal.api.workflowservice.v1.IRespondNexusTaskCompletedRequest>, 'response'>,
  ): Promise<unknown> {
    const record = await this.deps.store.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    const history = await this.deps.store.listHistory(task);
    if (!isOpenWorkflow(record.status) || nexusOperationClosed(history, task.scheduledEventId)) {
      this.recordNexusTaskCircuitResult(task, false);
      await this.deps.store.completeTask(task.taskToken);
      return {};
    }
    const response = request.response;
    if (!response?.cancelOperation) throw new RpcError(status.INVALID_ARGUMENT, 'response.cancelOperation is required');
    this.recordNexusTaskCircuitResult(task, false);
    const cancelRequested = nexusCancelRequested(history, task.scheduledEventId);
    if (!cancelRequested) {
      await this.deps.store.completeTask(task.taskToken);
      return {};
    }
    const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
      'nexusOperationCancelRequestCompletedEventAttributes', {
        requestedEventId: cancelRequested.eventId,
        workflowTaskCompletedEventId: Number(cancelRequested.attributes.workflowTaskCompletedEventId ?? 0),
        scheduledEventId: task.scheduledEventId,
      });
    await this.appendNexusCancelRequestResult(task, record, history, event);
    return {};
  }

  private async appendNexusCancelRequestResult(
    task: LeasedTask,
    record: WorkflowRecord,
    history: Uint8Array[],
    event: Uint8Array,
  ): Promise<void> {
    const events = [event];
    const workflowTasks = this.deps.nextWorkflowTask(record, history, record);
    if (workflowTasks.length) {
      const scheduledEventId = record.nextEventId + events.length;
      events.push(await this.deps.workflowTaskScheduledEvent(scheduledEventId, record, history));
      for (const workflowTask of workflowTasks) workflowTask.scheduledEventId = scheduledEventId;
    }
    const saved = await this.deps.store.completeTaskAndAppendHistory(task.taskToken, task, events, {
      newTasks: workflowTasks,
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Nexus cancel task token was completed by another worker');
  }

  async respondNexusTaskFailed(request: ApiRequest<Temporal.api.workflowservice.v1.IRespondNexusTaskFailedRequest>): Promise<unknown> {
    const nexusDispatch = parseNexusDispatchTaskToken(request.taskToken ?? new Uint8Array());
    if (nexusDispatch) {
      await this.deps.assertRequestNamespaceId(request, nexusDispatch.namespaceId);
      if (!this.deps.matchingClient) throw new RpcError(status.UNAVAILABLE, 'Nexus Matching service is unavailable');
      await this.deps.matchingClient.respondNexusTaskDispatch(
        nexusDispatch.namespaceId,
        nexusDispatch.taskQueue,
        nexusDispatch.dispatchId,
        undefined,
        JSON.stringify(request.failure ?? { message: 'Nexus task failed' }),
      );
      return {};
    }
    const workerCommand = parseWorkerCommandTaskToken(request.taskToken ?? new Uint8Array());
    if (workerCommand) {
      await this.deps.assertRequestNamespaceId(request, workerCommand.namespaceId);
      if (!this.deps.matchingClient) throw new RpcError(status.UNAVAILABLE, 'Worker command Matching service is unavailable');
      await this.deps.matchingClient.respondWorkerCommand(
        workerCommand.namespaceId,
        workerCommand.taskQueue,
        workerCommand.dispatchId,
        new Uint8Array(),
        JSON.stringify(request.failure ?? { message: 'Worker command failed' }),
      );
      return {};
    }
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const task = await this.deps.store.getTaskByToken(token);
    if (!task) {
      const completed = await this.deps.store.getNexusTaskByToken(token);
      if (completed) await this.assertNexusWorkerNamespace(request, completed);
      if (completed?.kind === 'nexus-handler-callback') return {};
      if (completed && nexusOperationClosed(await this.deps.store.listHistory(completed), completed.scheduledEventId)) return {};
      throw new RpcError(status.NOT_FOUND, 'Nexus task token is unknown or expired');
    }
    await this.assertNexusWorkerNamespace(request, task);
    if (task.kind === 'nexus-handler-callback') {
      const failure: NexusFailure = request.failure ?? { message: 'NexusHandler callback operation failed' };
      await this.finishNexusHandlerCallbackTask(task, {
        success: false,
        permanentFailure: !nexusHandlerFailureIsRetryable(failure),
        failure,
      });
      return {};
    }
    if (task.kind === 'nexus-cancel') return this.failNexusCancelRequest(task, request);
    if (task.kind !== 'nexus') throw new RpcError(status.NOT_FOUND, 'Nexus task token is unknown or expired');
    const record = await this.deps.store.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    const history = await this.deps.store.listHistory(task);
    if (nexusOperationClosed(history, task.scheduledEventId) || !isOpenWorkflow(record.status)) {
      this.recordNexusTaskCircuitResult(task, false);
      await this.deps.store.completeTask(token);
      return {};
    }
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus operation schedule event is missing');
    const handlerFailure = request.failure;
    const retryable = nexusHandlerFailureIsRetryable(handlerFailure);
    this.recordNexusTaskCircuitResult(task, retryable);
    if (retryable) {
      await this.retryNexusTask(task);
      return {};
    }
    const failure = nexusOperationFailure(scheduled, task.scheduledEventId,
      handlerFailure ?? { message: 'Nexus handler failed' });
    const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
      'nexusOperationFailedEventAttributes', {
        scheduledEventId: task.scheduledEventId,
        failure,
        requestId: String(scheduled.requestId ?? ''),
      });
    await this.appendNexusTaskResult(task, record, history, event, true);
    return {};
  }

  private async failNexusCancelRequest(task: LeasedTask, request: { failure?: NexusFailure | null | undefined }): Promise<unknown> {
    const record = await this.deps.store.getWorkflow(task);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    const history = await this.deps.store.listHistory(task);
    const cancelRequested = nexusCancelRequested(history, task.scheduledEventId);
    if (!cancelRequested || nexusOperationClosed(history, task.scheduledEventId)) {
      this.recordNexusTaskCircuitResult(task, false);
      await this.deps.store.completeTask(task.taskToken);
      return {};
    }
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!scheduled) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus operation schedule event is missing');
    const started = nexusOperationStarted(history, task.scheduledEventId);
    const handlerFailure = request.failure;
    const retryable = nexusHandlerFailureIsRetryable(handlerFailure);
    this.recordNexusTaskCircuitResult(task, retryable);
    if (retryable) {
      await this.retryNexusTask(task);
      return {};
    }
    const failure = nexusOperationFailure(scheduled, task.scheduledEventId,
      handlerFailure ?? { message: 'Nexus operation cancellation failed' }, started);
    const event = historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
      'nexusOperationCancelRequestFailedEventAttributes', {
        requestedEventId: cancelRequested.eventId,
        workflowTaskCompletedEventId: Number(cancelRequested.attributes.workflowTaskCompletedEventId ?? 0),
        failure,
        scheduledEventId: task.scheduledEventId,
      });
    await this.appendNexusCancelRequestResult(task, record, history, event);
    return {};
  }

  async completeNexusOperationFromCallback(
    namespaceName: string,
    callbackToken: string,
    operationState: string,
    body: Uint8Array,
    contentType: string,
    headers: Record<string, string>,
    signal?: AbortSignal,
    internalCallback = false,
  ): Promise<void> {
    throwIfNexusRequestAborted(signal);
    if (!callbackToken) throw new RpcError(status.UNAUTHENTICATED, 'Temporal-Callback-Token is required');
    const parsedCallbackToken = parseNexusCompletionToken(callbackToken);
    const task = await this.deps.store.getNexusTaskByToken(parsedCallbackToken.taskToken);
    throwIfNexusRequestAborted(signal);
    if (!task) throw new RpcError(status.NOT_FOUND, 'Nexus callback token was not found');
    const namespace = await this.deps.store.getNamespaceById(task.namespaceId);
    throwIfNexusRequestAborted(signal);
    if (!namespace) throw new RpcError(status.NOT_FOUND, 'Nexus callback token was not found');
    if (namespace.name !== namespaceName) {
      // A worker may run the backing workflow in a different namespace from its caller.
      const target = internalCallback && task.taskQueueNamespaceId
        ? await this.deps.store.getNamespaceById(task.taskQueueNamespaceId) : undefined;
      if (!target || target.name !== namespaceName) throw new RpcError(status.NOT_FOUND, 'Nexus callback token was not found');
    }
    const record = await this.deps.store.getWorkflow(task);
    throwIfNexusRequestAborted(signal);
    if (!record) throw new RpcError(status.NOT_FOUND, 'Workflow execution no longer exists');
    const history = await this.deps.store.listHistory(task);
    throwIfNexusRequestAborted(signal);
    const scheduled = nexusOperationScheduled(history, task.scheduledEventId);
    if (!parsedCallbackToken.requestId || !scheduled ||
      parsedCallbackToken.requestId !== String(scheduled.requestId ?? '')) {
      throw new RpcError(status.NOT_FOUND, 'Nexus callback token was not found');
    }
    if (nexusOperationClosed(history, task.scheduledEventId)) return;
    if (!isOpenWorkflow(record.status)) return;
    const header = (name: string): string => {
      const key = Object.keys(headers).find(item => item.toLowerCase() === name.toLowerCase());
      return key ? headers[key] ?? '' : '';
    };
    const operationToken = header('Nexus-Operation-Token') || header('Temporal-Operation-Token');
    const started = nexusOperationStarted(history, task.scheduledEventId);
    if (!started && !operationToken) throw new RpcError(status.INVALID_ARGUMENT, 'Nexus-Operation-Token is required');
    const storedOperationToken = String(started?.operationToken ?? started?.operationId ?? '');
    if (operationToken && storedOperationToken && operationToken !== storedOperationToken) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Nexus operation token does not match');
    }
    const state = (header('Nexus-Operation-State') || operationState).toLowerCase();
    if (!['succeeded', 'failed', 'canceled'].includes(state)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Nexus-Operation-State must be succeeded, failed, or canceled');
    }
    let result: temporalProtoTypes.api.common.v1.IPayload | undefined;
    const contentHeaders = nexusHttpContentHeaders(headers);
    if (state === 'succeeded' && (body.length || contentType || Object.keys(contentHeaders).length)) {
      try { result = nexusHttpPayload(body, contentType, contentHeaders); }
      catch { throw new RpcError(status.INVALID_ARGUMENT, 'Invalid Nexus payload'); }
      if (this.payloadExceedsBlobSizeLimit(namespace.name, result)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'result exceeds size limit');
      }
    }
    const closeTimeHeader = header('Nexus-Operation-Close-Time');
    const parsedCloseTime = closeTimeHeader ? parseDateTimeString(closeTimeHeader) : Date.now();
    if (!Number.isFinite(parsedCloseTime)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Nexus-Operation-Close-Time must be a valid timestamp');
    }
    const eventTime = parsedCloseTime;
    const events: Uint8Array[] = [];
    if (!started) {
      const startTimeHeader = header('Nexus-Operation-Start-Time');
      const parsedStartTime = startTimeHeader ? parseDateTimeString(startTimeHeader) : eventTime;
      if (!Number.isFinite(parsedStartTime)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Nexus-Operation-Start-Time must be a valid timestamp');
      }
      events.push(historyEvent(record.nextEventId, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
        'nexusOperationStartedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          operationId: operationToken,
          operationToken,
          requestId: String(scheduled.requestId ?? ''),
        }, parsedStartTime, { links: linksFromNexusLinks(nexusHandlerLinks(header('Nexus-Link'))) }));
    }
    const effectiveStarted = started ?? { operationId: operationToken, operationToken };
    let terminalEvent: Uint8Array;
    if (state === 'succeeded') {
      terminalEvent = historyEvent(record.nextEventId + events.length,
        EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, 'nexusOperationCompletedEventAttributes', {
          scheduledEventId: task.scheduledEventId,
          result,
          requestId: String(scheduled.requestId ?? ''),
        }, eventTime);
    } else {
      let failure: NexusFailure;
      try {
        // Untrusted JSON from the handler: a Nexus failure (with `metadata` or `details`) or a Temporal Failure.
        const parsed = body.length
          ? JSON.parse(Buffer.from(body).toString('utf8')) as NexusFailureJson & NexusFailure
          : { message: `Nexus operation ${state}` };
        failure = parsed.metadata || parsed.details !== undefined
          ? nexusExternalFailureFromJson(parsed)
          : parsed;
      } catch {
        throw new RpcError(status.INVALID_ARGUMENT, 'Nexus failure callback body must be valid JSON');
      }
      const wrappedFailure = nexusOperationFailure(
        scheduled, task.scheduledEventId, state === 'canceled' ? nexusCanceledFailure(failure) : failure, effectiveStarted,
      );
      const eventType = state === 'canceled'
        ? EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED
        : EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED;
      const attributeName = state === 'canceled'
        ? 'nexusOperationCanceledEventAttributes'
        : 'nexusOperationFailedEventAttributes';
      terminalEvent = historyEvent(record.nextEventId + events.length, eventType, attributeName, {
        scheduledEventId: task.scheduledEventId,
        failure: wrappedFailure,
        requestId: String(scheduled.requestId ?? ''),
      }, eventTime);
    }
    events.push(terminalEvent);
    const workflowTasks = this.deps.nextWorkflowTask(record, history, record);
    if (workflowTasks.length) {
      const scheduledEventId = record.nextEventId + events.length;
      events.push(await this.deps.workflowTaskScheduledEvent(scheduledEventId, record, history));
      for (const workflowTask of workflowTasks) workflowTask.scheduledEventId = scheduledEventId;
    }
    throwIfNexusRequestAborted(signal);
    if (task.leaseOwner && task.leaseUntil > 0) {
      const callbackTasks = record.workflowType === internalNexusHttpWorkflowType
        ? this.nexusHttpCallbackTasks(record, history, task.scheduledEventId)
        : [];
      const terminalStatus = nexusTaskWorkflowStatus(record, terminalEvent);
      const saved = await this.deps.store.completeTaskAndAppendHistory(task.taskToken, workflowKey(record), events, {
        newTasks: [...workflowTasks, ...callbackTasks],
        status: terminalStatus,
        invalidateTasks: [
          { kind: 'nexus', scheduledEventId: task.scheduledEventId, includeQueued: true },
          { kind: 'nexus-cancel', scheduledEventId: task.scheduledEventId, includeQueued: true },
          { kind: 'nexus-external', scheduledEventId: task.scheduledEventId, includeQueued: true },
          { kind: 'nexus-external-cancel', scheduledEventId: task.scheduledEventId, includeQueued: true },
        ],
      });
      if (!saved) throw new RpcError(status.NOT_FOUND, 'Nexus callback token was completed by another request');
    } else {
      const callbackTasks = record.workflowType === internalNexusHttpWorkflowType
        ? this.nexusHttpCallbackTasks(record, history, task.scheduledEventId)
        : [];
      await this.deps.store.appendHistory(workflowKey(record), events, [...workflowTasks, ...callbackTasks],
        nexusTaskWorkflowStatus(record, terminalEvent));
    }
  }
}
