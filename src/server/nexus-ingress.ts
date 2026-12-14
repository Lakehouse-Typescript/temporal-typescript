/**
 * Nexus HTTP routes: completion callbacks (`/namespaces/{ns}/nexus/callback`), endpoint dispatch
 * (`/nexus/endpoints/...`), and direct namespace and task queue dispatch (`/nexus/namespaces/...`). The API role
 * forwards each request to History; roles with a History store handle it in the workflow service.
 */
import { Metadata, status } from '@grpc/grpc-js';
import { validateNexusCompletionTokenRequestId, type TemporalWorkflowService } from '../history/workflow-service.js';
import type { TemporalHistoryClient } from '../history/history-client.js';
import { temporalClientCompatibilityError } from '../temporal-client-compatibility.js';
import {
  authenticateRequest,
  authenticationFailureRateLimitKey,
  type AuthorizationContext,
  type AuthorizationProvider,
  type AuthorizationTarget,
} from '../transport/authorization.js';
import { nexusHttpError, nexusHttpRequestTimeoutMs } from '../history/nexus/nexus-http.js';
import type { FrontendRateLimiter } from '../transport/frontend-rate-limiter.js';
import { nexusMaxRequestBytes, RpcError, validateIdentifierLength } from '../transport/grpc.js';
import { monotonicNow } from '../timers.js';
import { classifyHttpPeer, grpcStatusName, type HttpPeerPolicy } from '../transport/http-gateway.js';
import { closeHttpRequestAfterResponse } from '../transport/http-request-lifecycle.js';
import { ConcurrencyLimiter } from '../transport/concurrency-limiter.js';
import {
  InboundBodyBudget,
  type InboundBodyBudgetLease,
  inboundBodyReservationBytes,
} from '../transport/inbound-body-budget.js';
import type { KeyedTokenBucketLimiter } from '../transport/keyed-rate-limiter.js';
import type { ServerConfig } from './config.js';
import {
  httpErrorResponse,
  rejectWithoutReadingBody,
  rpcCode,
  type HttpRequest,
  type HttpResponse,
} from './http-responses.js';

export interface NexusIngressDependencies {
  config: ServerConfig;
  authorizationProvider: AuthorizationProvider | undefined;
  apiPeerPolicy: HttpPeerPolicy;
  callbackPeerPolicy: HttpPeerPolicy;
  nexusCallbackLimiter: KeyedTokenBucketLimiter | undefined;
  httpConcurrencyLimiter: ConcurrencyLimiter;
  requestBodyBudget: InboundBodyBudget;
  frontendRateLimiter: FrontendRateLimiter;
  historyClient: TemporalHistoryClient | undefined;
  workflowService: TemporalWorkflowService | undefined;
}

export interface NexusIngress {
  handleNexusCallback(request: HttpRequest, response: HttpResponse, encodedNamespace: string): Promise<void>;
  handleNexusRequest(
    request: HttpRequest,
    response: HttpResponse,
    url: URL,
    endpointMatch: RegExpExecArray | null,
    directMatch: RegExpExecArray | null,
  ): Promise<void>;
}

function nexusCallbackError(
  request: HttpRequest,
  response: HttpResponse,
  httpStatus: number,
  message: string,
  headers: Record<string, string> = {},
): void {
  closeHttpRequestAfterResponse(request, response);
  response.writeHead(httpStatus, {
    'content-type': 'text/plain; charset=utf-8',
    'cache-control': 'no-store',
    connection: 'close',
    ...headers,
  }).end(message);
}

function nexusRequestCapacityError(request: HttpRequest, response: HttpResponse, message: string): void {
  const capacityError = nexusHttpError(503, 'UNAVAILABLE', message, true);
  closeHttpRequestAfterResponse(request, response);
  response.writeHead(capacityError.statusCode, {
    ...capacityError.headers,
    'cache-control': 'no-store',
    connection: 'close',
    'retry-after': '1',
  }).end(capacityError.body);
}

export function createNexusIngress(deps: NexusIngressDependencies): NexusIngress {
  const {
    config, authorizationProvider, apiPeerPolicy, callbackPeerPolicy, nexusCallbackLimiter, httpConcurrencyLimiter,
    requestBodyBudget, frontendRateLimiter, historyClient, workflowService,
  } = deps;
  const { serviceRole } = config;
  const nexusCallbackMaxRequestBytes = config.nexus.callbackMaxRequestBytes;
  const nexusCallbackConcurrencyLimiter = new ConcurrencyLimiter(
    config.nexus.callbackMaxConcurrentRequests,
  );

  async function handleNexusCallback(
    request: HttpRequest,
    response: HttpResponse,
    encodedNamespace: string,
  ): Promise<void> {
    const callbackAbortController = new AbortController();
    const abortIfDisconnected = (): void => {
      if (!response.writableEnded) callbackAbortController.abort();
    };
    const cleanupCallbackDeadline = (): void => {
      clearTimeout(callbackDeadlineTimer);
      request.off('aborted', abortIfDisconnected);
      response.off('close', onResponseClose);
      response.off('finish', cleanupCallbackDeadline);
    };
    const onResponseClose = (): void => {
      abortIfDisconnected();
      cleanupCallbackDeadline();
    };
    const isDisconnected = (): boolean => callbackAbortController.signal.aborted || request.aborted ||
      response.destroyed || response.writableEnded;
    const callbackDeadlineTimer = setTimeout(() => {
      callbackAbortController.abort();
      if (response.destroyed || response.writableEnded) return;
      nexusCallbackError(request, response, 408, 'Nexus callback timed out');
    }, nexusHttpRequestTimeoutMs(undefined));
    request.once('aborted', abortIfDisconnected);
    response.once('close', onResponseClose);
    response.once('finish', cleanupCallbackDeadline);
    if (request.aborted || response.destroyed) callbackAbortController.abort();
    if (isDisconnected()) {
      cleanupCallbackDeadline();
      return;
    }
    let namespaceName: string;
    try {
      namespaceName = decodeURIComponent(encodedNamespace);
      validateIdentifierLength(namespaceName, 'namespace');
    } catch (error) {
      nexusCallbackError(request, response, 400, error instanceof RpcError ? error.message : 'Namespace path contains invalid percent encoding');
      return;
    }
    // The callback route authenticates with the callback token, so it also needs transport and abuse limits.
    const peer = classifyHttpPeer(request, callbackPeerPolicy);
    if (peer.remote && !peer.encrypted) {
      nexusCallbackError(request, response, 426, 'Remote Nexus callbacks require HTTPS');
      return;
    }
    if (nexusCallbackLimiter && !nexusCallbackLimiter.tryTake(namespaceName)) {
      nexusCallbackError(request, response, 429, `Nexus callback rate limit exceeded for namespace ${namespaceName}`, {
        'retry-after': String(nexusCallbackLimiter.retryAfterSeconds(namespaceName)),
      });
      return;
    }
    const declaredLength = Number(request.headers['content-length'] ?? 0);
    if (Number.isFinite(declaredLength) && declaredLength > nexusCallbackMaxRequestBytes) {
      nexusCallbackError(request, response, 413, `Nexus callback exceeds ${nexusCallbackMaxRequestBytes} byte limit`);
      return;
    }
    const headers = Object.fromEntries(Object.entries(request.headers).map(([name, value]) => [
      name,
      Array.isArray(value) ? value.join(',') : value ?? '',
    ]));
    const callbackToken = headers['token'] || headers['temporal-callback-token'] || headers['nexus-callback-token'] || '';
    if (!callbackToken) {
      nexusCallbackError(request, response, 401, 'Temporal-Callback-Token is required');
      return;
    }
    try {
      validateNexusCompletionTokenRequestId(callbackToken);
    } catch (error) {
      if (!(error instanceof RpcError) || error.code !== status.INVALID_ARGUMENT) throw error;
      nexusCallbackError(request, response, 400, error.message);
      return;
    }
    const releaseConcurrency = nexusCallbackConcurrencyLimiter.tryAcquire();
    if (!releaseConcurrency) {
      nexusCallbackError(request, response, 503, 'Nexus callback capacity is full', { 'retry-after': '1' });
      return;
    }
    const bodyBudgetLease = requestBodyBudget.createLease();
    const contentLengthHeader = request.headers['content-length'];
    const knownContentLength = typeof contentLengthHeader === 'string' &&
      Number.isSafeInteger(declaredLength) && declaredLength >= 0;
    try {
      const upfrontReservationBytes = inboundBodyReservationBytes(request);
      if (upfrontReservationBytes > 0 && !bodyBudgetLease.tryReserve(upfrontReservationBytes)) {
        nexusCallbackError(request, response, 503, 'Nexus callback body capacity is full', { 'retry-after': '1' });
        return;
      }
      const chunks: Buffer[] = [];
      let bodyLength = 0;
      try {
        for await (const chunk of request.iterator({ destroyOnReturn: false })) {
          if (isDisconnected()) return;
          const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          bodyLength += bytes.length;
          if (bodyLength > nexusCallbackMaxRequestBytes) {
            nexusCallbackError(request, response, 413, `Nexus callback exceeds ${nexusCallbackMaxRequestBytes} byte limit`);
            return;
          }
          if (!knownContentLength && !bodyBudgetLease.tryReserve(bytes.length)) {
            nexusCallbackError(request, response, 503, 'Nexus callback body capacity is full', { 'retry-after': '1' });
            return;
          }
          chunks.push(bytes);
        }
      } catch (error) {
        if (isDisconnected()) return;
        throw error;
      }
      try {
        const callbackRequest = {
          namespaceName,
          callbackToken,
          operationState: headers['nexus-operation-state'] || headers['temporal-operation-state'] || '',
          body: Buffer.concat(chunks),
          contentType: headers['content-type'] ?? '',
          headers,
        };
        if (isDisconnected()) return;
        if (serviceRole === 'api') {
          await historyClient!.completeNexusOperationFromCallback(callbackRequest, callbackAbortController.signal);
        } else await workflowService!.completeNexusOperationFromCallback(
          callbackRequest.namespaceName,
          callbackRequest.callbackToken,
          callbackRequest.operationState,
          callbackRequest.body,
          callbackRequest.contentType,
          callbackRequest.headers,
          callbackAbortController.signal,
        );
        if (isDisconnected()) return;
        response.writeHead(200).end();
      } catch (error) {
        if (isDisconnected()) return;
        const code = rpcCode(error);
        const clientError = httpErrorResponse(error, 'Nexus callback');
        const httpStatus = code === status.INVALID_ARGUMENT ? 400
          : code === status.UNAUTHENTICATED ? 401
            : code === status.NOT_FOUND ? 404
              : code === status.FAILED_PRECONDITION ? 409
                : code === status.UNAVAILABLE ? 503
                  : code === status.DEADLINE_EXCEEDED ? 504 : 500;
        response.writeHead(httpStatus, {
          'content-type': 'text/plain; charset=utf-8',
          ...(clientError.errorId ? { 'temporal-error-id': clientError.errorId } : {}),
        }).end(clientError.message);
      }
    } finally {
      bodyBudgetLease.release();
      releaseConcurrency();
    }
  }

  async function handleNexusRequest(
    request: HttpRequest,
    response: HttpResponse,
    url: URL,
    endpointMatch: RegExpExecArray | null,
    directMatch: RegExpExecArray | null,
  ): Promise<void> {
    const requestTimeoutHeader = request.headers['request-timeout'];
    let requestTimeoutMs: number;
    try {
      requestTimeoutMs = nexusHttpRequestTimeoutMs(
        Array.isArray(requestTimeoutHeader) ? requestTimeoutHeader.join(',') : requestTimeoutHeader,
      );
    } catch (error) {
      const clientError = nexusHttpError(400, 'BAD_REQUEST',
        error instanceof Error ? error.message : 'Invalid Nexus Request-Timeout header');
      closeHttpRequestAfterResponse(request, response);
      response.writeHead(clientError.statusCode, {
        ...clientError.headers,
        'cache-control': 'no-store',
        connection: 'close',
      }).end(clientError.body);
      return;
    }
    const nexusAbortController = new AbortController();
    const requestDeadline = Date.now() + requestTimeoutMs;
    const requestDeadlineMonotonic = monotonicNow() + requestTimeoutMs;
    const abortIfDisconnected = (): void => {
      if (!response.writableEnded) nexusAbortController.abort();
    };
    const cleanupNexusAbortListeners = (): void => {
      if (requestDeadlineTimer) clearTimeout(requestDeadlineTimer);
      request.off('aborted', abortIfDisconnected);
      response.off('close', onResponseClose);
      response.off('finish', cleanupNexusAbortListeners);
    };
    const onResponseClose = (): void => {
      abortIfDisconnected();
      cleanupNexusAbortListeners();
    };
    const isDisconnected = (): boolean => nexusAbortController.signal.aborted || response.destroyed || response.writableEnded;
    const stopIfDisconnected = (): boolean => {
      if (!isDisconnected()) return false;
      cleanupNexusAbortListeners();
      return true;
    };
    request.once('aborted', abortIfDisconnected);
    response.once('close', onResponseClose);
    response.once('finish', cleanupNexusAbortListeners);
    if (request.aborted || response.destroyed) nexusAbortController.abort();
    const requestDeadlineTimer = setTimeout(() => {
      nexusAbortController.abort();
      if (response.destroyed || response.writableEnded) return;
      const timeoutResponse = nexusHttpError(408, 'REQUEST_TIMEOUT', 'Nexus request timed out');
      closeHttpRequestAfterResponse(request, response);
      response.writeHead(timeoutResponse.statusCode, {
        ...timeoutResponse.headers,
        'cache-control': 'no-store',
        connection: 'close',
      }).end(timeoutResponse.body);
    }, Math.max(0, requestDeadlineMonotonic - monotonicNow()));
    if (stopIfDisconnected()) return;
    let endpointNamespace: string | undefined;
    let directNexus: { namespaceName: string; taskQueue: string; service: string; operation: string; cancel: boolean } | undefined;
    let bodyBudgetLease: InboundBodyBudgetLease | undefined;
    try {
      const peerAddress = request.socket.remoteAddress;
      const peer = classifyHttpPeer(request, apiPeerPolicy);
      if (peer.remote && !peer.encrypted) {
        throw new RpcError(status.UNAUTHENTICATED, 'Remote Nexus requests require HTTPS');
      }
      if (!authorizationProvider) {
        if (peer.remote) throw new RpcError(status.UNAUTHENTICATED, 'Remote Nexus requests require configured authorization');
      }
      const releaseRequestSlot = httpConcurrencyLimiter.tryAcquire();
      if (!releaseRequestSlot) {
        nexusRequestCapacityError(request, response, 'Nexus request capacity is full');
        return;
      }
      bodyBudgetLease = requestBodyBudget.createLease();
      if (response.destroyed || response.writableEnded) {
        releaseRequestSlot();
        bodyBudgetLease.release();
        cleanupNexusAbortListeners();
        return;
      }
      const requestBodyBudgetLease = bodyBudgetLease;
      const releaseOnResponseComplete = (): void => {
        response.off('finish', releaseOnResponseComplete);
        response.off('close', releaseOnResponseComplete);
        releaseRequestSlot();
        requestBodyBudgetLease.release();
      };
      response.once('finish', releaseOnResponseComplete);
      response.once('close', releaseOnResponseComplete);
      let target: AuthorizationTarget | undefined;
      if (endpointMatch) {
        let endpointId: string;
        let service: string;
        let operation: string;
        try {
          endpointId = decodeURIComponent(endpointMatch[1] ?? '');
          service = decodeURIComponent(endpointMatch[2] ?? '');
          operation = decodeURIComponent(endpointMatch[3] ?? '');
        } catch {
          throw new RpcError(status.INVALID_ARGUMENT, 'Nexus endpoint path contains invalid percent encoding');
        }
        endpointNamespace = serviceRole === 'api'
          ? await historyClient!.getNexusEndpointAuthorizationNamespace(endpointId, nexusAbortController.signal)
          : await workflowService!.getNexusEndpointAuthorizationNamespace(endpointId);
        if (stopIfDisconnected()) return;
        target = {
          apiName: 'Nexus',
          serviceName: 'temporal.api.workflowservice.v1.WorkflowService',
          methodName: 'pollNexusTaskQueue',
          namespace: endpointNamespace,
          request: { endpointId, service, operation },
        };
      } else {
        try {
          directNexus = {
            namespaceName: decodeURIComponent(directMatch![1] ?? ''),
            taskQueue: decodeURIComponent(directMatch![2] ?? ''),
            service: decodeURIComponent(directMatch![3] ?? ''),
            operation: decodeURIComponent(directMatch![4] ?? ''),
            cancel: Boolean(directMatch![5]),
          };
        } catch {
          throw new RpcError(status.INVALID_ARGUMENT, 'Nexus Namespace and Task Queue path contains invalid percent encoding');
        }
        endpointNamespace = directNexus.namespaceName;
        target = {
          apiName: '/temporal.api.nexusservice.v1.NexusService/DispatchByNamespaceAndTaskQueue',
          serviceName: 'temporal.api.nexusservice.v1.NexusService',
          methodName: 'DispatchByNamespaceAndTaskQueue',
          namespace: directNexus.namespaceName,
          request: {
            namespace: directNexus.namespaceName,
            taskQueue: directNexus.taskQueue,
            service: directNexus.service,
            operation: directNexus.operation,
            cancel: directNexus.cancel,
          },
        };
      }
      if (authorizationProvider && target) {
        const metadata = new Metadata();
        if (typeof request.headers.authorization === 'string') {
          metadata.set('authorization', request.headers.authorization);
        }
        const context: AuthorizationContext = {
          metadata,
          target,
          deadline: requestDeadline,
          peer: peerAddress ?? 'unknown',
          signal: nexusAbortController.signal,
        };
        const claims = await authenticateRequest(
          authorizationProvider, context, undefined,
          authenticationFailureRateLimitKey(context, (peer.clientAddress ?? peerAddress ?? 'unknown').toLowerCase()),
        );
        if (stopIfDisconnected()) return;
        const decision = await authorizationProvider.authorize(claims, target, context);
        if (stopIfDisconnected()) return;
        const allowed = typeof decision === 'boolean' ? decision : decision.allow;
        if (!allowed) throw new RpcError(status.PERMISSION_DENIED, 'Request unauthorized');
      }
    } catch (error) {
      if (stopIfDisconnected()) return;
      const code = rpcCode(error);
      const httpStatus = code === status.UNAUTHENTICATED ? 401
        : code === status.PERMISSION_DENIED ? 403
          : code === status.RESOURCE_EXHAUSTED ? 429
            : code === status.UNAVAILABLE ? 503
              : code === status.DEADLINE_EXCEEDED ? 504
                : code === status.INVALID_ARGUMENT ? 400 : 500;
      rejectWithoutReadingBody(request, response, httpStatus, JSON.stringify({
        code: code ?? status.INTERNAL,
        status: grpcStatusName(code ?? status.INTERNAL),
        message: httpStatus >= 500 ? 'Nexus request authorization failed'
          : error instanceof Error ? error.message : 'Request unauthorized',
      }));
      return;
    }
    if (!bodyBudgetLease) return;
    const requestBodyBudgetLease = bodyBudgetLease;
    const contentLengthHeader = request.headers['content-length'];
    const declaredContentLength = typeof contentLengthHeader === 'string' ? Number(contentLengthHeader) : undefined;
    if (declaredContentLength !== undefined && Number.isFinite(declaredContentLength) &&
      declaredContentLength > nexusMaxRequestBytes) {
      rejectWithoutReadingBody(request, response, 413, JSON.stringify({
        metadata: { type: 'nexus.HandlerError' },
        message: `Nexus request exceeds ${nexusMaxRequestBytes} byte limit`,
        details: { type: 'BAD_REQUEST' },
      }));
      return;
    }
    const upfrontReservationBytes = inboundBodyReservationBytes(request);
    if (upfrontReservationBytes > 0 && !requestBodyBudgetLease.tryReserve(upfrontReservationBytes)) {
      nexusRequestCapacityError(request, response, 'Nexus request body capacity is full');
      return;
    }
    const knownContentLength = typeof contentLengthHeader === 'string' &&
      Number.isSafeInteger(declaredContentLength) && (declaredContentLength ?? -1) >= 0;
    const chunks: Buffer[] = [];
    let bodyLength = 0;
    if (stopIfDisconnected()) return;
    try {
      for await (const chunk of request.iterator({ destroyOnReturn: false })) {
        if (stopIfDisconnected()) return;
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        bodyLength += bytes.length;
        if (bodyLength > nexusMaxRequestBytes) {
          rejectWithoutReadingBody(request, response, 413, JSON.stringify({
            metadata: { type: 'nexus.HandlerError' },
            message: `Nexus request exceeds ${nexusMaxRequestBytes} byte limit`,
            details: { type: 'BAD_REQUEST' },
          }));
          return;
        }
        if (!knownContentLength && !requestBodyBudgetLease.tryReserve(bytes.length)) {
          nexusRequestCapacityError(request, response, 'Nexus request body capacity is full');
          return;
        }
        chunks.push(bytes);
      }
    } catch (error) {
      if (stopIfDisconnected()) return;
      throw error;
    }
    if (stopIfDisconnected()) return;
    const headers = Object.fromEntries(Object.entries(request.headers).map(([name, value]) => [
      name,
      Array.isArray(value) ? value.join(',') : value ?? '',
    ]));
    headers['request-timeout'] = `${Math.max(1, Math.floor(requestDeadlineMonotonic - monotonicNow()))}ms`;
    let releaseNexusDispatch: (() => void) | undefined;
    try {
      const clientMetadata = new Metadata();
      for (const name of ['client-name', 'client-version', 'supported-server-versions']) {
        const rawValue = request.headers[name];
        const values = Array.isArray(rawValue) ? rawValue : rawValue === undefined ? [] : [rawValue];
        for (const value of values) clientMetadata.add(name, value);
      }
      const compatibilityError = temporalClientCompatibilityError(clientMetadata, true);
      if (compatibilityError) {
        throw new RpcError(compatibilityError.code, compatibilityError.message, compatibilityError.protoDetails);
      }
      const endpointId = endpointMatch ? decodeURIComponent(endpointMatch[1] ?? '') : undefined;
      const namespaceName = directNexus?.namespaceName;
      const taskQueue = directNexus?.taskQueue;
      const service = endpointMatch
        ? decodeURIComponent(endpointMatch[2] ?? '') : directNexus!.service;
      const operation = endpointMatch
        ? decodeURIComponent(endpointMatch[3] ?? '') : directNexus!.operation;
      if (endpointId !== undefined) validateIdentifierLength(endpointId, 'endpointId');
      validateIdentifierLength(service, 'service');
      validateIdentifierLength(operation, 'operation');
      if (namespaceName !== undefined) validateIdentifierLength(namespaceName, 'namespace');
      if (taskQueue !== undefined) validateIdentifierLength(taskQueue, 'taskQueue');
      const requestBody = Buffer.concat(chunks);
      releaseNexusDispatch = frontendRateLimiter.acquireNexusDispatchRequest(endpointNamespace!);
      const nexusResponse = serviceRole === 'api'
        ? await historyClient!.handleNexusHttpRequest({
          ...(endpointId === undefined ? { namespaceName: namespaceName!, taskQueue: taskQueue! } : { endpointId }),
          service,
          operation,
          cancel: endpointMatch ? Boolean(endpointMatch[4]) : directNexus!.cancel,
          url: url.toString(),
          headers,
          body: requestBody,
          signal: nexusAbortController.signal,
        })
        : endpointId !== undefined
          ? await workflowService!.handleNexusHttpRequest(
            endpointId, service, operation, Boolean(endpointMatch![4]), url, headers, requestBody,
            nexusAbortController.signal,
          )
          : await workflowService!.handleNexusHttpRequestByNamespaceAndTaskQueue(
            namespaceName!, taskQueue!, service, operation, directNexus!.cancel, url, headers, requestBody,
            nexusAbortController.signal,
          );
      if (stopIfDisconnected()) return;
      response.writeHead(nexusResponse.statusCode, nexusResponse.headers).end(nexusResponse.body);
    } catch (error) {
      if (stopIfDisconnected()) return;
      const code = rpcCode(error);
      const clientError = httpErrorResponse(error, 'Nexus HTTP request');
      const httpStatus = code === status.UNAVAILABLE ? 503
        : code === status.DEADLINE_EXCEEDED ? 504
          : code === status.RESOURCE_EXHAUSTED ? 429
          : code === status.UNAUTHENTICATED ? 401
            : code === status.PERMISSION_DENIED ? 403
          : code === status.INVALID_ARGUMENT ? 400
            : code === status.NOT_FOUND ? 404
              : code === status.FAILED_PRECONDITION ? 409 : 502;
      response.writeHead(httpStatus, {
        'content-type': 'application/json',
        ...(clientError.errorId ? { 'temporal-error-id': clientError.errorId } : {}),
      }).end(JSON.stringify({
        metadata: { type: 'nexus.HandlerError' },
        message: clientError.message,
        details: {
          type: code === status.RESOURCE_EXHAUSTED ? 'RESOURCE_EXHAUSTED'
            : httpStatus >= 500 ? 'INTERNAL' : 'BAD_REQUEST',
        },
        ...(clientError.errorId ? { errorId: clientError.errorId } : {}),
      }));
    } finally {
      releaseNexusDispatch?.();
      cleanupNexusAbortListeners();
    }
  }

  return { handleNexusCallback, handleNexusRequest };
}
