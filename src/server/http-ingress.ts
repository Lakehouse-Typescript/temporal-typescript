/**
 * The HTTP ingress listener (TEMPORAL_HTTP_HOST:TEMPORAL_HTTP_PORT): the REST/JSON HTTP API gateway, then the
 * Nexus callback, Nexus dispatch, and replication routes.
 */
import { createServer, type Server as HttpServer } from 'node:http';
import { createServer as createHttpsServer } from 'node:https';
import type { TemporalHistoryClient } from '../history/history-client.js';
import type { TemporalTestService } from '../history/test-service.js';
import type { TemporalWorkflowService } from '../history/workflow-service.js';
import type { TemporalOperatorService } from '../operator/operator-service.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { temporal } from '../temporal-proto.js';
import { authorizationConfigured, authorizeServiceHandlers } from '../transport/authorization.js';
import { ConcurrencyLimiter } from '../transport/concurrency-limiter.js';
import { InboundBodyBudget } from '../transport/inbound-body-budget.js';
import type { FrontendRateLimiter } from '../transport/frontend-rate-limiter.js';
import type { GrpcServiceProxy } from '../transport/grpc-proxy.js';
import {
  internalRequestIdMetadataKey,
  internalWorkflowRuleScanJobIdMetadataKey,
  internalWorkflowSourceMetadataKey,
} from '../transport/internal-request-fields.js';
import { httpRequestUrl, TemporalHttpGateway, type HttpGatewayService } from '../transport/http-gateway.js';
import {
  closeHttpRequestAfterResponse,
  drainOrCloseRejectedHttpRequest,
} from '../transport/http-request-lifecycle.js';
import { workflowServiceLongPolls, type LongPollDrainer } from '../transport/long-poll-drain.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import { operatorServiceDefinition, testServiceDefinition, workflowServiceDefinition } from '../transport/proto-service.js';
import type { ServerConfig } from './config.js';
import { httpErrorResponse, type HttpRequest, type HttpResponse } from './http-responses.js';
import type { HttpIngressSecurity } from './listener-security.js';
import { createNexusIngress } from './nexus-ingress.js';
import { createReplicationRequestHandler } from './replication-ingress.js';

export interface HttpIngressDependencies {
  config: ServerConfig;
  security: HttpIngressSecurity;
  frontendRateLimiter: FrontendRateLimiter;
  longPollDrainer: LongPollDrainer;
  prometheusMetrics: PrometheusRpcMetrics;
  asyncStore: NativeAsyncEventStore | undefined;
  workflowService: TemporalWorkflowService | undefined;
  operatorService: TemporalOperatorService | undefined;
  testService: TemporalTestService | undefined;
  historyClient: TemporalHistoryClient | undefined;
  historyServiceProxy: GrpcServiceProxy | undefined;
}

/** The REST/JSON gateway over the public services, when this role runs HTTP ingress with the HTTP API enabled. */
function createHttpApiGateway(
  deps: HttpIngressDependencies,
  concurrencyLimiter: ConcurrencyLimiter,
  bodyBudget: InboundBodyBudget,
): TemporalHttpGateway | undefined {
  const { config, security, frontendRateLimiter, longPollDrainer, historyServiceProxy } = deps;
  const { serviceRole, http } = config;
  const { authorizationProvider } = security;
  const externalVisibilityEnabled = config.visibility.externalEnabled;
  if (!(config.roles.runsHttpIngress && http.enableApi)) return undefined;
  const gatewayService = (
    reflection: HttpGatewayService['reflection'],
    serviceDefinition: HttpGatewayService['serviceDefinition'],
    localHandlers: HttpGatewayService['handlers'] | undefined,
  ): HttpGatewayService => {
    const handlers = serviceRole === 'api'
      ? historyServiceProxy?.handlers(serviceDefinition,
        serviceDefinition === workflowServiceDefinition
          ? [internalRequestIdMetadataKey, internalWorkflowRuleScanJobIdMetadataKey, internalWorkflowSourceMetadataKey] : [])
      : localHandlers;
    if (!handlers) throw new Error(`HTTP API service ${reflection.fullName} is not available for the ${serviceRole} role`);
    return {
      reflection,
      serviceDefinition,
      handlers: authorizeServiceHandlers(
        serviceDefinition,
        reflection.fullName,
        frontendRateLimiter.wrapHandlers(longPollDrainer.wrapHandlers(
          handlers as HttpGatewayService['handlers'], workflowServiceLongPolls,
        )),
        authorizationProvider,
        reflection.fullName === 'temporal.api.operatorservice.v1.OperatorService' && externalVisibilityEnabled,
      ),
    };
  };
  const services: HttpGatewayService[] = [
    gatewayService(
      temporal.api.workflowservice.v1.WorkflowService as unknown as HttpGatewayService['reflection'],
      workflowServiceDefinition,
      deps.workflowService?.handlers(),
    ),
    gatewayService(
      temporal.api.operatorservice.v1.OperatorService as unknown as HttpGatewayService['reflection'],
      operatorServiceDefinition,
      deps.operatorService?.handlers(),
    ),
  ];
  if (config.testService.enabled) {
    services.push(gatewayService(
      temporal.api.testservice.v1.TestService as unknown as HttpGatewayService['reflection'],
      testServiceDefinition,
      deps.testService?.handlers(),
    ));
  }
  return new TemporalHttpGateway(services, {
    maxRequestBytes: http.apiMaxRequestBytes,
    concurrencyLimiter,
    bodyBudget,
    requestTimeoutMs: http.apiRequestTimeoutMs,
    metrics: deps.prometheusMetrics,
    authorizationEnabled: authorizationConfigured(authorizationProvider),
    requireTlsForRemoteClients: true,
    trustProxyTls: http.trustProxyTls,
    trustedProxyCidrs: http.trustedProxies,
    trustLoopback: security.apiPeerPolicy.trustLoopback,
  });
}

/** Builds the HTTP (or HTTPS) ingress server; it is not listening until the entry point starts it. */
export function createHttpIngressServer(deps: HttpIngressDependencies): HttpServer {
  const { security } = deps;
  const httpConcurrencyLimiter = new ConcurrencyLimiter(deps.config.http.maxConcurrentRequests);
  const httpBodyBudget = new InboundBodyBudget(deps.config.http.maxInFlightBodyBytes);
  const httpApiGateway = createHttpApiGateway(deps, httpConcurrencyLimiter, httpBodyBudget);
  const handleReplicationRequest = createReplicationRequestHandler({
    replicationVerifier: security.replicationVerifier,
    callbackPeerPolicy: security.callbackPeerPolicy,
    requestBodyBudget: httpBodyBudget,
    historyClient: deps.historyClient,
    asyncStore: deps.asyncStore,
  });
  const { handleNexusCallback, handleNexusRequest } = createNexusIngress({
    config: deps.config,
    authorizationProvider: security.authorizationProvider,
    apiPeerPolicy: security.apiPeerPolicy,
    callbackPeerPolicy: security.callbackPeerPolicy,
    nexusCallbackLimiter: security.nexusCallbackLimiter,
    httpConcurrencyLimiter,
    requestBodyBudget: httpBodyBudget,
    frontendRateLimiter: deps.frontendRateLimiter,
    historyClient: deps.historyClient,
    workflowService: deps.workflowService,
  });
  const callbackHandler = (request: HttpRequest, response: HttpResponse): void => {
    void (async () => {
      if (await httpApiGateway?.handleSafely(request, response)) return;
      const url = httpRequestUrl(request);
      if (!url) {
        closeHttpRequestAfterResponse(request, response);
        response.writeHead(400, { connection: 'close' }).end();
        return;
      }
      const callbackMatch = /^\/namespaces\/([^/]+)\/nexus\/callback$/.exec(url.pathname);
      const endpointMatch = /^\/nexus\/endpoints\/([^/]+)\/services\/([^/]+)\/([^/]+)(\/cancel)?$/.exec(url.pathname);
      const directMatch = /^\/nexus\/namespaces\/([^/]+)\/task-queues\/([^/]+)\/nexus-services\/([^/]+)\/([^/]+)(\/cancel)?$/.exec(url.pathname);
      const replicationMatch = url.pathname === '/internal/replication/v1/snapshot';
      if (!callbackMatch && !endpointMatch && !directMatch && !replicationMatch) {
        closeHttpRequestAfterResponse(request, response);
        response.writeHead(404, { connection: 'close' }).end();
        return;
      }
      if (request.method !== 'POST') {
        closeHttpRequestAfterResponse(request, response);
        response.writeHead(405, { allow: 'POST', connection: 'close' }).end();
        return;
      }
      if (replicationMatch) await handleReplicationRequest(request, response);
      else if (endpointMatch || directMatch) await handleNexusRequest(request, response, url, endpointMatch, directMatch);
      else await handleNexusCallback(request, response, callbackMatch![1] ?? '');
    })().catch(error => {
      if (response.destroyed || response.writableEnded) return;
      drainOrCloseRejectedHttpRequest(request, response);
      const clientError = httpErrorResponse(error, 'Nexus HTTP ingress');
      if (!response.headersSent) {
        response.writeHead(500, {
          'content-type': 'text/plain; charset=utf-8',
          ...(clientError.errorId ? { 'temporal-error-id': clientError.errorId } : {}),
        });
        response.end(clientError.message);
        return;
      }
      response.end();
    });
  };
  const server = security.tlsOptions
    ? createHttpsServer(security.tlsOptions, callbackHandler)
    : createServer(callbackHandler);
  return server;
}
