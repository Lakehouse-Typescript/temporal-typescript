/**
 * The gRPC listeners and what each one serves: the public frontend, the internal History API, and the Matching,
 * History, and Admin services, each with a grpc.health.v1 service reporting readiness.
 */
import { Server, type ServerOptions, type ServiceDefinition, type UntypedServiceImplementation } from '@grpc/grpc-js';
import type { TemporalAdminService } from '../history/admin-service.js';
import type { TemporalHistoryClient } from '../history/history-client.js';
import type { TemporalTestService } from '../history/test-service.js';
import type { TemporalWorkflowService } from '../history/workflow-service.js';
import type { TemporalMatchingRpcService } from '../matching/matching-rpc-service.js';
import type { AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import type { TemporalOperatorService } from '../operator/operator-service.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { authorizeServiceHandlers, type AuthorizationProvider } from '../transport/authorization.js';
import type { FrontendRateLimiter } from '../transport/frontend-rate-limiter.js';
import { grpcServerTransportOptions } from '../transport/grpc.js';
import { GrpcHealthService } from '../transport/grpc-health.js';
import type { GrpcServiceProxy } from '../transport/grpc-proxy.js';
import {
  internalRequestIdMetadataKey,
  internalWorkflowRuleScanJobIdMetadataKey,
  internalWorkflowSourceMetadataKey,
} from '../transport/internal-request-fields.js';
import { publicIngressMetadataInterceptor } from '../transport/ingress-metadata.js';
import { LongPollDrainer, matchingServiceLongPolls, workflowServiceLongPolls } from '../transport/long-poll-drain.js';
import { prometheusServerInterceptor, type PrometheusRpcMetrics } from '../transport/metrics.js';
import {
  adminServiceDefinition,
  healthServiceDefinition,
  historyServiceDefinition,
  matchingServiceDefinition,
  operatorServiceDefinition,
  testServiceDefinition,
  workflowServiceDefinition,
} from '../transport/proto-service.js';
import { internalGrpcServerInterceptors } from '../transport/security.js';
import type { ServerConfig } from './config.js';

export interface GrpcServerOptionSets {
  frontend: ServerOptions;
  /** Shared by the internal History API, Matching, History, and Admin listeners. */
  internal: ServerOptions;
}

/**
 * Interceptor order matters: later interceptors wrap earlier ones, so the metrics interceptor (first) still
 * records calls that the ingress or identity interceptors reject.
 */
export function grpcServerOptions(prometheusMetrics: PrometheusRpcMetrics): GrpcServerOptionSets {
  const frontendGrpcServerOptions = {
    ...grpcServerTransportOptions('frontend'),
    interceptors: [prometheusServerInterceptor(prometheusMetrics), publicIngressMetadataInterceptor()],
  };
  const internalGrpcServerOptions = {
    ...grpcServerTransportOptions('internal'),
    interceptors: [prometheusServerInterceptor(prometheusMetrics), ...internalGrpcServerInterceptors()],
  };
  return { frontend: frontendGrpcServerOptions, internal: internalGrpcServerOptions };
}

function addGrpcService(
  target: Server,
  definition: ServiceDefinition,
  serviceName: string,
  handlers: UntypedServiceImplementation,
): void {
  const missingMethods = Object.keys(definition).filter(methodName => typeof handlers[methodName] !== 'function');
  if (missingMethods.length > 0) {
    throw new Error(`gRPC ${serviceName} is missing handlers for: ${missingMethods.join(', ')}`);
  }
  target.addService(definition, handlers);
}

export interface GrpcServers {
  /** Public WorkflowService, OperatorService, and TestService (TEMPORAL_ADDRESS). */
  frontend: Server;
  /** Internal History API for API-role frontends (TEMPORAL_HISTORY_SERVICE_ADDRESS). */
  historyApi: Server;
  matching: Server;
  history: Server;
  admin: Server;
}

export interface GrpcServiceDependencies {
  config: ServerConfig;
  options: GrpcServerOptionSets;
  authorizationProvider: AuthorizationProvider | undefined;
  frontendRateLimiter: FrontendRateLimiter;
  asyncStore: NativeAsyncEventStore | undefined;
  workflowService: TemporalWorkflowService | undefined;
  operatorService: TemporalOperatorService | undefined;
  adminService: TemporalAdminService | undefined;
  testService: TemporalTestService | undefined;
  matchingRpcService: TemporalMatchingRpcService | undefined;
  matchingTaskQueue: AsyncMatchingTaskStore | undefined;
  historyClient: TemporalHistoryClient | undefined;
  historyServiceProxy: GrpcServiceProxy | undefined;
}

export interface GrpcServices {
  servers: GrpcServers;
  /** Answers in-flight WorkflowService long polls on shutdown instead of waiting out the 50-second poll timeout. */
  longPollDrainer: LongPollDrainer;
  /** Answers in-flight MatchingService long polls on shutdown. */
  matchingLongPollDrainer: LongPollDrainer;
  /** Switched to NOT_SERVING when shutdown starts. */
  healthServices: GrpcHealthService[];
  /** True while this process owns at least one History shard. */
  historyReady: () => Promise<boolean>;
  matchingReady: () => Promise<boolean>;
}

/** Creates the gRPC servers and registers the services and health checks this role serves. */
export function registerGrpcServices(deps: GrpcServiceDependencies): GrpcServices {
  const {
    config, options, authorizationProvider, frontendRateLimiter, asyncStore, workflowService, operatorService,
    adminService, testService, matchingRpcService, matchingTaskQueue, historyClient, historyServiceProxy,
  } = deps;
  const { serviceRole, roles } = config;
  const externalVisibilityEnabled = config.visibility.externalEnabled;
  const enableTestService = config.testService.enabled;
  const server = new Server(options.frontend);
  const historyApiServer = new Server(options.internal);
  // Shutdown answers in-flight long polls through these instead of waiting for the 50-second poll timeout.
  const longPollDrainer = new LongPollDrainer();
  const matchingLongPollDrainer = new LongPollDrainer();
  const registerHistoryApi = (target: Server, provider: AuthorizationProvider | undefined): void => {
    if (!workflowService || !operatorService) throw new Error('History service requires History persistence');
    const publicIngress = target === server;
    const workflowHandlers = longPollDrainer.wrapHandlers(
      workflowService.handlers(!publicIngress), workflowServiceLongPolls,
    );
    const operatorHandlers = operatorService.handlers();
    addGrpcService(target, workflowServiceDefinition, 'WorkflowService', authorizeServiceHandlers(
      workflowServiceDefinition,
      'temporal.api.workflowservice.v1.WorkflowService',
      publicIngress ? frontendRateLimiter.wrapHandlers(workflowHandlers) : workflowHandlers,
      provider,
    ));
    addGrpcService(target, operatorServiceDefinition, 'OperatorService', authorizeServiceHandlers(
      operatorServiceDefinition,
      'temporal.api.operatorservice.v1.OperatorService',
      publicIngress ? frontendRateLimiter.wrapHandlers(operatorHandlers) : operatorHandlers,
      provider,
      externalVisibilityEnabled,
      { namespaceNameById: async id => (await asyncStore?.getNamespaceById(id))?.name },
    ));
    if (testService) {
      const testHandlers = testService.handlers();
      addGrpcService(target, testServiceDefinition, 'TestService', authorizeServiceHandlers(
        testServiceDefinition,
        'temporal.api.testservice.v1.TestService',
        publicIngress ? frontendRateLimiter.wrapHandlers(testHandlers) : testHandlers,
        provider,
      ));
    }
  };
  if (serviceRole === 'all' || serviceRole === 'history') {
    if (!asyncStore || !operatorService) throw new Error('History service requires History persistence');
    const service = serviceRole === 'history' ? historyApiServer : server;
    registerHistoryApi(service, service === server ? authorizationProvider : undefined);
    if (serviceRole === 'all' && roles.runsInternalHistoryApi) registerHistoryApi(historyApiServer, undefined);
  } else if (serviceRole === 'worker' && roles.runsInternalHistoryApi) {
    registerHistoryApi(historyApiServer, undefined);
  }
  if (roles.runsInternalHistoryApi) {
    if (!workflowService || !adminService) throw new Error('Internal History API requires History persistence');
    addGrpcService(historyApiServer, historyServiceDefinition, 'HistoryService', workflowService.historyHandlers());
    addGrpcService(historyApiServer, adminServiceDefinition, 'AdminService', adminService.handlers());
  }
  if (serviceRole === 'api' && historyServiceProxy) {
    addGrpcService(server, workflowServiceDefinition, 'WorkflowService', authorizeServiceHandlers(
      workflowServiceDefinition,
      'temporal.api.workflowservice.v1.WorkflowService',
      frontendRateLimiter.wrapHandlers(longPollDrainer.wrapHandlers(
        historyServiceProxy.handlers(workflowServiceDefinition, [
          internalRequestIdMetadataKey,
          internalWorkflowRuleScanJobIdMetadataKey,
          internalWorkflowSourceMetadataKey,
        ]),
        workflowServiceLongPolls,
      )),
      authorizationProvider,
    ));
    addGrpcService(server, operatorServiceDefinition, 'OperatorService', authorizeServiceHandlers(
      operatorServiceDefinition,
      'temporal.api.operatorservice.v1.OperatorService',
      frontendRateLimiter.wrapHandlers(historyServiceProxy.handlers(operatorServiceDefinition)),
      authorizationProvider,
      externalVisibilityEnabled,
    ));
    if (enableTestService) {
      addGrpcService(server, testServiceDefinition, 'TestService', authorizeServiceHandlers(
        testServiceDefinition,
        'temporal.api.testservice.v1.TestService',
        frontendRateLimiter.wrapHandlers(historyServiceProxy.handlers(testServiceDefinition)),
        authorizationProvider,
      ));
    }
  }
  const matchingServer = new Server(options.internal);
  if (roles.runsMatching) {
    if (!matchingRpcService) throw new Error('Matching service requires its task queue and History client');
    addGrpcService(matchingServer, matchingServiceDefinition, 'MatchingService',
      matchingLongPollDrainer.wrapHandlers(matchingRpcService.handlers(), matchingServiceLongPolls));
  }
  const historyServer = new Server(options.internal);
  if (roles.runsHistoryService) {
    if (!workflowService) throw new Error('History service requires History persistence');
    addGrpcService(historyServer, historyServiceDefinition, 'HistoryService', workflowService.historyHandlers());
  }
  const adminServer = new Server(options.internal);
  if (roles.runsAdminService) {
    if (!adminService) throw new Error('Admin service requires History persistence');
    addGrpcService(adminServer, adminServiceDefinition, 'AdminService', adminService.handlers());
  }
  const grpcHealthServices: GrpcHealthService[] = [];
  const addGrpcHealth = (target: Server, readiness: Record<string, () => boolean | Promise<boolean>>): void => {
    const healthService = new GrpcHealthService(readiness);
    grpcHealthServices.push(healthService);
    addGrpcService(target, healthServiceDefinition, 'Health', healthService.handlers());
  };
  const historyReady = async (): Promise<boolean> => await asyncStore?.hasOwnedHistoryShards() === true;
  const matchingReady = async (): Promise<boolean> => {
    if (serviceRole !== 'matching' && serviceRole !== 'all') return historyReady();
    if (!matchingTaskQueue || !historyClient) return false;
    try {
      await matchingTaskQueue.healthCheck();
      return await historyClient.isHistoryServiceServing();
    } catch {
      return false;
    }
  };
  if (roles.runsFrontend) {
    const readiness = serviceRole === 'api'
      ? {
        'temporal.api.workflowservice.v1.WorkflowService': () => historyServiceProxy?.isServiceServing('temporal.api.workflowservice.v1.WorkflowService') ?? false,
        'temporal.api.operatorservice.v1.OperatorService': () => historyServiceProxy?.isServiceServing('temporal.api.operatorservice.v1.OperatorService') ?? false,
        ...(enableTestService ? {
          'temporal.api.testservice.v1.TestService': () => historyServiceProxy?.isServiceServing('temporal.api.testservice.v1.TestService') ?? false,
        } : {}),
      }
      : {
        'temporal.api.workflowservice.v1.WorkflowService': historyReady,
        'temporal.api.operatorservice.v1.OperatorService': historyReady,
        ...(enableTestService ? { 'temporal.api.testservice.v1.TestService': historyReady } : {}),
      };
    addGrpcHealth(server, readiness);
  }
  if (roles.runsInternalHistoryApi) {
    addGrpcHealth(historyApiServer, {
      'temporal.api.workflowservice.v1.WorkflowService': historyReady,
      'temporal.api.operatorservice.v1.OperatorService': historyReady,
      'server.api.historyservice.v1.HistoryService': historyReady,
      'temporal.server.api.adminservice.v1.AdminService': historyReady,
      ...(enableTestService ? { 'temporal.api.testservice.v1.TestService': historyReady } : {}),
    });
  }
  if (roles.runsMatching) {
    addGrpcHealth(matchingServer, {
      'server.api.matchingservice.v1.MatchingService': matchingReady,
    });
  }
  if (roles.runsHistoryService) {
    addGrpcHealth(historyServer, {
      'server.api.historyservice.v1.HistoryService': historyReady,
    });
  }
  if (roles.runsAdminService) {
    addGrpcHealth(adminServer, {
      'temporal.server.api.adminservice.v1.AdminService': historyReady,
    });
  }
  return {
    servers: {
      frontend: server,
      historyApi: historyApiServer,
      matching: matchingServer,
      history: historyServer,
      admin: adminServer,
    },
    longPollDrainer,
    matchingLongPollDrainer,
    healthServices: grpcHealthServices,
    historyReady,
    matchingReady,
  };
}
