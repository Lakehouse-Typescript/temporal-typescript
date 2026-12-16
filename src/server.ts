/**
 * Server entry point. Reads configuration, builds each role in startup order, starts the background processors,
 * installs shutdown, and binds the listeners. The modules under src/server/ only export builders; nothing starts
 * until this file calls them.
 */
// Imported first: it reports configuration errors during startup, including ones thrown while modules load.
import { startupFinished } from './server/startup-errors.js';
import { assertSqliteRuntimeSupported } from './persistence/sqlite-runtime.js';
import { installStructuredConsole, logFormatFromEnvironment, logLevelFromEnvironment } from './logging.js';
import type { FrontendMembershipCoordinator } from './transport/frontend-membership.js';
import { createPrometheusHttpServer, PrometheusRpcMetrics, prometheusHttpConfigFromEnvironment } from './transport/metrics.js';
import { startOperatorAndAdminServices } from './server/admin-role.js';
import { startBackgroundProcessors } from './server/background.js';
import { applyNexusCallbackUrlDefault, parseServerConfig } from './server/config.js';
import { createDynamicConfig, startDynamicSettings } from './server/dynamic-settings.js';
import { loadServerExtensions } from './server/extensions.js';
import { grpcServerOptions, registerGrpcServices } from './server/grpc-services.js';
import { createHealthServer } from './server/health-endpoint.js';
import { buildHistoryServices, initializeHistoryEngine, wireChasmActivityDispatch } from './server/history-role.js';
import { createHttpIngressServer } from './server/http-ingress.js';
import { createServerLifecycle } from './server/lifecycle.js';
import { loadAuthorizationAndValidateGrpcBindAddresses, prepareHttpIngressSecurity } from './server/listener-security.js';
import { startListeners } from './server/listeners.js';
import { bootstrapMatchingTaskQueue, createMatchingRpcService } from './server/matching-role.js';
import { startMembership } from './server/membership.js';
import { openHistoryPersistence, openMatchingPersistence, prepareHistoryData } from './server/persistence.js';
import { createServiceClients } from './server/service-clients.js';
import { createShutdown } from './server/shutdown.js';

assertSqliteRuntimeSupported();

// Install structured logging before anything else logs. TEMPORAL_LOG_FORMAT=json emits one JSON
// line per console call; an invalid value stops startup with a message naming the variable.
installStructuredConsole({ format: logFormatFromEnvironment(), level: logLevelFromEnvironment() });

// One Prometheus registry for every role in this process.
const prometheusMetrics = new PrometheusRpcMetrics();
const prometheusHttpConfig = prometheusHttpConfigFromEnvironment();
const metricsServer = createPrometheusHttpServer(prometheusMetrics, prometheusHttpConfig);
const grpcOptions = grpcServerOptions(prometheusMetrics);

// Configuration and listener security; every setting is validated before any store is opened.
const config = parseServerConfig(process.env);
const authorizationProvider = await loadAuthorizationAndValidateGrpcBindAddresses(config);
// The frontend rate limiter divides its global limits by the live frontend count, known once membership starts.
const frontendMembership: { current: FrontendMembershipCoordinator | undefined } = { current: undefined };
const dynamicConfig = createDynamicConfig(() => frontendMembership.current?.count ?? 0);
const { frontendRateLimiter } = dynamicConfig;
const httpSecurity = prepareHttpIngressSecurity(config, authorizationProvider);
applyNexusCallbackUrlDefault(process.env, config);

// History persistence, runtime settings, extension registries, and the CHASM engine.
const { asyncStore, storeWrites, cassandraPrimaryStore, cassandraHistoryStore, cassandraHistoryConnection } =
  await openHistoryPersistence(config, dynamicConfig.provider, prometheusMetrics);
const nexusSettings = startDynamicSettings(config, dynamicConfig, asyncStore, prometheusMetrics);
const historyData = await prepareHistoryData(config, asyncStore, prometheusMetrics);
const { historyShardRouter, externalVisibilityStore } = historyData;
const extensions = await loadServerExtensions(config, dynamicConfig.provider);
const engine = await initializeHistoryEngine(config, asyncStore, extensions, dynamicConfig.businessIdReuseLimiter);
const { chasmEngine } = engine;

// Service clients, membership, and the Matching role.
const clients = createServiceClients(config);
const { matchingClient, historyClient, historyServiceProxy } = clients;
wireChasmActivityDispatch(config, extensions.activityChasmLibrary, matchingClient, engine.activityChasmCoordinator);
const membership = startMembership(config, asyncStore, historyClient);
frontendMembership.current = membership.frontend;
const { matchingTaskQueue, cassandraMatchingTaskReader } = await openMatchingPersistence(
  config, cassandraPrimaryStore, prometheusMetrics,
);
const matchingRpcService = createMatchingRpcService(config, matchingTaskQueue, clients, prometheusMetrics);
await bootstrapMatchingTaskQueue(config, matchingTaskQueue, asyncStore, historyClient);

// The History role, then the operator and admin services over it.
const { workflowService, workerDeploymentVersionLifecycle, workerControllerService, chasmTaskWorker, testService } =
  await buildHistoryServices({
    config, asyncStore, clients, matchingTaskQueue, extensions, historyData, nexusSettings, dynamicConfig, engine,
    prometheusMetrics,
  });
const { operatorService, adminService, serverVersionChecker } = await startOperatorAndAdminServices({
  config, asyncStore, workflowService, matchingClient, historyShardRouter, chasmEngine,
  clusterMembership: membership.cluster,
});

// Listeners: built here, bound last.
const grpc = registerGrpcServices({
  config, options: grpcOptions, authorizationProvider, frontendRateLimiter, asyncStore, workflowService,
  operatorService, adminService, testService, matchingRpcService, matchingTaskQueue, historyClient, historyServiceProxy,
});
const callbackServer = createHttpIngressServer({
  config, security: httpSecurity, frontendRateLimiter, longPollDrainer: grpc.longPollDrainer, prometheusMetrics,
  asyncStore, workflowService, operatorService, testService, historyClient, historyServiceProxy,
});
const lifecycle = createServerLifecycle();
const healthServer = createHealthServer({
  config, lifecycle, asyncStore, matchingTaskQueue, historyClient, historyReady: grpc.historyReady,
});

startBackgroundProcessors({
  config, lifecycle, prometheusMetrics, asyncStore, storeWrites, cassandraHistoryStore, cassandraPrimaryStore, matchingTaskQueue,
  matchingClient, historyClient, workerControllerService, externalVisibilityStore, workflowService,
  chasmRegistry: extensions.chasmRegistry, chasmEngine, chasmTaskWorker, workerDeploymentVersionLifecycle,
});

const shutdown = createShutdown({
  config,
  lifecycle,
  grpc,
  httpServers: { callback: callbackServer, health: healthServer, metrics: metricsServer },
  backgroundWork: {
    workerControllerService,
    serverVersionChecker,
    nexusRetryPolicyProvider: nexusSettings.nexusRetryPolicyProvider,
    nexusCircuitBreakerSettingsProvider: nexusSettings.nexusCircuitBreakerSettingsProvider,
    dynamicConfig: dynamicConfig.provider,
    workflowService,
    frontendMembership: membership.frontend,
    clusterMembership: membership.cluster,
  },
  clients,
  stores: { historyShardRouter, matchingTaskQueue, cassandraMatchingTaskReader, asyncStore, cassandraHistoryConnection },
});
process.once('SIGINT', () => shutdown(0));
process.once('SIGTERM', () => shutdown(0));

const listenerFailures = await startListeners({
  config, grpcServers: grpc.servers, callbackServer, healthServer, metricsServer, metricsConfig: prometheusHttpConfig,
});
if (listenerFailures.length > 0) {
  for (const failure of listenerFailures) {
    console.error(failure.reason instanceof Error ? failure.reason.message : failure.reason);
  }
  shutdown(1);
} else {
  startupFinished();
  if (config.roles.runsBackgroundProcessors) {
    const { driver, databasePath } = config.persistence;
    console.log(`Temporal TypeScript background worker started using ${driver === 'sqlite' ? databasePath : driver}`);
  }
}
