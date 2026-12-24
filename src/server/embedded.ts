/**
 * Starts the service in the current Node.js process. Each instance owns its listeners and stores.
 */
import { assertSqliteRuntimeSupported } from '../persistence/sqlite-runtime.js';
import type { FrontendMembershipCoordinator } from '../transport/frontend-membership.js';
import { createPrometheusHttpServer, PrometheusRpcMetrics, prometheusHttpConfigFromEnvironment } from '../transport/metrics.js';
import { reloadGrpcSecurityConfig } from '../transport/security.js';
import { startOperatorAndAdminServices } from './admin-role.js';
import { startBackgroundProcessors } from './background.js';
import { parseServerConfig } from './config.js';
import { createDynamicConfig, startDynamicSettings } from './dynamic-settings.js';
import { loadServerExtensions } from './extensions.js';
import { grpcServerOptions, registerGrpcServices } from './grpc-services.js';
import { createHealthServer } from './health-endpoint.js';
import { buildHistoryServices, initializeHistoryEngine, wireChasmActivityDispatch } from './history-role.js';
import { createHttpIngressServer } from './http-ingress.js';
import { createServerLifecycle } from './lifecycle.js';
import { loadAuthorizationAndValidateGrpcBindAddresses, prepareHttpIngressSecurity } from './listener-security.js';
import { startListeners } from './listeners.js';
import { bootstrapMatchingTaskQueue, connectLocalMatchingTaskSync, createMatchingRpcService } from './matching-role.js';
import { startMembership } from './membership.js';
import { openHistoryPersistence, openMatchingPersistence, prepareHistoryData } from './persistence.js';
import { createServiceClients } from './service-clients.js';
import { createShutdown } from './shutdown.js';

import { StartupResources } from './startup-resources.js';

const configurableSettings = [
  'TEMPORAL_SERVICE_ROLE', 'TEMPORAL_ADDRESS', 'TEMPORAL_HISTORY_ADDRESS', 'TEMPORAL_HISTORY_TARGET',
  'TEMPORAL_MATCHING_ADDRESS', 'TEMPORAL_MATCHING_TARGET', 'TEMPORAL_MATCHING_TARGETS',
  'TEMPORAL_HISTORY_SERVICE_ADDRESS', 'TEMPORAL_HISTORY_SERVICE_TARGET', 'TEMPORAL_ADMIN_ADDRESS',
  'TEMPORAL_HTTP_HOST', 'TEMPORAL_HTTP_PORT', 'TEMPORAL_HEALTH_HOST', 'TEMPORAL_HEALTH_PORT',
  'TEMPORAL_MATCHING_HEALTH_HOST', 'TEMPORAL_MATCHING_HEALTH_PORT',
  'TEMPORAL_METRICS_ENABLED', 'TEMPORAL_METRICS_HOST', 'TEMPORAL_METRICS_PORT', 'TEMPORAL_METRICS_BEARER_TOKEN',
  'TEMPORAL_PERSISTENCE_DRIVER', 'TEMPORAL_DATABASE', 'TEMPORAL_DATABASE_URL',
  'TEMPORAL_MATCHING_PERSISTENCE_DRIVER', 'TEMPORAL_MATCHING_DATABASE', 'TEMPORAL_MATCHING_DATABASE_URL',
  'TEMPORAL_CLUSTER_NAME', 'TEMPORAL_CLUSTER_ADDRESS', 'TEMPORAL_CLUSTER_HTTP_ADDRESS',
  'TEMPORAL_NEXUS_CALLBACK_URL', 'TEMPORAL_VERSION_CHECK_DISABLED', 'TEMPORAL_SHUTDOWN_TIMEOUT',
  'TEMPORAL_DYNAMIC_CONFIG_FILE_PATH', 'TEMPORAL_CHASM_MODULES',
] as const;

/** Per-instance overrides for listener, persistence, and server settings. */
export type TemporalServerConfig = Readonly<Partial<Record<(typeof configurableSettings)[number], string | undefined>>>;

export interface TemporalServerOptions {
  /** Server configuration overrides, using the same names as the CLI environment variables. */
  config?: TemporalServerConfig;
}

export interface TemporalServer {
  /** Stops listeners, background work, and persistence. Repeated calls share the same result. */
  close(): Promise<void>;
}

export async function startTemporalServer(options: TemporalServerOptions = {}): Promise<TemporalServer> {
  for (const key of Object.keys(options.config ?? {})) {
    if (!(configurableSettings as readonly string[]).includes(key)) {
      throw new TypeError(`Unsupported per-instance setting: ${key}`);
    }
  }
  const environment = { ...process.env, ...options.config };
  const resources = new StartupResources();
  let shutdown: (() => Promise<void>) | undefined;
  try {
    assertSqliteRuntimeSupported();

    // Each server instance owns its Prometheus registry.
    const prometheusMetrics = new PrometheusRpcMetrics();
    const prometheusHttpConfig = prometheusHttpConfigFromEnvironment(environment);
    const metricsServer = createPrometheusHttpServer(prometheusMetrics, prometheusHttpConfig);
    const grpcOptions = grpcServerOptions(prometheusMetrics);

    // Configuration and listener security; every setting is validated before any store is opened.
    const config = parseServerConfig(environment);
    reloadGrpcSecurityConfig();
    const authorizationProvider = await loadAuthorizationAndValidateGrpcBindAddresses(config);
    // The frontend rate limiter divides its global limits by the live frontend count, known once membership starts.
    const frontendMembership: { current: FrontendMembershipCoordinator | undefined } = { current: undefined };
    const dynamicConfig = createDynamicConfig(() => frontendMembership.current?.count ?? 0);
    resources.add(() => dynamicConfig.provider.close());
    const { frontendRateLimiter } = dynamicConfig;
    const httpSecurity = prepareHttpIngressSecurity(config, authorizationProvider);

    // History persistence, runtime settings, extension registries, and the CHASM engine.
    const { asyncStore, storeWrites, cassandraPrimaryStore, cassandraHistoryStore, cassandraHistoryConnection } =
      await openHistoryPersistence(config, dynamicConfig.provider, prometheusMetrics, resources.add);
    const nexusSettings = startDynamicSettings(config, dynamicConfig, asyncStore, prometheusMetrics, resources.add);
    const historyData = await prepareHistoryData(config, asyncStore, prometheusMetrics, resources.add);
    const { historyShardRouter, externalVisibilityStore } = historyData;
    const extensions = await loadServerExtensions(config, dynamicConfig.provider);
    const engine = await initializeHistoryEngine(config, asyncStore, extensions, dynamicConfig.businessIdReuseLimiter);
    const { chasmEngine } = engine;

    // Service clients, membership, and the Matching role.
    const clients = createServiceClients(config, resources.add);
    const { matchingClient, historyClient, historyServiceProxy } = clients;
    wireChasmActivityDispatch(config, extensions.activityChasmLibrary, matchingClient, engine.activityChasmCoordinator);
    const membership = startMembership(config, asyncStore, historyClient, resources.add);
    frontendMembership.current = membership.frontend;
    const { matchingTaskQueue, cassandraMatchingTaskReader } = await openMatchingPersistence(
      config, cassandraPrimaryStore, prometheusMetrics, resources.add,
    );
    const matchingRpcService = createMatchingRpcService(config, matchingTaskQueue, clients, prometheusMetrics);
    connectLocalMatchingTaskSync(config, clients, matchingRpcService, prometheusMetrics);
    await bootstrapMatchingTaskQueue(config, matchingTaskQueue, asyncStore, historyClient);

    // The History role, then the operator and admin services over it.
    const { workflowService, workerDeploymentVersionLifecycle, workerControllerService, chasmTaskWorker, testService } =
      await buildHistoryServices({
        config, asyncStore, clients, matchingTaskQueue, extensions, historyData, nexusSettings, dynamicConfig, engine,
        prometheusMetrics,
      }, resources.add);
    const { operatorService, adminService, serverVersionChecker } = await startOperatorAndAdminServices({
      config, asyncStore, workflowService, matchingClient, historyShardRouter, chasmEngine,
      clusterMembership: membership.cluster,
    }, resources.add);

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

    shutdown = createShutdown({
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

    resources.release();
    startBackgroundProcessors({
      config, lifecycle, prometheusMetrics, asyncStore, storeWrites, cassandraHistoryStore, cassandraPrimaryStore, matchingTaskQueue,
      matchingClient, historyClient, workerControllerService, externalVisibilityStore, workflowService,
      chasmRegistry: extensions.chasmRegistry, chasmEngine, chasmTaskWorker, workerDeploymentVersionLifecycle,
    });

    const listenerFailures = await startListeners({
      config, grpcServers: grpc.servers, callbackServer, healthServer, metricsServer, metricsConfig: prometheusHttpConfig,
    });
    if (listenerFailures.length > 0) {
      throw new AggregateError(listenerFailures.map(failure => failure.reason), 'One or more listeners could not start');
    }
    if (config.roles.runsBackgroundProcessors) {
      const { driver, databasePath } = config.persistence;
      console.log(`Temporal TypeScript background worker started using ${driver === 'sqlite' ? databasePath : driver}`);
    }
    return { close: shutdown };
  } catch (error) {
    if (shutdown) {
      await shutdown().catch(cleanupError => console.error('Startup cleanup failed', cleanupError));
    } else {
      await resources.close();
    }
    throw error;
  }
}
