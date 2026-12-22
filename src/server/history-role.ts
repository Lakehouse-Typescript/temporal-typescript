/**
 * The History role: the CHASM engine, the workflow service, and the services that hang off it (worker deployment
 * lifecycle, Worker Controller, CHASM task worker, test service). Every History-side object is built only when this
 * process has a History store.
 */
import { createTemporalActivityChasmLibrary, chasmActivityMatchingTaskSnapshot, TemporalActivityChasmCoordinator } from '../chasm/activity.js';
import { ChasmEngine } from '../chasm/engine.js';
import { ScheduleChasmCoordinator } from '../chasm/schedule.js';
import { ChasmTaskWorker } from '../chasm/worker.js';
import type { BusinessIdReuseLimiter } from '../history/business-id-reuse-limiter.js';
import { TemporalTestService } from '../history/test-service.js';
import { WorkerDeploymentVersionLifecycleService } from '../history/worker-deployment-version-lifecycle.js';
import { TemporalWorkflowService } from '../history/workflow-service.js';
import { chasmActivityTaskId } from '../matching/chasm-activity-task.js';
import type { TemporalMatchingClient } from '../matching/matching-client.js';
import type { AsyncMatchingTaskStore } from '../matching/matching-task-store.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import type { PrometheusRpcMetrics } from '../transport/metrics.js';
import { WorkerControllerService } from '../worker-controller/index.js';
import type { ServerConfig } from './config.js';
import type { RegisterStartupCleanup } from './startup-resources.js';
import type { DynamicConfig, NexusSettings } from './dynamic-settings.js';
import type { ServerExtensions } from './extensions.js';
import type { HistoryData } from './persistence.js';
import type { ServiceClients } from './service-clients.js';

export interface HistoryEngine {
  chasmEngine: ChasmEngine | undefined;
  activityChasmCoordinator: TemporalActivityChasmCoordinator | undefined;
}

/** Initializes test-service time skipping in the store, then builds the CHASM engine over the registry. */
export async function initializeHistoryEngine(
  config: ServerConfig,
  asyncStore: NativeAsyncEventStore | undefined,
  extensions: ServerExtensions,
  businessIdReuseLimiter: BusinessIdReuseLimiter,
): Promise<HistoryEngine> {
  const { serviceRole, testService } = config;
  const { chasmRegistry } = extensions;
  if (asyncStore &&
    (serviceRole === 'all' || serviceRole === 'history' || (testService.enabled && serviceRole === 'worker'))) {
    await asyncStore.initializeTestServiceTimeSkipping(
      Date.now(), testService.enabled, testService.resetTimeSkippingOnStart,
    );
  }
  const chasmEngine = asyncStore
    ? new ChasmEngine(asyncStore, chasmRegistry, config.history.shardCount, businessIdReuseLimiter)
    : undefined;
  const activityChasmCoordinator = asyncStore && chasmEngine
    ? new TemporalActivityChasmCoordinator(asyncStore, chasmEngine, chasmRegistry)
    : undefined;
  return { chasmEngine, activityChasmCoordinator };
}

/** Dispatches scheduled CHASM activities to Matching when this process delivers History tasks to Matching. */
export function wireChasmActivityDispatch(
  config: ServerConfig,
  activityChasmLibrary: ReturnType<typeof createTemporalActivityChasmLibrary>,
  matchingClient: TemporalMatchingClient | undefined,
  activityChasmCoordinator: TemporalActivityChasmCoordinator | undefined,
): void {
  if (!matchingClient) return;
  const historyShardCount = config.history.shardCount;
  activityChasmLibrary.setDispatchHandler(async context => {
    if (!activityChasmCoordinator) throw new Error('CHASM Activity coordinator is unavailable');
    const { state } = context;
    const ref = {
      namespaceId: state.namespaceId,
      activityId: state.activityId,
      runId: state.runId,
      attempt: state.attempt,
      generation: state.matchingTaskGeneration,
    };
    const taskId = chasmActivityTaskId(ref);
    const key = activityChasmCoordinator.executionKey(ref);
    await activityChasmCoordinator.transition(key, { type: 'dispatching', now: context.now, taskId });
    const current = await activityChasmCoordinator.taskState(ref);
    if (!current || current.status !== 'scheduled' || current.attempt !== ref.attempt ||
      current.matchingTaskGeneration !== ref.generation || current.dispatchedTaskId === taskId) return;
    await matchingClient.syncTaskQueueTask(chasmActivityMatchingTaskSnapshot(current, historyShardCount));
    await activityChasmCoordinator.transition(key, { type: 'dispatched', now: Date.now(), taskId });
  });
}

export interface HistoryServiceDependencies {
  config: ServerConfig;
  asyncStore: NativeAsyncEventStore | undefined;
  clients: ServiceClients;
  matchingTaskQueue: AsyncMatchingTaskStore | undefined;
  extensions: ServerExtensions;
  historyData: HistoryData;
  nexusSettings: NexusSettings;
  dynamicConfig: DynamicConfig;
  engine: HistoryEngine;
  prometheusMetrics: PrometheusRpcMetrics;
}

export interface HistoryServices {
  workflowService: TemporalWorkflowService | undefined;
  workerDeploymentVersionLifecycle: WorkerDeploymentVersionLifecycleService | undefined;
  workerControllerService: WorkerControllerService | undefined;
  chasmTaskWorker: ChasmTaskWorker | undefined;
  testService: TemporalTestService | undefined;
}

/** Builds and initializes the workflow service, then the services that depend on it. */
export async function buildHistoryServices(
  deps: HistoryServiceDependencies,
  registerCleanup?: RegisterStartupCleanup,
): Promise<HistoryServices> {
  const { config, asyncStore, extensions } = deps;
  const dynamicConfig = deps.dynamicConfig.provider;
  const { chasmEngine, activityChasmCoordinator } = deps.engine;
  const { chasmRegistry, scheduleChasmLibrary } = extensions;
  const { cluster, roles } = config;
  const localClusterName = cluster.name;
  const historyShardCount = config.history.shardCount;
  const workflowService = asyncStore ? new TemporalWorkflowService(asyncStore, {
    nexusCallbackUrl: config.nexus.callbackUrl,
    pollTimeoutMs: 50_000,
    clusterName: localClusterName,
    initialFailoverVersion: cluster.initialFailoverVersion,
    failoverVersionIncrement: cluster.failoverVersionIncrement,
    workflowUpdateLimitProvider: config.history.workflowUpdateLimitProvider,
    runsBackgroundProcessors: roles.runsBackgroundProcessors,
    matchingClient: deps.clients.matchingClient,
    historyClient: deps.clients.historyClient,
    matchingTaskQueue: deps.matchingTaskQueue,
    clusterRuntimeInfo: {
      historyShardCount,
      persistenceStore: config.persistence.driver,
      visibilityStore: config.visibility.storeName,
    },
    enableTestServiceTimeSkipping: config.testService.enabled,
    enableSingleSessionWorkers: config.history.singleSessionWorkers,
    enableMultiSessionWorkers: config.history.multiSessionWorkers,
    archiveObjectStoreProviders: extensions.archiveObjectStoreProviders,
    historyShardRouter: deps.historyData.historyShardRouter,
    nexusRetryPolicyProvider: deps.nexusSettings.nexusRetryPolicyProvider,
    nexusCircuitBreaker: deps.nexusSettings.nexusCircuitBreaker,
    workflowTaskCompletionPaginationConfigProvider: dynamicConfig,
    visibilityReader: deps.historyData.externalVisibilityStore,
    prometheusMetrics: deps.prometheusMetrics,
    chasmTaskTypeIds: () => chasmRegistry.taskTypeIds(),
    businessIdReuseLimiter: deps.dynamicConfig.businessIdReuseLimiter,
  }) : undefined;
  if (workflowService) registerCleanup?.(() => workflowService.close());
  if (workflowService && chasmEngine) {
    workflowService.setChasmExecutionTaskRefresher(key => chasmEngine.refreshExecutionTasks(key));
  }
  if (workflowService && activityChasmCoordinator) {
    workflowService.setActivityChasmCoordinator(activityChasmCoordinator);
  }
  const scheduleChasmCoordinator = asyncStore && chasmEngine && workflowService
    ? new ScheduleChasmCoordinator(asyncStore, chasmEngine, chasmRegistry)
    : undefined;
  if (workflowService && scheduleChasmCoordinator) {
    workflowService.setScheduleChasmCoordinator(scheduleChasmCoordinator);
    scheduleChasmLibrary.setTaskHandler(context => scheduleChasmCoordinator.handleTask(
      context,
      localClusterName,
      (record, now) => workflowService.processDueScheduleFromChasm(record, now),
    ));
  }
  await workflowService?.initialize();
  const workerDeploymentVersionLifecycle = asyncStore && workflowService && chasmEngine
    ? new WorkerDeploymentVersionLifecycleService(
      asyncStore,
      chasmEngine,
      chasmRegistry,
      (namespaceId, deploymentName, buildId) => workflowService.workerDeploymentVersionHasOutstandingWorkflowExecutions(
        namespaceId, deploymentName, buildId,
      ),
      localClusterName,
      namespaceName => ({
        drainageVisibilityGraceMs:
          dynamicConfig.versionDrainageVisibilityGracePeriodMsForNamespace(namespaceName),
        drainageRefreshIntervalMs:
          dynamicConfig.versionDrainageRefreshIntervalMsForNamespace(namespaceName),
      }),
    )
    : undefined;
  if (workerDeploymentVersionLifecycle && workflowService) {
    workflowService.setWorkerDeploymentVersionLifecycle(workerDeploymentVersionLifecycle);
  }
  const workerControllerService = asyncStore && workflowService && chasmEngine
    ? new WorkerControllerService(
      asyncStore,
      chasmEngine,
      chasmRegistry,
      extensions.workerComputeProviderRegistry,
      dynamicConfig,
      (namespaceId, deploymentName, buildId, taskQueue, taskQueueType, now) =>
        workflowService.workerDeploymentVersionTaskQueueStats(
          namespaceId, deploymentName, buildId, taskQueue, taskQueueType, now,
        ),
      localClusterName,
      cluster.regionId,
      extensions.workerScalingAlgorithmRegistry,
      historyShardCount,
    )
    : undefined;
  if (workerControllerService) registerCleanup?.(() => workerControllerService.close());
  if (workerControllerService && workflowService) {
    workflowService.setWorkerComputeConfigValidator((computeConfig, context) =>
      workerControllerService.validateComputeConfig(computeConfig, context));
    workflowService.setWorkerControllerTaskAddedHandler((namespaceId, businessId, taskQueue, taskQueueType, availableAt) =>
      workerControllerService.signalTaskAddedForInstance(namespaceId, businessId, taskQueue, taskQueueType, availableAt));
  }
  const chasmTaskWorker = asyncStore && roles.runsBackgroundProcessors && chasmEngine
    ? new ChasmTaskWorker(asyncStore, chasmEngine, chasmRegistry)
    : undefined;
  const testService = config.testService.enabled && asyncStore ? new TemporalTestService(asyncStore) : undefined;
  return { workflowService, workerDeploymentVersionLifecycle, workerControllerService, chasmTaskWorker, testService };
}
