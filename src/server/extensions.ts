/**
 * Registries that operators can extend: CHASM component libraries, Worker Controller compute providers and scaling
 * algorithms, and archival object stores. Built-in entries are registered first; modules listed in
 * TEMPORAL_WORKER_CONTROLLER_MODULES, TEMPORAL_ARCHIVAL_MODULES, and TEMPORAL_CHASM_MODULES are imported afterwards,
 * only on the roles that use them.
 */
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { ChasmRegistry } from '../chasm/registry.js';
import { createTemporalScheduleChasmLibrary } from '../chasm/schedule.js';
import { createTemporalActivityChasmLibrary } from '../chasm/activity.js';
import { ArchiveObjectStoreProviderRegistry } from '../history/archive-storage.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../history/workflow-task-completion-pagination.js';
import {
  AwsAgentCoreWorkerComputeProvider,
  AwsLambdaWorkerComputeProvider,
  NoSyncWorkerScalingAlgorithm,
  RateBasedWorkerScalingAlgorithm,
  AwsEcsWorkerComputeProvider,
  GcpCloudRunWorkerComputeProvider,
  WorkerComputeProviderRegistry,
  WorkerScalingAlgorithmRegistry,
} from '../worker-controller/index.js';
import type { ServerConfig } from './config.js';

export interface ServerExtensions {
  chasmRegistry: ChasmRegistry;
  scheduleChasmLibrary: ReturnType<typeof createTemporalScheduleChasmLibrary>;
  activityChasmLibrary: ReturnType<typeof createTemporalActivityChasmLibrary>;
  workerComputeProviderRegistry: WorkerComputeProviderRegistry;
  workerScalingAlgorithmRegistry: WorkerScalingAlgorithmRegistry;
  archiveObjectStoreProviders: ArchiveObjectStoreProviderRegistry;
}

export async function loadServerExtensions(
  config: ServerConfig,
  dynamicConfig: WorkflowTaskCompletionPaginationConfigProvider,
): Promise<ServerExtensions> {
  const { serviceRole } = config;
  const chasmRegistry = new ChasmRegistry();
  const scheduleChasmLibrary = createTemporalScheduleChasmLibrary();
  chasmRegistry.registerLibrary(scheduleChasmLibrary.definition);
  const activityChasmLibrary = createTemporalActivityChasmLibrary();
  chasmRegistry.registerLibrary(activityChasmLibrary.definition);
  const workerComputeProviderRegistry = new WorkerComputeProviderRegistry();
  workerComputeProviderRegistry.register(new AwsAgentCoreWorkerComputeProvider(
    () => dynamicConfig.workerControllerAwsRequireRoleAndExternalId(),
  ));
  workerComputeProviderRegistry.register(new AwsLambdaWorkerComputeProvider(
    () => dynamicConfig.workerControllerAwsRequireRoleAndExternalId(),
  ));
  workerComputeProviderRegistry.register(new AwsEcsWorkerComputeProvider(
    () => dynamicConfig.workerControllerAwsRequireRoleAndExternalId(),
  ));
  workerComputeProviderRegistry.register(new GcpCloudRunWorkerComputeProvider());
  const workerScalingAlgorithmRegistry = new WorkerScalingAlgorithmRegistry();
  workerScalingAlgorithmRegistry.register(new NoSyncWorkerScalingAlgorithm());
  workerScalingAlgorithmRegistry.register(new RateBasedWorkerScalingAlgorithm());
  if (serviceRole === 'all' || serviceRole === 'history' || serviceRole === 'worker') {
    for (const modulePath of config.extensionModules.workerController) {
      const workerControllerModule = await import(pathToFileURL(resolve(modulePath)).href) as {
        registerWorkerComputeProviders?: (registry: WorkerComputeProviderRegistry) => unknown;
        registerWorkerScalingAlgorithms?: (registry: WorkerScalingAlgorithmRegistry) => unknown;
      };
      if (!workerControllerModule.registerWorkerComputeProviders &&
        !workerControllerModule.registerWorkerScalingAlgorithms) {
        throw new Error(`Worker controller module ${modulePath} must register a compute provider or scaling algorithm`);
      }
      await workerControllerModule.registerWorkerComputeProviders?.(workerComputeProviderRegistry);
      await workerControllerModule.registerWorkerScalingAlgorithms?.(workerScalingAlgorithmRegistry);
    }
  }
  const archiveObjectStoreProviders = new ArchiveObjectStoreProviderRegistry();
  if (serviceRole === 'all' || serviceRole === 'history' || serviceRole === 'worker') {
    for (const modulePath of config.extensionModules.archival) {
      const archiveModule = await import(pathToFileURL(resolve(modulePath)).href) as {
        registerArchiveProviders?: (registry: ArchiveObjectStoreProviderRegistry) => unknown;
      };
      if (typeof archiveModule.registerArchiveProviders !== 'function') {
        throw new Error(`Archival module ${modulePath} must export registerArchiveProviders(registry)`);
      }
      await archiveModule.registerArchiveProviders(archiveObjectStoreProviders);
    }
  }
  if (config.roles.runsBackgroundProcessors) {
    for (const modulePath of config.extensionModules.chasm) {
      const chasmModule = await import(pathToFileURL(resolve(modulePath)).href) as {
        registerChasm?: (registry: ChasmRegistry) => unknown;
      };
      if (typeof chasmModule.registerChasm !== 'function') {
        throw new Error(`CHASM module ${modulePath} must export registerChasm(registry)`);
      }
      await chasmModule.registerChasm(chasmRegistry);
    }
  }
  return {
    chasmRegistry,
    scheduleChasmLibrary,
    activityChasmLibrary,
    workerComputeProviderRegistry,
    workerScalingAlgorithmRegistry,
    archiveObjectStoreProviders,
  };
}
