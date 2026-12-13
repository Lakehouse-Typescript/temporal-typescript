import { createHash } from 'node:crypto';
import type { NamespaceRecord, WorkerDeploymentRecord, WorkerDeploymentVersionRecord } from '../domain.js';
import { compareStringsOrdinal } from '../string-order.js';
import type { NativeAsyncEventStore, TaskQueueStatsRecord, WorkerDeploymentListCursor } from '../persistence/store.js';
import { temporal } from '../temporal-proto.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../history/workflow-task-completion-pagination.js';
import type { ChasmExecutionKey } from '../domain.js';
import { ChasmConcurrentUpdateError, ChasmEngine } from '../chasm/engine.js';
import { ChasmRegistry } from '../chasm/registry.js';
import type { ChasmTaskContext } from '../chasm/registry.js';
import { fullyQualifiedName } from '../chasm/archetypes.js';
import { TemporalHistoryClient } from '../history/history-client.js';
import { DEFAULT_HISTORY_SHARD_COUNT, workflowHistoryShardId, validateHistoryShardCount } from '../history/history-shards.js';
import { acquireAddressedGrpcClient, closeAddressedGrpcClients } from '../transport/addressed-grpc-client-cache.js';
import {
  WorkerComputeProviderRegistry,
  WorkerScalingAlgorithmRegistry,
  NoSyncWorkerScalingAlgorithm,
  type WorkerComputeConfig,
  type WorkerControllerRequestContext,
  type WorkerScalingDecisionContext,
  type WorkerScalingStatus,
} from './providers.js';

const workerControllerLibrary = 'workercontroller';
const workerControllerComponent = 'instance';
const workerControllerReconcileTask = 'reconcile';
const defaultWorkerControllerPollIntervalMs = 60_000;
// A reconcile chain whose next run is this far overdue is treated as lost (for example because its task
// was dropped while the namespace was disabled, or after exhausting its retries) and is restarted.
const staleReconcileGraceMs = 5 * 60_000;
const concurrentUpdateMaxAttempts = 5;
const concurrentUpdateBaseDelayMs = 10;
const workerControllerQueueStatsConcurrency = 16;
const workerControllerDeploymentPageSize = 500;

async function mapLimitSettled<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(values.length);
  const failures = new Map<number, unknown>();
  let next = 0;
  const workerCount = Math.min(values.length, concurrency);
  await Promise.all(Array.from({ length: workerCount }, async () => {
    while (true) {
      const index = next++;
      if (index >= values.length) return;
      try {
        results[index] = await operation(values[index]!);
      } catch (error) {
        failures.set(index, error);
      }
    }
  }));
  for (let index = 0; index < values.length; index += 1) {
    if (failures.has(index)) throw failures.get(index);
  }
  return results;
}

interface WorkerControllerQueue {
  taskQueue: string;
  taskQueueType: number;
}

interface WorkerControllerState {
  namespaceId: string;
  namespaceName: string;
  deploymentName: string;
  buildId: string;
  computeConfig: Record<string, unknown>;
  queues: WorkerControllerQueue[];
  lastInvokedAt: Record<string, number>;
  scalerStatus?: Record<string, WorkerScalingStatus>;
  lastTaskArrivalAtByTaskQueueType?: Record<string, number>;
  taskArrivalRevisionByTaskQueueType?: Record<string, number>;
  lastTaskArrivalAtByQueue?: Record<string, number>;
  taskArrivalRevisionByQueue?: Record<string, number>;
  lastObservedTaskArrivalRevision?: number;
  lastCompletedTaskId?: string;
  nextRunAt?: number;
  nextTaskAvailableAt?: number;
  immediateTaskArrivalRevision?: number;
  scheduledTransitionCount?: number;
  taskArrivalRevision?: number;
  /** Scaling group -> reconcile task id whose worker invocation was recorded before calling the provider. */
  invocationIntents?: Record<string, string>;
  terminated?: boolean;
}

type WorkerControllerEvent =
  | { type: 'configure'; computeConfig: Record<string, unknown>; scalerStatus: Record<string, WorkerScalingStatus> }
  | { type: 'task-added'; queue: WorkerControllerQueue; availableAt?: number }
  | {
    type: 'reconciled';
    completedTaskId: string;
    queues: WorkerControllerQueue[];
    lastInvokedAt: Record<string, number>;
    scalerStatus: Record<string, WorkerScalingStatus>;
    observedTaskArrivalRevision: number;
    observedImmediateTaskArrivalRevision?: number;
    nextRunAt: number;
  }
  | { type: 'invocation-intent'; group: string; taskId: string; invokedAt: number }
  | { type: 'invocation-failed'; group: string; taskId: string; previousInvokedAt?: number }
  | { type: 'worker-set-intent'; group: string; scalerStatus: WorkerScalingStatus }
  | { type: 'resume' };

export interface WorkerControllerQueueStatsReader {
  (
    namespaceId: string,
    deploymentName: string,
    buildId: string,
    taskQueue: string,
    taskQueueType: number,
    now: number,
  ): Promise<TaskQueueStatsRecord>;
}

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown> : undefined;
}

function bytesValue(value: unknown): Uint8Array | undefined {
  if (value instanceof Uint8Array) return value;
  if (Buffer.isBuffer(value)) return value;
  return undefined;
}

function payloadData(value: unknown, context: string): WorkerComputeConfig {
  const payload = objectValue(value);
  if (!payload) return {};
  const data = bytesValue(payload.data);
  if (!data || data.byteLength === 0) return {};
  const metadata = objectValue(payload.metadata) ?? {};
  const encoding = bytesValue(metadata.encoding);
  const encodingName = encoding ? Buffer.from(encoding).toString('utf8') : '';
  if (encodingName !== 'json/plain') {
    throw new Error(`${context} must use the json/plain payload encoding`);
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(data).toString('utf8')) as unknown;
  } catch (error) {
    throw new Error(`${context} must contain valid JSON`, { cause: error });
  }
  const result = objectValue(parsed);
  if (!result) throw new Error(`${context} must contain a JSON object`);
  return result;
}

function canonicalValue(value: unknown): unknown {
  if (value instanceof Uint8Array) return { bytes: Buffer.from(value).toString('base64') };
  if (Array.isArray(value)) return value.map(canonicalValue);
  const object = objectValue(value);
  if (!object) return value;
  return Object.fromEntries(Object.keys(object).sort().map(key => [key, canonicalValue(object[key])]));
}

function sameValue(left: unknown, right: unknown): boolean {
  return JSON.stringify(canonicalValue(left)) === JSON.stringify(canonicalValue(right));
}

function instanceBusinessId(deploymentName: string, buildId: string): string {
  const hash = createHash('sha256').update(deploymentName).update('\u0000').update(buildId).digest('hex');
  return `worker-controller-${hash}`;
}

function instanceKey(namespaceId: string, businessId: string, archetypeId: number, runId: string): ChasmExecutionKey {
  return { namespaceId, businessId, archetypeId, runId };
}

function computeGroups(config: Record<string, unknown>): Record<string, Record<string, unknown>> {
  const computeConfig = objectValue(config);
  const groups = objectValue(computeConfig?.scalingGroups) ?? {};
  return Object.fromEntries(Object.entries(groups).map(([name, group]) => {
    const value = objectValue(group);
    if (!value) throw new Error(`Worker compute scaling group ${name} must be an object`);
    return [name, value];
  }));
}

function computeScaler(group: Record<string, unknown>): { type: string; details: WorkerComputeConfig } {
  const scaler = objectValue(group.scaler);
  const type = typeof scaler?.type === 'string' && scaler.type ? scaler.type : 'no-sync';
  return { type, details: payloadData(scaler?.details, `scaling group scaler ${type} details`) };
}

function computeProvider(group: Record<string, unknown>): { type: string; details: WorkerComputeConfig } {
  const provider = objectValue(group.provider);
  const type = typeof provider?.type === 'string' ? provider.type : '';
  return { type, details: payloadData(provider?.details, `compute provider ${type || '<unset>'} details`) };
}

function taskQueueTypes(group: Record<string, unknown>): number[] {
  const values = group.taskQueueTypes;
  if (values === undefined) return [];
  if (!Array.isArray(values) || values.some(value => !Number.isSafeInteger(value))) {
    throw new Error('Worker compute taskQueueTypes must be an array of integer task queue types');
  }
  return values as number[];
}

function queueKey(queue: WorkerControllerQueue): string {
  return `${queue.taskQueue}\u0000${queue.taskQueueType}`;
}

function compactTaskQueueValuesByType(
  queues: readonly WorkerControllerQueue[],
  byType: Record<string, number> | undefined,
  byQueue: Record<string, number> | undefined,
): Record<string, number> {
  const compacted: Record<string, number> = {};
  for (const [key, value] of Object.entries(byType ?? {})) {
    const type = Number(key);
    if (Number.isSafeInteger(type) && String(type) === key) compacted[key] = value;
  }
  if (byQueue) {
    for (const queue of queues) {
      const value = byQueue[queueKey(queue)];
      if (value === undefined) continue;
      const key = String(queue.taskQueueType);
      compacted[key] = Math.max(compacted[key] ?? 0, value);
    }
  }
  return compacted;
}

function taskQueueArrivalAt(state: WorkerControllerState | undefined, queue: WorkerControllerQueue): number {
  return Math.max(
    state?.lastTaskArrivalAtByTaskQueueType?.[String(queue.taskQueueType)] ?? 0,
    state?.lastTaskArrivalAtByQueue?.[queueKey(queue)] ?? 0,
  );
}

function taskQueueArrivalRevision(state: WorkerControllerState | undefined, queue: WorkerControllerQueue): number {
  return Math.max(
    state?.taskArrivalRevisionByTaskQueueType?.[String(queue.taskQueueType)] ?? 0,
    state?.taskArrivalRevisionByQueue?.[queueKey(queue)] ?? 0,
  );
}

function uniqueQueues(queues: readonly WorkerControllerQueue[]): WorkerControllerQueue[] {
  const byKey = new Map<string, WorkerControllerQueue>();
  for (const queue of queues) {
    if (!queue.taskQueue.trim() || !Number.isSafeInteger(queue.taskQueueType)) continue;
    byKey.set(queueKey(queue), queue);
  }
  return [...byKey.values()].sort((left, right) => compareStringsOrdinal(left.taskQueue, right.taskQueue) ||
    left.taskQueueType - right.taskQueueType);
}

function taskQueueTypeValues(): number[] {
  const types = temporal.api.enums.v1.TaskQueueType;
  return [types.TASK_QUEUE_TYPE_WORKFLOW, types.TASK_QUEUE_TYPE_ACTIVITY, types.TASK_QUEUE_TYPE_NEXUS];
}

function reconcileIdempotencyKey(key: ChasmExecutionKey, taskId: string, group: string): string {
  return createHash('sha256').update(key.businessId).update('\u0000').update(key.runId).update('\u0000')
    .update(taskId).update('\u0000').update(group).digest('hex');
}

function reconcileIsStale(state: WorkerControllerState, now: number): boolean {
  return state.nextRunAt === undefined || state.nextRunAt + staleReconcileGraceMs < now;
}

function mergedStats(stats: TaskQueueStatsRecord[]): TaskQueueStatsRecord {
  return stats.reduce((total, value) => ({
    approximateBacklogCount: total.approximateBacklogCount + value.approximateBacklogCount,
    approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, value.approximateBacklogAgeMs),
    tasksAddRate: total.tasksAddRate + value.tasksAddRate,
    tasksDispatchRate: total.tasksDispatchRate + value.tasksDispatchRate,
  }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
}

export class WorkerControllerService {
  private readonly componentArchetypeId: number;
  private readonly scalingAlgorithms: WorkerScalingAlgorithmRegistry;
  private readonly historyClients = new Map<string, TemporalHistoryClient>();
  private readonly activeHistoryClientCalls = new Map<TemporalHistoryClient, number>();

  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly engine: ChasmEngine,
    registry: ChasmRegistry,
    private readonly providers: WorkerComputeProviderRegistry,
    private readonly configProvider: WorkflowTaskCompletionPaginationConfigProvider,
    private readonly queueStats: WorkerControllerQueueStatsReader,
    private readonly clusterName: string,
    private readonly regionId = process.env.TEMPORAL_REGION_ID ?? '',
    scalingAlgorithms = new WorkerScalingAlgorithmRegistry(),
    private readonly historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
  ) {
    validateHistoryShardCount(historyShardCount);
    if (!scalingAlgorithms.get('no-sync')) scalingAlgorithms.register(new NoSyncWorkerScalingAlgorithm());
    this.scalingAlgorithms = scalingAlgorithms;
    registry.registerLibrary({
      name: workerControllerLibrary,
      components: [{
        name: workerControllerComponent,
        initialize: (input, context) => {
          const state = input as WorkerControllerState;
          return {
            state: {
              ...state,
              nextRunAt: context.now,
              scheduledTransitionCount: context.transitionCount,
              taskArrivalRevision: 0,
            },
            tasks: [{ type: workerControllerReconcileTask, scheduledTime: context.now }],
          };
        },
        transition: (state, event, context) => this.transition(state as WorkerControllerState,
          event as WorkerControllerEvent, context),
        terminate: state => ({ state: { ...(state as WorkerControllerState), terminated: true } }),
        refreshTasks: (state, context) => {
          const current = state as WorkerControllerState;
          return {
            state: { ...current, scheduledTransitionCount: context.transitionCount },
            ...(!current.terminated && current.nextRunAt !== undefined
              ? { tasks: [{ type: workerControllerReconcileTask, scheduledTime: current.nextRunAt }] } : {}),
          };
        },
      }],
      tasks: [{
        name: workerControllerReconcileTask,
        kind: 'side-effect',
        validate: context => {
          const state = context.state as WorkerControllerState;
          // Deliberately no namespace-enabled check here: a task rejected by validate is dropped and would end
          // the reconcile chain for good. reconcileTask itself scales down and deletes disabled instances.
          return !state.terminated && state.lastCompletedTaskId !== context.task.id &&
            context.task.transitionCount === (state.scheduledTransitionCount ?? context.task.transitionCount);
        },
        executeSideEffect: context => this.reconcileTask(context as ChasmTaskContext<WorkerControllerState>),
      }],
    });
    const registeredComponent = registry.componentByName(fullyQualifiedName(workerControllerLibrary, workerControllerComponent));
    if (!registeredComponent) throw new Error('Worker controller CHASM component was not registered');
    this.componentArchetypeId = registeredComponent.archetypeId;
  }

  async validateComputeConfig(
    config: Record<string, unknown>,
    context: Omit<WorkerControllerRequestContext, 'scalingGroup'>,
  ): Promise<void> {
    const groups = computeGroups(config);
    if (Object.keys(groups).length > 0) {
      const currentVersion = await this.store.getWorkerDeploymentVersion(
        context.namespaceId, context.deploymentName, context.buildId,
      );
      const currentInfo = currentVersion
        ? temporal.api.deployment.v1.WorkerDeploymentVersionInfo.decode(currentVersion.infoData)
        : undefined;
      const currentGroups = objectValue(currentInfo?.computeConfig)
        ? computeGroups(objectValue(currentInfo?.computeConfig) as Record<string, unknown>)
        : {};
      const existingConfiguredVersionCount = await this.configuredVersionCount(context.namespaceId);
      const resultingCount = existingConfiguredVersionCount - (Object.keys(currentGroups).length > 0 ? 1 : 0);
      const maximumInstances = this.configProvider.workerControllerMaxInstancesForNamespace(context.namespaceName);
      if (resultingCount >= maximumInstances) {
        throw new Error(`Worker Controller Instance limit of ${maximumInstances} is reached for namespace ${context.namespaceName}`);
      }
    }
    const taskTypes = new Set<number>();
    let catchAllGroup: string | undefined;
    const enabledProviders = this.configProvider.workerControllerEnabledComputeProvidersForNamespace(context.namespaceName);
    const enabledAlgorithms = this.configProvider.workerControllerEnabledScalingAlgorithms();
    for (const [name, group] of Object.entries(groups)) {
      const types = taskQueueTypes(group);
      if (types.length === 0) {
        if (catchAllGroup) throw new Error(`Worker compute scaling groups ${catchAllGroup} and ${name} both match all task queue types`);
        catchAllGroup = name;
      }
      for (const type of types) {
        if (!taskQueueTypeValues().includes(type)) throw new Error(`Worker compute scaling group ${name} contains an unsupported task queue type`);
        if (taskTypes.has(type)) throw new Error(`Worker compute scaling group ${name} overlaps another group's task queue types`);
        taskTypes.add(type);
      }

      const providerSpec = computeProvider(group);
      if (providerSpec.type) {
        if (!enabledProviders.includes(providerSpec.type)) {
          throw new Error(`Worker compute provider ${providerSpec.type} is disabled for namespace ${context.namespaceName}`);
        }
        const provider = this.providers.get(providerSpec.type);
        if (!provider) throw new Error(`Worker compute provider ${providerSpec.type} is not registered`);
        if (provider.launchStrategy === 'invocation' && !provider.invokeWorker) {
          throw new Error(`Worker compute provider ${providerSpec.type} does not support invocation`);
        }
        if (provider.launchStrategy === 'worker-set' && (!provider.getWorkerSetSize || !provider.updateWorkerSetSize)) {
          throw new Error(`Worker compute provider ${providerSpec.type} does not support worker-set scaling`);
        }
        await provider.validateConfig(providerSpec.details, { ...context, scalingGroup: name });
      }
      const scalerSpec = computeScaler(group);
      if (!enabledAlgorithms.includes(scalerSpec.type)) {
        throw new Error(`Worker scaling algorithm ${scalerSpec.type} is disabled`);
      }
      const scaler = this.scalingAlgorithms.get(scalerSpec.type);
      if (!scaler) throw new Error(`Worker scaling algorithm ${scalerSpec.type} is not registered`);
      if (providerSpec.type) {
        const provider = this.providers.get(providerSpec.type)!;
        if (provider.launchStrategy !== scaler.launchStrategy) {
          throw new Error(`Worker compute provider ${providerSpec.type} and scaler ${scalerSpec.type} use incompatible launch strategies`);
        }
        if (scaler.launchStrategy === 'invocation' && !scaler.shouldInvoke) {
          throw new Error(`Worker scaling algorithm ${scalerSpec.type} does not support invocation decisions`);
        }
        if (scaler.launchStrategy === 'worker-set' && !scaler.reconcileWorkerSet) {
          throw new Error(`Worker scaling algorithm ${scalerSpec.type} does not support worker-set decisions`);
        }
      }
      scaler.validateConfig(scalerSpec.details);
    }
  }

  private async configuredVersionCount(namespaceId: string): Promise<number> {
    let count = 0;
    for await (const deployment of this.listWorkerDeployments(namespaceId)) {
      const versions = await this.store.listWorkerDeploymentVersions(namespaceId, deployment.name);
      for (const version of versions) {
        const info = temporal.api.deployment.v1.WorkerDeploymentVersionInfo.decode(version.infoData);
        const computeConfig = objectValue(info.computeConfig);
        if (computeConfig && Object.keys(computeGroups(computeConfig)).length > 0) count++;
      }
    }
    return count;
  }

  private async *listWorkerDeployments(namespaceId: string): AsyncGenerator<WorkerDeploymentRecord> {
    const deploymentCount = await this.store.countWorkerDeployments(namespaceId);
    let listed = 0;
    let cursor: WorkerDeploymentListCursor | undefined;
    while (listed < deploymentCount) {
      const pageSize = Math.min(workerControllerDeploymentPageSize, deploymentCount - listed);
      const page = await this.store.listWorkerDeploymentsPage(namespaceId, pageSize, cursor);
      yield* page.records;
      listed += page.records.length;
      if (!page.hasMore) break;
      if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
      cursor = page.nextCursor;
    }
  }

  async processOnce(now = Date.now()): Promise<number> {
    if (!await this.store.hasOwnedHistoryShards()) return 0;
    let processed = 0;
    for (const namespace of await this.store.listNamespaces()) {
      if (!this.namespaceCanRun(namespace)) continue;
      const enabled = this.configProvider.workerControllerEnabledForNamespace(namespace.name);
      const desired = new Set<string>();
      if (enabled) {
        const maximumInstances = this.configProvider.workerControllerMaxInstancesForNamespace(namespace.name);
        const configuredVersions: Array<{ version: WorkerDeploymentVersionRecord; computeConfig: Record<string, unknown> }> = [];
        for await (const deployment of this.listWorkerDeployments(namespace.id)) {
          const versions = await this.store.listWorkerDeploymentVersions(namespace.id, deployment.name);
          for (const version of versions) {
            const info = temporal.api.deployment.v1.WorkerDeploymentVersionInfo.decode(version.infoData);
            const computeConfig = objectValue(info.computeConfig) as Record<string, unknown> | undefined;
            if (!computeConfig || Object.keys(computeGroups(computeConfig)).length === 0) continue;
            configuredVersions.push({ version, computeConfig });
          }
        }
        configuredVersions.sort((left, right) =>
          compareStringsOrdinal(left.version.deploymentName, right.version.deploymentName) ||
          compareStringsOrdinal(left.version.buildId, right.version.buildId));
        for (const { version, computeConfig } of configuredVersions.slice(0, maximumInstances)) {
          const businessId = instanceBusinessId(version.deploymentName, version.buildId);
          desired.add(businessId);
          const shardId = workflowHistoryShardId(namespace.id, businessId, this.historyShardCount);
          if (!await this.store.ownsHistoryShard(shardId)) continue;
          try {
            await this.ensureInstance(namespace, version, computeConfig, businessId, now);
            processed++;
          } catch (error) {
            console.error(`Worker controller setup failed for ${namespace.name}/${version.deploymentName}/${version.buildId}`, error);
          }
        }
      }

      const currentExecutions = await this.store.listActiveChasmExecutions(namespace.id, this.componentArchetypeId);
      for (const execution of currentExecutions) {
        if (!await this.store.ownsHistoryShard(execution.historyShardId)) continue;
        if (enabled && desired.has(execution.businessId) &&
          (execution.state === 'running' || execution.state === 'paused')) continue;
        if (execution.state === 'completed' || execution.state === 'failed') continue;
        const key = instanceKey(execution.namespaceId, execution.businessId, execution.archetypeId, execution.runId);
        try {
          const state = await this.engine.readComponent<WorkerControllerState>(key);
          await this.deactivateWorkerSets(state);
          await this.engine.deleteExecution({
            key: execution,
            request: { identity: 'worker-controller', reason: 'Worker compute configuration is no longer active' },
            now,
          });
        } catch (error) {
          console.error(`Worker controller scale-down failed for ${namespace.name}/${execution.businessId}`, error);
        }
      }
    }
    return processed;
  }

  async signalTaskAdded(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    availableAt?: number,
    now = Date.now(),
  ): Promise<number> {
    if (!taskQueue.trim() || !Number.isSafeInteger(taskQueueType) ||
      !await this.store.hasOwnedHistoryShards()) return 0;
    let signaled = 0;
    const pollers = await this.store.listWorkerDeploymentPollersByQueue(namespaceId, taskQueue, taskQueueType);
    const versions = new Map<string, { deploymentName: string; buildId: string }>();
    for (const poller of pollers) {
      versions.set(`${poller.deploymentName}\u0000${poller.buildId}`, {
        deploymentName: poller.deploymentName,
        buildId: poller.buildId,
      });
    }
    for (const version of versions.values()) {
      const businessId = instanceBusinessId(version.deploymentName, version.buildId);
      const execution = await this.store.getCurrentChasmExecution(namespaceId, businessId, this.componentArchetypeId);
      if (!execution || (execution.state !== 'running' && execution.state !== 'paused')) continue;
      const key = instanceKey(execution.namespaceId, execution.businessId, execution.archetypeId, execution.runId);
      const controller = await this.engine.readComponent<WorkerControllerState>(key);
      if (controller.terminated || controller.deploymentName !== version.deploymentName ||
        controller.buildId !== version.buildId || !this.groupHandlesTaskQueueType(controller, taskQueueType) ||
        !this.configProvider.workerControllerEnabledForNamespace(controller.namespaceName)) continue;
      const request = {
        namespaceId,
        businessId,
        taskQueue,
        taskQueueType,
        ...(availableAt === undefined ? {} : { availableAt }),
      };
      if (await this.store.ownsHistoryShard(execution.historyShardId)) {
        if (await this.signalTaskAddedForInstance(namespaceId, businessId, taskQueue, taskQueueType, availableAt, now)) {
          signaled++;
        }
        continue;
      }
      const ownerAddress = await this.store.getHistoryShardOwnerAddress(execution.historyShardId);
      if (!ownerAddress) throw new Error(`Worker controller shard ${execution.historyShardId} has no active owner`);
      const clientLease = acquireAddressedGrpcClient(
        this.historyClients,
        this.activeHistoryClientCalls,
        ownerAddress,
        () => new TemporalHistoryClient(ownerAddress),
      );
      try {
        await clientLease.client.signalWorkerControllerTaskAdded(request);
      } finally {
        clientLease.release();
      }
      signaled++;
    }
    return signaled;
  }

  async signalTaskAddedForInstance(
    namespaceId: string,
    businessId: string,
    taskQueue: string,
    taskQueueType: number,
    availableAt?: number,
    now = Date.now(),
  ): Promise<boolean> {
    if (!taskQueue.trim() || !Number.isSafeInteger(taskQueueType)) return false;
    // Task-added signals race with the instance's own reconcile updates. Losing one would leave a new
    // backlog unnoticed until the next poll interval, so conflicts are retried with jittered backoff.
    for (let attempt = 1; ; attempt += 1) {
      const current = await this.store.getCurrentChasmExecution(namespaceId, businessId, this.componentArchetypeId);
      if (!current || (current.state !== 'running' && current.state !== 'paused')) return false;
      const key = instanceKey(namespaceId, businessId, this.componentArchetypeId, current.runId);
      const controller = await this.engine.readComponent<WorkerControllerState>(key);
      const queue = { taskQueue, taskQueueType };
      if (controller.terminated ||
        !this.configProvider.workerControllerEnabledForNamespace(controller.namespaceName) ||
        !this.groupHandlesTaskQueueType(controller, taskQueueType) ||
        !await this.controllerKnowsQueue(controller, queue)) return false;
      try {
        await this.engine.updateComponent({
          key,
          event: { type: 'task-added', queue, ...(availableAt === undefined ? {} : { availableAt }) },
          now,
        });
        return true;
      } catch (error) {
        if (!(error instanceof ChasmConcurrentUpdateError) || attempt >= concurrentUpdateMaxAttempts) throw error;
        await this.concurrentUpdateBackoff(attempt);
      }
    }
  }

  private async concurrentUpdateBackoff(attempt: number): Promise<void> {
    const ceiling = concurrentUpdateBaseDelayMs * 2 ** (attempt - 1);
    await new Promise(resolve => setTimeout(resolve, ceiling / 2 + Math.random() * ceiling / 2));
  }

  /** Applies an instance event, retrying when it races with another update of the same instance. */
  private async updateInstance(key: ChasmExecutionKey, event: WorkerControllerEvent, now: number): Promise<void> {
    for (let attempt = 1; ; attempt += 1) {
      try {
        await this.engine.updateComponent({ key, event, now });
        return;
      } catch (error) {
        if (!(error instanceof ChasmConcurrentUpdateError) || attempt >= concurrentUpdateMaxAttempts) throw error;
        await this.concurrentUpdateBackoff(attempt);
      }
    }
  }

  async close(): Promise<void> {
    closeAddressedGrpcClients(this.historyClients, this.activeHistoryClientCalls);
    await Promise.allSettled(this.providers.values().map(provider => provider.close?.()));
  }

  private async controllerKnowsQueue(
    controller: WorkerControllerState,
    queue: WorkerControllerQueue,
  ): Promise<boolean> {
    if (controller.queues.some(candidate => queueKey(candidate) === queueKey(queue))) return true;
    const pollers = await this.store.listWorkerDeploymentPollers(
      controller.namespaceId, controller.deploymentName, controller.buildId,
    );
    return pollers.some(poller => poller.taskQueue === queue.taskQueue &&
      poller.taskQueueType === queue.taskQueueType);
  }

  private namespaceCanRun(namespace: NamespaceRecord): boolean {
    return namespace.state < 3 && (!namespace.isGlobalNamespace ||
      namespace.replicationConfig.activeClusterName === this.clusterName);
  }

  private async ensureInstance(
    namespace: NamespaceRecord,
    version: WorkerDeploymentVersionRecord,
    computeConfig: Record<string, unknown>,
    businessId: string,
    now: number,
  ): Promise<void> {
    let current = await this.store.getCurrentChasmExecution(namespace.id, businessId, this.componentArchetypeId);
    if (!current || current.state === 'completed' || current.state === 'failed') {
      try {
        await this.validateComputeConfig(computeConfig, {
          namespaceId: namespace.id,
          namespaceName: namespace.name,
          deploymentName: version.deploymentName,
          buildId: version.buildId,
        });
        const scalerStatus = await this.initialWorkerSetStatus(computeConfig, {
          namespaceId: namespace.id,
          namespaceName: namespace.name,
          deploymentName: version.deploymentName,
          buildId: version.buildId,
        });
        await this.engine.startExecution<WorkerControllerState>({
          namespaceId: namespace.id,
          businessId,
          archetype: this.componentArchetypeId,
          input: {
            namespaceId: namespace.id,
            namespaceName: namespace.name,
            deploymentName: version.deploymentName,
            buildId: version.buildId,
            computeConfig,
            queues: [],
            lastInvokedAt: {},
            scalerStatus,
            lastTaskArrivalAtByTaskQueueType: {},
            taskArrivalRevisionByTaskQueueType: {},
            lastObservedTaskArrivalRevision: 0,
          },
          now,
        });
      } catch (error) {
        current = await this.store.getCurrentChasmExecution(namespace.id, businessId, this.componentArchetypeId);
        if (!current || (current.state !== 'running' && current.state !== 'paused')) throw error;
      }
      return;
    }

    const key = instanceKey(namespace.id, businessId, this.componentArchetypeId, current.runId);
    const state = await this.engine.readComponent<WorkerControllerState>(key);
    if (!sameValue(state.computeConfig, computeConfig)) {
      await this.validateComputeConfig(computeConfig, {
        namespaceId: namespace.id,
        namespaceName: namespace.name,
        deploymentName: version.deploymentName,
        buildId: version.buildId,
      });
      await this.deactivateWorkerSets(state, computeConfig);
      const scalerStatus = await this.initialWorkerSetStatus(computeConfig, {
        namespaceId: namespace.id,
        namespaceName: namespace.name,
        deploymentName: version.deploymentName,
        buildId: version.buildId,
      }, state);
      await this.engine.updateComponent({ key, event: { type: 'configure', computeConfig, scalerStatus }, now });
      return;
    }
    if (current.state === 'running' && !state.terminated && reconcileIsStale(state, now)) {
      console.warn(`Worker controller ${namespace.name}/${version.deploymentName}/${version.buildId} had no live reconcile; restarting it`);
      await this.updateInstance(key, { type: 'resume' }, now);
    }
  }

  private async initialWorkerSetStatus(
    config: Record<string, unknown>,
    context: Omit<WorkerControllerRequestContext, 'scalingGroup'>,
    priorState?: WorkerControllerState,
  ): Promise<Record<string, WorkerScalingStatus>> {
    const status: Record<string, WorkerScalingStatus> = {};
    const groups = computeGroups(config);
    const explicitTypes = new Set(Object.values(groups).flatMap(taskQueueTypes));
    for (const [name, group] of Object.entries(groups)) {
      const providerSpec = computeProvider(group);
      if (!providerSpec.type) continue;
      const provider = this.providers.get(providerSpec.type);
      if (!provider || provider.launchStrategy !== 'worker-set' || !provider.getWorkerSetSize) continue;
      const currentWorkerCount = await provider.getWorkerSetSize(providerSpec.details, { ...context, scalingGroup: name });
      if (!Number.isSafeInteger(currentWorkerCount) || currentWorkerCount < 0) {
        throw new Error(`Worker compute provider ${provider.type} returned an invalid worker set size`);
      }
      const allowedTypes = taskQueueTypes(group).length > 0
        ? new Set(taskQueueTypes(group))
        : new Set(taskQueueTypeValues().filter(type => !explicitTypes.has(type)));
      const queues = priorState?.queues.filter(queue => allowedTypes.has(queue.taskQueueType)) ?? [];
      const lastTaskArrivalAt = queues.reduce((latest, queue) =>
        Math.max(latest, taskQueueArrivalAt(priorState, queue)), 0);
      const lastTaskArrivalRevision = queues.reduce((latest, queue) =>
        Math.max(latest, taskQueueArrivalRevision(priorState, queue)), 0);
      status[name] = {
        worker_count: currentWorkerCount,
        ...(lastTaskArrivalAt > 0 ? { last_task_arrival_time_ms: lastTaskArrivalAt } : {}),
        ...(lastTaskArrivalRevision > 0 ? { last_task_arrival_revision: lastTaskArrivalRevision } : {}),
      };
    }
    return status;
  }

  private async deactivateWorkerSets(
    state: WorkerControllerState,
    replacement?: Record<string, unknown>,
  ): Promise<void> {
    const replacementGroups = replacement ? computeGroups(replacement) : {};
    for (const [name, group] of Object.entries(computeGroups(state.computeConfig))) {
      const providerSpec = computeProvider(group);
      if (!providerSpec.type) continue;
      const replacementProvider = replacementGroups[name] ? computeProvider(replacementGroups[name]!) : undefined;
      if (replacementProvider?.type === providerSpec.type && sameValue(replacementProvider.details, providerSpec.details)) continue;
      const provider = this.providers.get(providerSpec.type);
      if (!provider || provider.launchStrategy !== 'worker-set') continue;
      if (!provider.getWorkerSetSize || !provider.updateWorkerSetSize) {
        throw new Error(`Worker compute provider ${provider.type} does not support worker-set scale-down`);
      }
      const requestContext: WorkerControllerRequestContext = {
        namespaceId: state.namespaceId,
        namespaceName: state.namespaceName,
        deploymentName: state.deploymentName,
        buildId: state.buildId,
        scalingGroup: name,
      };
      const currentCount = await provider.getWorkerSetSize(providerSpec.details, requestContext);
      if (currentCount > 0) await provider.updateWorkerSetSize(providerSpec.details, requestContext, 0);
    }
  }

  private groupHandlesTaskQueueType(state: WorkerControllerState, taskQueueType: number): boolean {
    const groups = computeGroups(state.computeConfig);
    const explicitTypes = new Set(Object.values(groups).flatMap(taskQueueTypes));
    const enabledProviders = this.configProvider.workerControllerEnabledComputeProvidersForNamespace(state.namespaceName);
    const enabledAlgorithms = this.configProvider.workerControllerEnabledScalingAlgorithms();
    for (const group of Object.values(groups)) {
      const providerType = computeProvider(group).type;
      const scalerType = computeScaler(group).type;
      if (!providerType || !enabledProviders.includes(providerType) || !enabledAlgorithms.includes(scalerType)) continue;
      const regionIds = Array.isArray(group.regionIds) ? group.regionIds.map(String) : [];
      if (regionIds.length > 0 && (!this.regionId || !regionIds.includes(this.regionId))) continue;
      const types = taskQueueTypes(group);
      if (types.includes(taskQueueType) || (types.length === 0 && !explicitTypes.has(taskQueueType))) return true;
    }
    return false;
  }

  private transition(state: WorkerControllerState, event: WorkerControllerEvent, context: { now: number; transitionCount: number }) {
    if (event.type === 'configure') {
      return {
        state: {
          ...state,
          computeConfig: event.computeConfig,
          lastInvokedAt: {},
          scalerStatus: event.scalerStatus,
          lastObservedTaskArrivalRevision: state.taskArrivalRevision ?? 0,
          nextRunAt: context.now,
          scheduledTransitionCount: context.transitionCount,
        },
        tasks: [{ type: workerControllerReconcileTask, scheduledTime: context.now }],
      };
    }
    if (event.type === 'task-added') {
      const nextArrivalRevision = (state.taskArrivalRevision ?? 0) + 1;
      const lastTaskArrivalAtByTaskQueueType = compactTaskQueueValuesByType(
        state.queues,
        state.lastTaskArrivalAtByTaskQueueType,
        state.lastTaskArrivalAtByQueue,
      );
      const taskArrivalRevisionByTaskQueueType = compactTaskQueueValuesByType(
        state.queues,
        state.taskArrivalRevisionByTaskQueueType,
        state.taskArrivalRevisionByQueue,
      );
      const taskQueueTypeKey = String(event.queue.taskQueueType);
      lastTaskArrivalAtByTaskQueueType[taskQueueTypeKey] = Math.max(
        lastTaskArrivalAtByTaskQueueType[taskQueueTypeKey] ?? 0,
        context.now,
      );
      taskArrivalRevisionByTaskQueueType[taskQueueTypeKey] = nextArrivalRevision;
      const nextArrivalState: WorkerControllerState = {
        ...state,
        queues: uniqueQueues([...state.queues, event.queue]),
        taskArrivalRevision: nextArrivalRevision,
        lastTaskArrivalAtByTaskQueueType,
        taskArrivalRevisionByTaskQueueType,
      };
      delete nextArrivalState.lastTaskArrivalAtByQueue;
      delete nextArrivalState.taskArrivalRevisionByQueue;
      const requestedRunAt = Math.max(context.now, event.availableAt ?? context.now);
      nextArrivalState.immediateTaskArrivalRevision = requestedRunAt <= context.now
        ? (state.immediateTaskArrivalRevision ?? 0) + 1
        : state.immediateTaskArrivalRevision ?? 0;
      const existingAvailableAt = state.nextTaskAvailableAt !== undefined && state.nextTaskAvailableAt > context.now
        ? state.nextTaskAvailableAt : undefined;
      const nextTaskAvailableAt = requestedRunAt > context.now
        ? Math.min(existingAvailableAt ?? requestedRunAt, requestedRunAt)
        : existingAvailableAt;
      // An overdue nextRunAt means the reconcile chain was lost; schedule a fresh run instead of waiting on it.
      const hasEarlierScheduledTask = state.nextRunAt !== undefined && state.nextRunAt <= requestedRunAt &&
        !reconcileIsStale(state, context.now);
      if (hasEarlierScheduledTask) {
        return {
          state: {
            ...nextArrivalState,
            ...(nextTaskAvailableAt === undefined ? { nextTaskAvailableAt: undefined } : { nextTaskAvailableAt }),
          },
        };
      }
      return {
        state: {
          ...nextArrivalState,
          nextTaskAvailableAt,
          nextRunAt: requestedRunAt,
          scheduledTransitionCount: context.transitionCount,
        },
        tasks: [{ type: workerControllerReconcileTask, scheduledTime: requestedRunAt }],
      };
    }
    if (event.type === 'reconciled') {
      const hasUnobservedTaskArrival = (state.taskArrivalRevision ?? 0) > event.observedTaskArrivalRevision;
      const hasUnobservedImmediateTaskArrival = (state.immediateTaskArrivalRevision ?? 0) >
        (event.observedImmediateTaskArrivalRevision ?? 0);
      const nextTaskAvailableAt = state.nextTaskAvailableAt !== undefined && state.nextTaskAvailableAt > context.now
        ? state.nextTaskAvailableAt : undefined;
      const taskArrivalRunAt = hasUnobservedImmediateTaskArrival ? context.now : nextTaskAvailableAt ?? context.now;
      const nextRunAt = Math.min(event.nextRunAt, hasUnobservedTaskArrival ? taskArrivalRunAt :
        (nextTaskAvailableAt ?? event.nextRunAt));
      return {
        state: {
          ...state,
          queues: uniqueQueues([...state.queues, ...event.queues]),
          lastInvokedAt: event.lastInvokedAt,
          scalerStatus: event.scalerStatus,
          invocationIntents: {},
          lastObservedTaskArrivalRevision: event.observedTaskArrivalRevision,
          lastCompletedTaskId: event.completedTaskId,
          nextRunAt,
          ...(nextTaskAvailableAt === undefined ? { nextTaskAvailableAt: undefined } : { nextTaskAvailableAt }),
          scheduledTransitionCount: context.transitionCount,
        },
        tasks: state.terminated ? [] : [{ type: workerControllerReconcileTask, scheduledTime: nextRunAt }],
      };
    }
    if (event.type === 'invocation-intent') {
      return {
        state: {
          ...state,
          lastInvokedAt: { ...state.lastInvokedAt, [event.group]: event.invokedAt },
          invocationIntents: { ...state.invocationIntents, [event.group]: event.taskId },
        },
      };
    }
    if (event.type === 'invocation-failed') {
      if (state.invocationIntents?.[event.group] !== event.taskId) return { state };
      const invocationIntents = { ...state.invocationIntents };
      delete invocationIntents[event.group];
      const lastInvokedAt = { ...state.lastInvokedAt };
      if (event.previousInvokedAt === undefined) delete lastInvokedAt[event.group];
      else lastInvokedAt[event.group] = event.previousInvokedAt;
      return { state: { ...state, lastInvokedAt, invocationIntents } };
    }
    if (event.type === 'worker-set-intent') {
      return { state: { ...state, scalerStatus: { ...state.scalerStatus, [event.group]: event.scalerStatus } } };
    }
    if (event.type === 'resume') {
      if (state.terminated) return { state };
      return {
        state: { ...state, nextRunAt: context.now, scheduledTransitionCount: context.transitionCount },
        tasks: [{ type: workerControllerReconcileTask, scheduledTime: context.now }],
      };
    }
    throw new Error(`Worker controller event ${String((event as { type?: unknown }).type)} is invalid`);
  }

  private async reconcileTask(context: ChasmTaskContext<WorkerControllerState>): Promise<void> {
    const state = context.state;
    if (state.terminated || state.lastCompletedTaskId === context.task.id) return;
    const namespace = await this.store.getNamespaceById(state.namespaceId);
    if (!namespace || !this.namespaceCanRun(namespace) ||
      !this.configProvider.workerControllerEnabledForNamespace(state.namespaceName)) {
      await this.deactivateWorkerSets(state);
      await this.engine.deleteExecution({ key: context.key, request: { reason: 'Worker controller is disabled' }, now: context.now });
      return;
    }

    const activePollers = await this.store.listWorkerDeploymentPollers(
      state.namespaceId, state.deploymentName, state.buildId,
    );
    const queues = uniqueQueues([
      ...state.queues,
      ...activePollers.map(poller => ({ taskQueue: poller.taskQueue, taskQueueType: poller.taskQueueType })),
    ]);
    const groups = computeGroups(state.computeConfig);
    const explicitTypes = new Set(Object.values(groups).flatMap(taskQueueTypes));
    const enabledProviders = this.configProvider.workerControllerEnabledComputeProvidersForNamespace(state.namespaceName);
    const enabledAlgorithms = this.configProvider.workerControllerEnabledScalingAlgorithms();
    const lastInvokedAt = { ...state.lastInvokedAt };
    const scalerStatus = { ...state.scalerStatus };
    let nextPollIntervalMs = defaultWorkerControllerPollIntervalMs;
    let scalerStatusInitialized = false;
    for (const [name, group] of Object.entries(groups)) {
      const providerSpec = computeProvider(group);
      if (!providerSpec.type) continue;
      if (!enabledProviders.includes(providerSpec.type)) continue;
      const provider = this.providers.get(providerSpec.type);
      if (!provider) throw new Error(`Worker compute provider ${providerSpec.type} is not registered`);
      const scalerSpec = computeScaler(group);
      if (!enabledAlgorithms.includes(scalerSpec.type)) continue;
      const scaler = this.scalingAlgorithms.get(scalerSpec.type);
      if (!scaler) throw new Error(`Worker scaling algorithm ${scalerSpec.type} is not registered`);
      scaler.validateConfig(scalerSpec.details);
      nextPollIntervalMs = Math.min(nextPollIntervalMs, scaler.pollIntervalMs(scalerSpec.details));
      const regionIds = Array.isArray(group.regionIds) ? group.regionIds.map(String) : [];
      if (regionIds.length && (!this.regionId || !regionIds.includes(this.regionId))) continue;

      const allowedTypes = taskQueueTypes(group).length > 0
        ? new Set(taskQueueTypes(group))
        : new Set(taskQueueTypeValues().filter(type => !explicitTypes.has(type)));
      const selectedQueues = queues.filter(queue => allowedTypes.has(queue.taskQueueType));
      if (selectedQueues.length === 0 && provider.launchStrategy !== 'worker-set') continue;
      const stats = selectedQueues.length > 0
        ? mergedStats(await mapLimitSettled(selectedQueues, workerControllerQueueStatsConcurrency, queue => this.queueStats(
          state.namespaceId,
          state.deploymentName,
          state.buildId,
          queue.taskQueue,
          queue.taskQueueType,
          context.now,
        )))
        : mergedStats([]);
      const decisionContext: WorkerScalingDecisionContext = {
        backlogCount: stats.approximateBacklogCount,
        backlogAgeMs: stats.approximateBacklogAgeMs,
        tasksAddRate: stats.tasksAddRate,
        tasksDispatchRate: stats.tasksDispatchRate,
        ...(lastInvokedAt[name] === undefined ? {} : { lastInvokedAt: lastInvokedAt[name] }),
        now: context.now,
      };
      const requestContext: WorkerControllerRequestContext = {
        namespaceId: state.namespaceId,
        namespaceName: state.namespaceName,
        deploymentName: state.deploymentName,
        buildId: state.buildId,
        scalingGroup: name,
        idempotencyKey: reconcileIdempotencyKey(context.key, context.task.id, name),
      };
      if (provider.launchStrategy === 'invocation') {
        if (!scaler.shouldInvoke || !provider.invokeWorker) {
          throw new Error(`Worker compute provider ${provider.type} and scaler ${scaler.type} cannot invoke workers`);
        }
        // A previous attempt of this same reconcile task persisted its invocation and then stopped before
        // completing; the provider call may have succeeded, so a retry must not launch another worker.
        if (state.invocationIntents?.[name] === context.task.id) continue;
        if (!scaler.shouldInvoke(scalerSpec.details, decisionContext)) continue;
        const previousInvokedAt = lastInvokedAt[name];
        // Persist the intent first: invoking and then failing to record it would re-invoke on every retry.
        await this.updateInstance(context.key, {
          type: 'invocation-intent', group: name, taskId: context.task.id, invokedAt: context.now,
        }, context.now);
        try {
          await provider.invokeWorker(providerSpec.details, requestContext);
        } catch (error) {
          // The provider rejected the call, so nothing was launched: allow the retry to invoke again.
          await this.updateInstance(context.key, {
            type: 'invocation-failed',
            group: name,
            taskId: context.task.id,
            ...(previousInvokedAt === undefined ? {} : { previousInvokedAt }),
          }, context.now).catch(clearError => console.error('Unable to clear a failed worker invocation intent', clearError));
          throw error;
        }
        lastInvokedAt[name] = context.now;
      } else {
        if (!provider.getWorkerSetSize || !provider.updateWorkerSetSize || !scaler.reconcileWorkerSet) {
          throw new Error(`Worker compute provider ${provider.type} and scaler ${scaler.type} cannot scale worker sets`);
        }
        const currentWorkerCount = await provider.getWorkerSetSize(providerSpec.details, requestContext);
        if (scalerStatus[name]?.worker_count === undefined) {
          scalerStatus[name] = { ...(scalerStatus[name] ?? {}), worker_count: currentWorkerCount };
          scalerStatusInitialized = true;
          continue;
        }
        const pendingWorkerCount = scalerStatus[name]?.pending_worker_count;
        if (pendingWorkerCount !== undefined) {
          if (pendingWorkerCount !== currentWorkerCount) {
            await provider.updateWorkerSetSize(providerSpec.details, requestContext, pendingWorkerCount);
          }
          const recoveredStatus = { ...scalerStatus[name] };
          delete recoveredStatus.pending_worker_count;
          recoveredStatus.worker_count = pendingWorkerCount;
          scalerStatus[name] = recoveredStatus;
          continue;
        }
        const lastTaskArrivalAt = selectedQueues.reduce((latest, queue) =>
          Math.max(latest, taskQueueArrivalAt(state, queue)), 0);
        const lastTaskArrivalRevision = selectedQueues.reduce((latest, queue) =>
          Math.max(latest, taskQueueArrivalRevision(state, queue)), 0);
        const decision = scaler.reconcileWorkerSet(scalerSpec.details, {
          ...decisionContext,
          currentWorkerCount,
          hasMetrics: selectedQueues.length > 0,
          ...(lastTaskArrivalAt > 0 ? { lastTaskArrivalAt } : {}),
          ...(lastTaskArrivalRevision > 0 ? { lastTaskArrivalRevision } : {}),
          status: scalerStatus[name] ?? {},
        });
        scalerStatus[name] = decision.status;
        if (decision.desiredWorkerCount !== currentWorkerCount) {
          const intentStatus = { ...decision.status, pending_worker_count: decision.desiredWorkerCount };
          await this.updateInstance(context.key, {
            type: 'worker-set-intent', group: name, scalerStatus: intentStatus,
          }, context.now);
          await provider.updateWorkerSetSize(providerSpec.details, requestContext, decision.desiredWorkerCount);
        }
      }
    }

    await this.updateInstance(context.key, {
      type: 'reconciled',
      completedTaskId: context.task.id,
      queues,
      lastInvokedAt,
      scalerStatus,
      observedTaskArrivalRevision: state.taskArrivalRevision ?? 0,
      observedImmediateTaskArrivalRevision: state.immediateTaskArrivalRevision ?? 0,
      nextRunAt: context.now + (scalerStatusInitialized ? 1_000 : Math.max(1_000, nextPollIntervalMs)),
    }, context.now);
  }
}

