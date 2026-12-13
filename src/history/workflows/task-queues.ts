/**
 * Task queues: UpdateTaskQueueConfig, ResetStickyTaskQueue, ListTaskQueuePartitions, poller observation and poller
 * scaling decisions, and DescribeTaskQueue including partition, sticky, worker-command and versioning info.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: none beyond the store's task-queue writes.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import { compareStringsOrdinal } from '../../string-order.js';
import { matchingTaskPartitionIndex, matchingTaskQueuePartitionCount } from '../../matching/task-queue-partitions.js';
import { isValidMatchingTaskFairnessWeight } from '../../matching/matching-task-store.js';
import type { NewTask, TaskQueuePollerRecord } from '../../domain.js';
import type { AsyncTaskEligibility, TaskQueueStatsRecord, WorkerDeploymentListCursor } from '../../persistence/store.js';
import { timestamp } from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { monotonicNow } from '../../timers.js';
import {
  decodeMessage,
  durationSeconds,
  encodeMessage,
  required,
  timestampMilliseconds,
} from '../workflow-service-helpers.js';
import {
  taskQueuePollerHistoryTtlMs,
  versioningAssignmentRuleIsUnconditional,
  workerDeploymentInfoData,
  workerDeploymentRoutingConfig,
  workerDeploymentVersionString,
} from '../deployments/worker-deployment-records.js';
import type { PollerScalingDecision } from '../../matching/poller-scaling.js';
import type { TaskPollRequest } from '../../matching/matching-rpc-types.js';
import {
  type WorkerDeploymentTarget,
  latestWorkerDeploymentRoute,
  taskQueueVersionReadConcurrency,
  workerDeploymentTaskQueueBindingField,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that TaskQueues uses; see WorkflowServiceHost. */
export type TaskQueuesHost = Pick<WorkflowServiceHost,
  | 'asyncStore' | 'canWorkerLeaseTaskAsync' | 'deploymentHasTaskQueuePollerAsync'
  | 'deploymentVersionPollsTaskQueueAsync' | 'getActiveWorkerHeartbeat' | 'getNamespaceAsync' | 'key'
  | 'matchingClient' | 'pollerScalingController' | 'requireNamespaceByIdAsync' | 'resolveExecutionAsync'
  | 'versioningRules' | 'workerDeploymentRoutingInfoFromMatchingAsync' | 'workerHeartbeatInfo'
  | 'workflowTaskCompletionPaginationConfigProvider'
>;

type RateLimitUpdate = Temporal.api.workflowservice.v1.UpdateTaskQueueConfigRequest.IRateLimitUpdate;
type WorkerVersionCapabilities = Temporal.api.common.v1.IWorkerVersionCapabilities;
type WorkerDeploymentOptions = Temporal.api.deployment.v1.IWorkerDeploymentOptions;

/** A rate limit in a task queue's stored config, as UpdateTaskQueueConfig writes it. */
interface StoredRateLimitConfig {
  rateLimit?: { requestsPerSecond?: number };
  metadata?: unknown;
}

/** A task queue's stored config (TaskQueueConfigRecord.config), as UpdateTaskQueueConfig writes it. */
interface StoredTaskQueueConfig {
  [field: string]: unknown;
  queueRateLimit?: StoredRateLimitConfig;
  fairnessKeysRateLimitDefault?: StoredRateLimitConfig;
  queueConcurrencyLimit?: { concurrencyLimit?: { concurrentTasks?: number }; metadata?: unknown };
  fairnessWeightOverrides?: Record<string, number>;
}

/** The DescribeTaskQueue fields that select and report build ID versions. */
type TaskQueueVersionsRequest = Pick<ApiRequest<Temporal.api.workflowservice.v1.IDescribeTaskQueueRequest>,
  'versions' | 'reportTaskReachability' | 'reportPollers' | 'reportStats'>;

/** One task queue type's entry in a build ID's versions info. */
interface TaskQueueTypeVersionInfo {
  pollers?: Record<string, unknown>[];
  stats?: Record<string, unknown>;
}

/** A build ID's entry in DescribeTaskQueue's versionsInfo. */
interface TaskQueueVersionInfo {
  typesInfo: Record<number, TaskQueueTypeVersionInfo>;
  taskReachability?: number;
}

export class TaskQueues {
  constructor(private readonly host: TaskQueuesHost) {}

  async updateTaskQueueConfig(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateTaskQueueConfigRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    const supportedTypes = [
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS,
    ];
    if (!supportedTypes.includes(taskQueueType)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType must be WORKFLOW, ACTIVITY, or NEXUS');
    }

    const now = Date.now();
    const config: StoredTaskQueueConfig = {
      ...(await this.host.asyncStore.getTaskQueueConfig(namespace.id, taskQueue, taskQueueType))?.config ?? {},
    };
    config.fairnessWeightOverrides = { ...(config.fairnessWeightOverrides ?? {}) };
    const queueRateLimitUpdate = request.updateQueueRateLimit;
    const fairnessRateLimitUpdate = request.updateFairnessKeyRateLimitDefault;
    if (taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW &&
      (queueRateLimitUpdate?.rateLimit != null || fairnessRateLimitUpdate?.rateLimit != null)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Rate limits cannot be set on workflow task queues');
    }
    const updateRate = (field: string, update: RateLimitUpdate | null | undefined, label: string): void => {
      if (update === undefined || update === null) return;
      const rateLimit = update.rateLimit;
      if (!rateLimit) {
        delete config[field];
        return;
      }
      const requestsPerSecond = Number(rateLimit.requestsPerSecond ?? 0);
      if (!Number.isFinite(requestsPerSecond) || requestsPerSecond < 0) {
        throw new RpcError(status.INVALID_ARGUMENT, `${label}.requestsPerSecond must be a non-negative number`);
      }
      config[field] = {
        rateLimit: { requestsPerSecond },
        metadata: {
          reason: String(update.reason ?? ''),
          updateIdentity: String(request.identity ?? ''),
          updateTime: timestamp(now),
        },
      };
    };
    updateRate('queueRateLimit', request.updateQueueRateLimit, 'queueRateLimit');
    updateRate('fairnessKeysRateLimitDefault', request.updateFairnessKeyRateLimitDefault,
      'fairnessKeysRateLimitDefault');

    const setWeightOverrides = request.setFairnessWeightOverrides ?? {};
    if (typeof setWeightOverrides !== 'object' || Array.isArray(setWeightOverrides)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'setFairnessWeightOverrides must be a map');
    }
    const setWeightEntries = Object.entries(setWeightOverrides as Record<string, unknown>);
    const validatedSetWeightOverrides = new Map<string, number>();
    const unsetWeightOverrides = request.unsetFairnessWeightOverrides ?? [];
    if (!Array.isArray(unsetWeightOverrides)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'unsetFairnessWeightOverrides must be a list');
    }
    const fairnessWeightLimit = this.host.workflowTaskCompletionPaginationConfigProvider
      .maxFairnessWeightOverrideConfigLimitForTaskQueue(namespace.name, taskQueue, taskQueueType);
    if (setWeightEntries.length + unsetWeightOverrides.length > fairnessWeightLimit) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `too many fairness weight overrides in request: got ${setWeightEntries.length + unsetWeightOverrides.length}, maximum ${fairnessWeightLimit}`);
    }
    const setWeightKeys = new Set<string>();
    for (const [key, rawWeight] of setWeightEntries) {
      if (!key) throw new RpcError(status.INVALID_ARGUMENT, 'Fairness weight override key must not be empty');
      if (Buffer.byteLength(key, 'utf8') > 64) throw new RpcError(status.INVALID_ARGUMENT, 'Fairness keys are limited to 64 bytes');
      const weight = Number(rawWeight);
      if (!isValidMatchingTaskFairnessWeight(weight)) {
        throw new RpcError(status.INVALID_ARGUMENT, `Fairness weight for ${key} must be between 0.001 and 1000`);
      }
      setWeightKeys.add(key);
      validatedSetWeightOverrides.set(key, weight);
    }
    for (const key of unsetWeightOverrides as unknown[]) {
      if (typeof key !== 'string' || !key) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Fairness weight override key must not be empty');
      }
      if (Buffer.byteLength(key, 'utf8') > 64) throw new RpcError(status.INVALID_ARGUMENT, 'Fairness keys are limited to 64 bytes');
      if (setWeightKeys.has(key)) {
        throw new RpcError(status.INVALID_ARGUMENT, `fairness weight override key ${key} is present in both set and unset lists`);
      }
    }
    const updatedWeightOverrides = { ...config.fairnessWeightOverrides };
    for (const key of unsetWeightOverrides as string[]) delete updatedWeightOverrides[key];
    for (const [key, weight] of validatedSetWeightOverrides) updatedWeightOverrides[key] = weight;
    if (Object.keys(updatedWeightOverrides).length > fairnessWeightLimit) {
      throw new RpcError(status.INVALID_ARGUMENT, 'fairness weight override limit exceeded for task queue');
    }
    config.fairnessWeightOverrides = updatedWeightOverrides;

    const concurrencyUpdate = request.updateQueueConcurrencyLimit;
    if (concurrencyUpdate !== undefined && concurrencyUpdate !== null) {
      const limit = concurrencyUpdate.concurrencyLimit;
      if (!limit) {
        delete config.queueConcurrencyLimit;
      } else {
        const concurrentTasks = Number(limit.concurrentTasks ?? 0);
        if (!Number.isInteger(concurrentTasks) || concurrentTasks < 0) {
          throw new RpcError(status.INVALID_ARGUMENT, 'queueConcurrencyLimit.concurrentTasks must be a non-negative integer');
        }
        config.queueConcurrencyLimit = {
          concurrencyLimit: { concurrentTasks },
          metadata: {
            reason: String(concurrencyUpdate.reason ?? ''),
            updateIdentity: String(request.identity ?? ''),
            updateTime: timestamp(now),
          },
        };
      }
    }

    await this.host.asyncStore.setTaskQueueConfig({ namespaceId: namespace.id, taskQueue, taskQueueType, config, updatedAt: now });
    return {
      config: Object.fromEntries(Object.entries(config).filter(([key]) => key !== workerDeploymentTaskQueueBindingField)),
    };
  }

  async resetStickyTaskQueue(request: ApiRequest<Temporal.api.workflowservice.v1.IResetStickyTaskQueueRequest>): Promise<unknown> {
    const { record } = await this.host.resolveExecutionAsync(request);
    await this.host.asyncStore.clearWorkflowStickyTaskQueue(this.host.key(record));
    return {};
  }

  async listTaskQueuePartitions(request: ApiRequest<Temporal.api.workflowservice.v1.IListTaskQueuePartitionsRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const taskQueue = request.taskQueue;
    const taskQueueName = required(taskQueue?.name, 'taskQueue.name');
    const queueTypes = temporal.api.enums.v1.TaskQueueType;
    const fallbackOwnerHostName = process.env.TEMPORAL_MATCHING_OWNER_HOSTNAME?.trim() || hostname();
    const partitionsFor = async (taskQueueType: number): Promise<Array<{ key: string; ownerHostName: string }>> => {
      if (!this.host.matchingClient) {
        return Array.from({ length: matchingTaskQueuePartitionCount }, (_, index) => ({
          key: String(index),
          ownerHostName: fallbackOwnerHostName,
        }));
      }
      const owners = await this.host.matchingClient.getTaskQueuePartitionOwners(namespace.id, taskQueueName, taskQueueType);
      return owners.map(owner => ({ key: String(owner.partitionId), ownerHostName: owner.hostName }));
    };
    const [activityTaskQueuePartitions, workflowTaskQueuePartitions] = await Promise.all([
      partitionsFor(queueTypes.TASK_QUEUE_TYPE_ACTIVITY),
      partitionsFor(queueTypes.TASK_QUEUE_TYPE_WORKFLOW),
    ]);
    return {
      activityTaskQueuePartitions,
      workflowTaskQueuePartitions,
    };
  }

  workerBuildIdPollOptions(request: Pick<TaskPollRequest, 'workerVersionCapabilities'>): WorkerVersionCapabilities | undefined {
    return request.workerVersionCapabilities ?? undefined;
  }

  async observeWorkerBuildIdPoller(
    namespaceId: string,
    capabilities: WorkerVersionCapabilities | undefined,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    workerInstanceKey: string,
  ): Promise<void> {
    if (!capabilities?.useVersioning) return;
    const buildId = this.host.versioningRules.workerBuildId(capabilities.buildId, 'workerVersionCapabilities.buildId');
    await this.host.asyncStore.observeWorkerBuildIdPoller({
      namespaceId,
      taskQueue,
      buildId,
      taskQueueType,
      identity,
      workerInstanceKey: workerInstanceKey || identity || randomUUID(),
      lastPollTime: Date.now(),
    });
  }

  async observeTaskQueuePoller(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    request: TaskPollRequest,
  ): Promise<void> {
    const workerVersionCapabilities = request.workerVersionCapabilities;
    const deploymentOptions = request.deploymentOptions;
    const requestedRate = Number(request.taskQueueMetadata?.maxTasksPerSecond?.value ?? 0);
    const rawTargetPollers = Number(request.pollerPoolInfo?.targetPollers ?? 0);
    const targetPollers = Number.isSafeInteger(rawTargetPollers) && rawTargetPollers >= 0 &&
      rawTargetPollers <= 2_147_483_647 ? rawTargetPollers : 0;
    await this.host.asyncStore.observeTaskQueuePoller({
      namespaceId,
      taskQueue,
      taskQueueType,
      identity,
      workerInstanceKey: String(request.workerInstanceKey || identity),
      lastPollTime: Date.now(),
      targetPollers,
      ratePerSecond: Number.isFinite(requestedRate) ? Math.max(0, requestedRate) : 0,
      ...(workerVersionCapabilities ? {
        workerVersionCapabilitiesData: encodeMessage(
          temporal.api.common.v1.WorkerVersionCapabilities,
          workerVersionCapabilities,
        ),
      } : {}),
      ...(deploymentOptions ? {
        deploymentOptionsData: encodeMessage(
          temporal.api.deployment.v1.WorkerDeploymentOptions,
          deploymentOptions,
        ),
      } : {}),
    });
    const workerInstanceKey = String(request.workerInstanceKey ?? '');
    this.host.pollerScalingController.record(namespaceId, taskQueue, taskQueueType, workerInstanceKey, targetPollers);
    await this.updateWorkerPollerTarget(namespaceId, request, taskQueueType, workerInstanceKey);
  }

  private async updateWorkerPollerTarget(
    namespaceId: string,
    request: Pick<TaskPollRequest, 'pollerPoolInfo' | 'taskQueue'>,
    taskQueueType: number,
    workerInstanceKey: string,
  ): Promise<void> {
    if (!workerInstanceKey) return;
    const pollerPoolInfo = request.pollerPoolInfo;
    if (!pollerPoolInfo) return;
    const targetPollers = Number(pollerPoolInfo.targetPollers ?? 0);
    if (!Number.isSafeInteger(targetPollers) || targetPollers < 0 || targetPollers > 2_147_483_647) return;
    const workflowType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW;
    const activityType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY;
    const nexusType = temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS;
    const pollerInfoField = taskQueueType === workflowType
      ? Number(request.taskQueue?.kind) === temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_STICKY
        ? 'workflowStickyPollerInfo'
        : 'workflowPollerInfo'
      : taskQueueType === activityType
        ? 'activityPollerInfo'
        : taskQueueType === nexusType
          ? 'nexusPollerInfo'
          : undefined;
    if (!pollerInfoField) return;

    for (let attempt = 0; attempt < 16; attempt += 1) {
      const record = await this.host.getActiveWorkerHeartbeat(namespaceId, workerInstanceKey);
      if (!record) return;
      const heartbeat = this.host.workerHeartbeatInfo(record);
      const pollerInfo = heartbeat[pollerInfoField];
      if (Number(pollerInfo?.targetPollers ?? 0) === targetPollers) return;
      heartbeat[pollerInfoField] = { ...(pollerInfo ?? {}), targetPollers };
      const next = {
        ...record,
        heartbeatData: encodeMessage(temporal.api.worker.v1.WorkerHeartbeat, heartbeat),
      };
      if (await this.host.asyncStore.updateWorkerHeartbeatIfCurrent(record, next)) return;
    }
    throw new RpcError(status.ABORTED, 'Worker heartbeat changed repeatedly while poller state was recorded');
  }

  async pollerScalingDecision(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    request: Pick<TaskPollRequest, 'pollerPoolInfo' | 'taskQueue' | 'workerInstanceKey'>,
    pollStartedAtMonotonic: number,
    kinds: NewTask['kind'][],
    taskDeliveredFromBacklog = false,
  ): Promise<PollerScalingDecision | undefined> {
    const targetPollers = Number(request.pollerPoolInfo?.targetPollers ?? 0);
    if (!Number.isSafeInteger(targetPollers) || targetPollers <= 0) return undefined;
    const now = Date.now();
    const namespace = await this.host.requireNamespaceByIdAsync(namespaceId);
    const stats = await this.host.asyncStore.getTaskQueueStats(namespaceId, taskQueue, kinds, now, 30_000);
    const pollerTargets = await this.host.asyncStore.getTaskQueuePollerTargetSummary(
      namespaceId, taskQueue, taskQueueType, now - 5 * 60_000,
    );
    const taskQueueTypes = temporal.api.enums.v1.TaskQueueType;
    const taskQueueKinds = temporal.api.enums.v1.TaskQueueKind;
    const taskQueueKind = Number(request.taskQueue?.kind ?? taskQueueKinds.TASK_QUEUE_KIND_NORMAL);
    return this.host.pollerScalingController.decide({
      namespaceId,
      taskQueue,
      taskQueueType,
      namespaceName: namespace.name,
      taskType: taskQueueType === taskQueueTypes.TASK_QUEUE_TYPE_WORKFLOW
        ? 'workflow'
        : taskQueueType === taskQueueTypes.TASK_QUEUE_TYPE_ACTIVITY ? 'activity' : 'nexus',
      partition: taskQueueKind === taskQueueKinds.TASK_QUEUE_KIND_STICKY ? '__sticky__' : '__normal__',
      enablePollerScalingDecisionMetrics: this.host.workflowTaskCompletionPaginationConfigProvider
        .pollerScalingDecisionMetricsEnabledForTaskQueue(namespace.name, taskQueue, taskQueueType),
      workerInstanceKey: String(request.workerInstanceKey ?? ''),
      targetPollers,
      queueTargetPollerTotal: pollerTargets.totalTargetPollers,
      queuePollerCount: pollerTargets.activePollerCount,
      pollWaitMs: Math.max(0, monotonicNow() - pollStartedAtMonotonic),
      taskDeliveredFromBacklog,
      backlogCount: stats.approximateBacklogCount,
      backlogAgeMs: stats.approximateBacklogAgeMs,
      tasksAddRate: stats.tasksAddRate,
      tasksDispatchRate: stats.tasksDispatchRate,
      taskAddToDispatchRatio: this.host.workflowTaskCompletionPaginationConfigProvider
        .pollerScalingTaskAddToDispatchRatioForTaskQueue(namespace.name, taskQueue, taskQueueType),
    }, now);
  }

  withPollerScalingDecision<T extends object>(
    response: T,
    decision: PollerScalingDecision | undefined,
  ): T {
    return decision ? { ...response, pollerScalingDecision: decision } : response;
  }

  private taskQueuePollerInfo(record: TaskQueuePollerRecord): Record<string, unknown> {
    return {
      identity: record.identity,
      lastAccessTime: timestamp(record.lastPollTime),
      ratePerSecond: record.ratePerSecond,
      ...(record.workerVersionCapabilitiesData ? {
        workerVersionCapabilities: decodeMessage(
          temporal.api.common.v1.WorkerVersionCapabilities,
          record.workerVersionCapabilitiesData,
        ),
      } : {}),
      ...(record.deploymentOptionsData ? {
        deploymentOptions: decodeMessage(
          temporal.api.deployment.v1.WorkerDeploymentOptions,
          record.deploymentOptionsData,
        ),
      } : {}),
    };
  }

  private async taskQueueVersioningInfoAsync(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<Record<string, unknown> | undefined> {
    const store = this.host.asyncStore;
    const projectedRouting = await this.host.workerDeploymentRoutingInfoFromMatchingAsync(namespaceId, taskQueue, taskQueueType);
    const currentRoutes: Array<{
      deploymentName: string;
      target?: WorkerDeploymentTarget;
      changedAt: number;
      updateAt: number;
    }> = [];
    const rampingRoutes: Array<{
      deploymentName: string;
      target?: WorkerDeploymentTarget;
      changedAt: number;
      updateAt: number;
      percentage: number;
    }> = [];
    if (projectedRouting) {
      if (projectedRouting.current) currentRoutes.push({
        ...projectedRouting.current,
        updateAt: projectedRouting.current.updateAt ?? projectedRouting.current.changedAt,
      });
      if (projectedRouting.ramping) rampingRoutes.push({
        ...projectedRouting.ramping,
        updateAt: projectedRouting.ramping.updateAt ?? projectedRouting.ramping.changedAt,
        percentage: projectedRouting.ramping.percentage,
      });
    } else {
      const deploymentCount = await store.countWorkerDeployments(namespaceId);
      let listed = 0;
      let cursor: WorkerDeploymentListCursor | undefined;
      while (listed < deploymentCount) {
        const pageSize = Math.min(1000, deploymentCount - listed);
        const page = await store.listWorkerDeploymentsPage(namespaceId, pageSize, cursor);
        for (const deployment of page.records) {
        const info = workerDeploymentInfoData(deployment);
        const routing = workerDeploymentRoutingConfig({ ...info, name: deployment.name });
        const currentBuildId = String(routing.currentDeploymentVersion?.buildId ?? '');
        const rampingBuildId = String(routing.rampingDeploymentVersion?.buildId ?? '');
        const rampingPercentage = Math.max(0, Math.min(100, Number(routing.rampingVersionPercentage ?? 0)));
        let deploymentPollsTaskQueue: Promise<boolean> | undefined;
        const hasDeploymentPoller = (): Promise<boolean> => deploymentPollsTaskQueue ??=
          this.host.deploymentHasTaskQueuePollerAsync(namespaceId, deployment.name, taskQueue, taskQueueType);
        const currentTarget = currentBuildId ? { deploymentName: deployment.name, buildId: currentBuildId } : undefined;
        if (currentTarget
          ? await this.host.deploymentVersionPollsTaskQueueAsync(namespaceId, currentTarget, taskQueue, taskQueueType)
          : await hasDeploymentPoller()) {
          const changedAt = timestampMilliseconds(routing.currentVersionChangedTime);
          currentRoutes.push({
            deploymentName: deployment.name,
            ...(currentTarget ? { target: currentTarget } : {}),
            changedAt,
            updateAt: Math.max(
              changedAt,
              timestampMilliseconds(routing.rampingVersionChangedTime),
              timestampMilliseconds(routing.rampingVersionPercentageChangedTime),
            ),
          });
        }
        const rampingTarget = rampingBuildId ? { deploymentName: deployment.name, buildId: rampingBuildId } : undefined;
        if (rampingTarget
          ? await this.host.deploymentVersionPollsTaskQueueAsync(namespaceId, rampingTarget, taskQueue, taskQueueType)
          : await hasDeploymentPoller()) {
          const changedAt = timestampMilliseconds(routing.rampingVersionPercentageChangedTime);
          rampingRoutes.push({
            deploymentName: deployment.name,
            ...(rampingTarget ? { target: rampingTarget } : {}),
            changedAt,
            updateAt: Math.max(
              timestampMilliseconds(routing.currentVersionChangedTime),
              timestampMilliseconds(routing.rampingVersionChangedTime),
              changedAt,
            ),
            percentage: rampingPercentage,
          });
        }
        }
        listed += page.records.length;
        if (!page.hasMore || listed >= deploymentCount) break;
        if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
        cursor = page.nextCursor;
      }
    }
    const latestRoute = <T extends { deploymentName: string; changedAt: number; target?: WorkerDeploymentTarget }>(
      routes: T[],
    ): T | undefined => routes.reduce<T | undefined>((latest, candidate) =>
      latestWorkerDeploymentRoute(latest, candidate), undefined);
    const current = latestRoute(currentRoutes);
    const ramping = latestRoute(rampingRoutes);
    if (!current?.target && !ramping?.target && !(ramping && ramping.percentage > 0)) return undefined;
    const updateAt = Math.max(current?.updateAt ?? 0, ramping?.updateAt ?? 0);
    return {
      ...(current?.target ? {
        currentDeploymentVersion: current.target,
        currentVersion: workerDeploymentVersionString(current.target.deploymentName, current.target.buildId),
      } : {}),
      ...(ramping?.target ? {
        rampingDeploymentVersion: ramping.target,
        rampingVersion: workerDeploymentVersionString(ramping.target.deploymentName, ramping.target.buildId),
      } : {}),
      rampingVersionPercentage: ramping?.percentage ?? 0,
      ...(updateAt > 0 ? { updateTime: timestamp(updateAt) } : {}),
    };
  }

  private async taskQueueVersionsInfoAsync(
    namespaceId: string,
    namespaceName: string,
    taskQueue: string,
    taskQueueTypes: number[],
    pollerLists: TaskQueuePollerRecord[][],
    request: TaskQueueVersionsRequest,
    now: number,
    partitionId?: number,
    supportsVersioning = true,
  ): Promise<Record<string, TaskQueueVersionInfo>> {
    const selection = request.versions;
    const reachabilityQueryBuildIdLimit =
      this.host.workflowTaskCompletionPaginationConfigProvider.reachabilityQueryBuildIdLimit();
    const maxBuildIdSize = this.host.workflowTaskCompletionPaginationConfigProvider.workerBuildIdSizeLimit();
    const requestedBuildIdCount = Array.isArray(selection?.buildIds) ? selection.buildIds.length : 0;
    if (request.reportTaskReachability && requestedBuildIdCount > reachabilityQueryBuildIdLimit) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Too many build ids queried at once with ReportTaskReachability==true, limit: ${reachabilityQueryBuildIdLimit}`);
    }
    const [versioningRules, compatibilitySets, versionPollers] = await Promise.all([
      this.host.asyncStore.getWorkerVersioningRules(namespaceId, taskQueue),
      this.host.asyncStore.getWorkerBuildIdCompatibility(namespaceId, taskQueue),
      this.host.asyncStore.listWorkerBuildIdPollers(namespaceId, taskQueue),
    ]);
    const candidateBuildIds = new Set(compatibilitySets.flat());
    const activeBuildIds = new Set<string>();
    const sinceTime = now - taskQueuePollerHistoryTtlMs;
    const requestedTypes = new Set(taskQueueTypes);
    for (const poller of versionPollers) {
      candidateBuildIds.add(poller.buildId);
      if (partitionId === undefined && requestedTypes.has(poller.taskQueueType) && poller.lastPollTime >= sinceTime) {
        activeBuildIds.add(poller.buildId);
      }
    }
    for (const entry of versioningRules.assignmentRules) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      const buildId = String(rule?.targetBuildId ?? '');
      if (buildId) candidateBuildIds.add(buildId);
      if (partitionId === undefined && buildId && versioningRules.updatedAt >= sinceTime) activeBuildIds.add(buildId);
    }
    for (const entry of versioningRules.compatibleRedirectRules) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      const sourceBuildId = String(rule?.sourceBuildId ?? '');
      const targetBuildId = String(rule?.targetBuildId ?? '');
      if (sourceBuildId) candidateBuildIds.add(sourceBuildId);
      if (targetBuildId) candidateBuildIds.add(targetBuildId);
      if (partitionId === undefined && versioningRules.updatedAt >= sinceTime) {
        if (sourceBuildId) activeBuildIds.add(sourceBuildId);
        if (targetBuildId) activeBuildIds.add(targetBuildId);
      }
    }
    if (partitionId === undefined && (versioningRules.workerBuildIdCompatibilityUpdatedAt ?? 0) >= sinceTime) {
      for (const buildId of compatibilitySets.flat()) activeBuildIds.add(buildId);
    }
    for (let index = 0; index < pollerLists.length; index++) {
      const taskQueueType = taskQueueTypes[index]!;
      for (const poller of pollerLists[index]!) {
        const capabilities = poller.workerVersionCapabilitiesData
          ? decodeMessage<WorkerVersionCapabilities>(
            temporal.api.common.v1.WorkerVersionCapabilities, poller.workerVersionCapabilitiesData,
          )
          : undefined;
        const deploymentOptions = poller.deploymentOptionsData
          ? decodeMessage<WorkerDeploymentOptions>(
            temporal.api.deployment.v1.WorkerDeploymentOptions, poller.deploymentOptionsData,
          )
          : undefined;
        if (Number(deploymentOptions?.workerVersioningMode ?? 0) ===
          temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED) continue;
        if (capabilities?.useVersioning) {
          const buildId = String(capabilities.buildId ?? '');
          if (!buildId) continue;
          candidateBuildIds.add(buildId);
          if (requestedTypes.has(taskQueueType) && poller.lastPollTime >= sinceTime) activeBuildIds.add(buildId);
        } else if (requestedTypes.has(taskQueueType) && poller.lastPollTime >= sinceTime) {
          activeBuildIds.add('');
        }
      }
    }

    const taskKindsByQueueType: Record<number, NewTask['kind'][]> = {
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW]: ['workflow', 'workflow-query'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY]: ['activity'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS]: ['nexus', 'nexus-cancel', 'nexus-handler-callback'],
    };
    const statsByVersionAndType = new Map<string, Promise<Record<number, TaskQueueStatsRecord>>>();
    const statsForVersion = (buildId: string, taskQueueType: number): Promise<Record<number, TaskQueueStatsRecord>> => {
      const key = `${buildId}\u0000${taskQueueType}`;
      let stats = statsByVersionAndType.get(key);
      if (!stats) {
        const kinds = taskKindsByQueueType[taskQueueType] ?? [];
        const capabilities = buildId ? { useVersioning: true, buildId } : { useVersioning: false };
        const eligibility: AsyncTaskEligibility | undefined = supportsVersioning
          ? (task, workflow, transaction) =>
            (partitionId === undefined || matchingTaskPartitionIndex(task.id) === partitionId) &&
            this.host.canWorkerLeaseTaskAsync(
              namespaceId, task, workflow, undefined, capabilities, taskQueue, taskQueueType, transaction,
            )
          : buildId === '' ? undefined : async () => false;
        stats = this.host.asyncStore.getTaskQueueStatsByPriority(
          namespaceId,
          taskQueue,
          kinds,
          now,
          30_000,
          eligibility,
        );
        statsByVersionAndType.set(key, stats);
      }
      return stats;
    };
    const backlogForVersion = async (buildId: string): Promise<boolean> => {
      const stats = await Promise.all(taskQueueTypes.map(taskQueueType => statsForVersion(buildId, taskQueueType)));
      return stats.some(byPriority => Object.values(byPriority).some(value => value.approximateBacklogCount > 0));
    };

    const selectedBuildIds = new Set<string>();
    if (!selection) {
      if (!supportsVersioning) {
        selectedBuildIds.add('');
      } else {
        const defaultRule = versioningRules.assignmentRules.find(entry => versioningAssignmentRuleIsUnconditional(entry));
        const defaultBuildId = String((defaultRule?.rule as Record<string, unknown> | undefined)?.targetBuildId ?? '');
        selectedBuildIds.add(defaultBuildId);
      }
    } else {
      for (const value of (selection.buildIds as unknown[] | undefined) ?? []) {
        const buildId = String(value ?? '');
        if (Buffer.byteLength(buildId, 'utf8') > maxBuildIdSize) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `versions.buildIds entries must be no more than ${maxBuildIdSize} bytes`);
        }
        if (buildId) selectedBuildIds.add(buildId);
      }
      if (selection.unversioned) selectedBuildIds.add('');
      if (selection.allActive) {
        if (!supportsVersioning) {
          selectedBuildIds.add('');
        } else {
          for (const buildId of activeBuildIds) selectedBuildIds.add(buildId);
          const backlogCandidates = [...candidateBuildIds].filter(buildId => !activeBuildIds.has(buildId));
          for (let offset = 0; offset < backlogCandidates.length; offset += taskQueueVersionReadConcurrency) {
            const candidates = backlogCandidates.slice(offset, offset + taskQueueVersionReadConcurrency);
            const candidatesWithBacklog = await Promise.all(candidates.map(async buildId => [
              buildId,
              await backlogForVersion(buildId),
            ] as const));
            for (const [buildId, hasBacklog] of candidatesWithBacklog) {
              if (hasBacklog) selectedBuildIds.add(buildId);
            }
          }
          if (!activeBuildIds.has('') && await backlogForVersion('')) selectedBuildIds.add('');
        }
      }
    }

    const buildIds = [...selectedBuildIds].sort(compareStringsOrdinal);
    const reachabilityByBuildId = new Map<string, number[]>();
    if (request.reportTaskReachability) {
      const reachabilityPageSize = Math.max(1, reachabilityQueryBuildIdLimit);
      for (let offset = 0; offset < buildIds.length; offset += reachabilityPageSize) {
        const page = buildIds.slice(offset, offset + reachabilityPageSize);
        const reachability = await this.host.versioningRules.getWorkerTaskReachability({
          namespace: namespaceName,
          buildIds: page,
          taskQueues: [taskQueue],
        }) as { buildIdReachability?: Array<{ buildId: string; taskQueueReachability?: Array<{ reachability?: number[] }> }> };
        for (const build of reachability.buildIdReachability ?? []) {
          reachabilityByBuildId.set(build.buildId, build.taskQueueReachability?.[0]?.reachability ?? []);
        }
      }
    }

    const buildIdTaskReachability = temporal.api.enums.v1.BuildIdTaskReachability;
    const versionsInfo: Record<string, TaskQueueVersionInfo> = {};
    for (let offset = 0; offset < buildIds.length; offset += taskQueueVersionReadConcurrency) {
      const builds = buildIds.slice(offset, offset + taskQueueVersionReadConcurrency);
      const buildInfos = await Promise.all(builds.map(async buildId => {
        const typesInfo: Record<number, TaskQueueTypeVersionInfo> = {};
        for (let index = 0; index < taskQueueTypes.length; index++) {
          const taskQueueType = taskQueueTypes[index]!;
          const typeInfo: TaskQueueTypeVersionInfo = {};
          if (request.reportPollers) {
            typeInfo.pollers = pollerLists[index]!
              .filter(poller => {
                if (!supportsVersioning) return buildId === '';
                const capabilities = poller.workerVersionCapabilitiesData
                  ? decodeMessage<WorkerVersionCapabilities>(
                    temporal.api.common.v1.WorkerVersionCapabilities, poller.workerVersionCapabilitiesData,
                  )
                  : undefined;
                const deploymentOptions = poller.deploymentOptionsData
                  ? decodeMessage<WorkerDeploymentOptions>(
                    temporal.api.deployment.v1.WorkerDeploymentOptions, poller.deploymentOptionsData,
                  )
                  : undefined;
                if (Number(deploymentOptions?.workerVersioningMode ?? 0) ===
                  temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED) return false;
                const workerBuildId = capabilities?.useVersioning ? String(capabilities.buildId ?? '') : '';
                return workerBuildId === buildId;
              })
              .map(poller => this.taskQueuePollerInfo(poller));
          }
          if (request.reportStats) {
            const byPriority = await statsForVersion(buildId, taskQueueType);
            const total = Object.values(byPriority).reduce((stats, current) => ({
              approximateBacklogCount: stats.approximateBacklogCount + current.approximateBacklogCount,
              approximateBacklogAgeMs: Math.max(stats.approximateBacklogAgeMs, current.approximateBacklogAgeMs),
              tasksAddRate: stats.tasksAddRate + current.tasksAddRate,
              tasksDispatchRate: stats.tasksDispatchRate + current.tasksDispatchRate,
            }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
            typeInfo.stats = {
              approximateBacklogCount: total.approximateBacklogCount,
              approximateBacklogAge: durationSeconds(total.approximateBacklogAgeMs),
              tasksAddRate: total.tasksAddRate,
              tasksDispatchRate: total.tasksDispatchRate,
            };
          }
          typesInfo[taskQueueType] = typeInfo;
        }
        const versionInfo: TaskQueueVersionInfo = { typesInfo };
        if (request.reportTaskReachability) {
          const reachability = reachabilityByBuildId.get(buildId) ?? [];
          versionInfo.taskReachability = reachability.some(value =>
            value === temporal.api.enums.v1.TaskReachability.TASK_REACHABILITY_NEW_WORKFLOWS ||
            value === temporal.api.enums.v1.TaskReachability.TASK_REACHABILITY_EXISTING_WORKFLOWS ||
            value === temporal.api.enums.v1.TaskReachability.TASK_REACHABILITY_OPEN_WORKFLOWS)
            ? buildIdTaskReachability.BUILD_ID_TASK_REACHABILITY_REACHABLE
            : reachability.includes(temporal.api.enums.v1.TaskReachability.TASK_REACHABILITY_CLOSED_WORKFLOWS)
              ? buildIdTaskReachability.BUILD_ID_TASK_REACHABILITY_CLOSED_WORKFLOWS_ONLY
              : buildIdTaskReachability.BUILD_ID_TASK_REACHABILITY_UNREACHABLE;
        }
        return [buildId, versionInfo] as const;
      }));
      for (const [buildId, versionInfo] of buildInfos) versionsInfo[buildId] = versionInfo;
    }
    return versionsInfo;
  }

  async describeTaskQueuePartitionVersionInfo(
    namespaceId: string,
    namespaceName: string,
    taskQueue: string,
    taskQueueType: number,
    partitionId: number,
    selection: Temporal.api.taskqueue.v1.ITaskQueueVersionSelection,
    pollers: TaskQueuePollerRecord[],
  ): Promise<Record<string, unknown>> {
    const now = Date.now();
    const versionsInfo = await this.taskQueueVersionsInfoAsync(
      namespaceId,
      namespaceName,
      taskQueue,
      [taskQueueType],
      [pollers],
      { versions: selection, reportStats: true, reportPollers: true },
      now,
      partitionId,
    );
    const result: Record<string, unknown> = {};
    for (const [buildId, versionInfo] of Object.entries(versionsInfo)) {
      const typeInfo = versionInfo.typesInfo[taskQueueType] ?? {};
      result[buildId] = {
        physicalTaskQueueInfo: {
          ...(Array.isArray(typeInfo.pollers) ? { pollers: typeInfo.pollers } : {}),
          ...(typeInfo.stats ? { taskQueueStats: typeInfo.stats } : {}),
        },
      };
    }
    return result;
  }

  async describeStickyTaskQueuePartitionInfo(
    namespaceId: string,
    stickyName: string,
    pollers: TaskQueuePollerRecord[],
  ): Promise<Record<string, unknown>> {
    const now = Date.now();
    const statsByPriority = await this.host.asyncStore.getTaskQueueStatsByPriority(
      namespaceId,
      stickyName,
      ['workflow', 'workflow-query'],
      now,
      30_000,
    );
    const totals = Object.values(statsByPriority).reduce((total, current) => ({
      approximateBacklogCount: total.approximateBacklogCount + current.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, current.approximateBacklogAgeMs),
      tasksAddRate: total.tasksAddRate + current.tasksAddRate,
      tasksDispatchRate: total.tasksDispatchRate + current.tasksDispatchRate,
    }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
    return {
      '': {
        physicalTaskQueueInfo: {
          pollers: pollers.map(poller => this.taskQueuePollerInfo(poller)),
          taskQueueStats: {
            approximateBacklogCount: totals.approximateBacklogCount,
            approximateBacklogAge: durationSeconds(totals.approximateBacklogAgeMs),
            tasksAddRate: totals.tasksAddRate,
            tasksDispatchRate: totals.tasksDispatchRate,
          },
          taskQueueStatsByPriorityKey: Object.fromEntries(Object.entries(statsByPriority).map(([priorityKey, stats]) => [
            priorityKey,
            {
              approximateBacklogCount: stats.approximateBacklogCount,
              approximateBacklogAge: durationSeconds(stats.approximateBacklogAgeMs),
              tasksAddRate: stats.tasksAddRate,
              tasksDispatchRate: stats.tasksDispatchRate,
            },
          ])),
        },
      },
    };
  }

  describeWorkerCommandsTaskQueuePartitionInfo(
    pollers: Array<{
      identity: string;
      workerInstanceKey: string;
      lastPollTime?: number;
      ratePerSecond?: number;
    }>,
    stats: {
      approximateBacklogCount: number;
      approximateBacklogAgeMs: number;
      tasksAddRate: number;
      tasksDispatchRate: number;
    },
  ): Record<string, unknown> {
    return {
      '': {
        physicalTaskQueueInfo: {
          pollers: pollers.map(poller => ({
            identity: poller.identity,
            lastAccessTime: timestamp(poller.lastPollTime ?? Date.now()),
            ratePerSecond: poller.ratePerSecond ?? 0,
          })),
          taskQueueStats: {
            approximateBacklogCount: stats.approximateBacklogCount,
            approximateBacklogAge: durationSeconds(stats.approximateBacklogAgeMs),
            tasksAddRate: stats.tasksAddRate,
            tasksDispatchRate: stats.tasksDispatchRate,
          },
        },
      },
    };
  }

  async describeTaskQueue(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeTaskQueueRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const supportedTaskQueueTypes = [
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS,
    ];
    const enhancedMode = Number(request.apiMode ?? 0) === temporal.api.enums.v1.DescribeTaskQueueMode.DESCRIBE_TASK_QUEUE_MODE_ENHANCED;
    const requestedTaskQueueTypes = Array.isArray(request.taskQueueTypes) && request.taskQueueTypes.length > 0
      ? [...new Set((request.taskQueueTypes as unknown[]).map(Number))]
      : enhancedMode
        ? supportedTaskQueueTypes
        : [Number(request.taskQueueType ?? 0) || temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW];
    if (requestedTaskQueueTypes.some(type => !supportedTaskQueueTypes.includes(type))) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueTypes must contain WORKFLOW, ACTIVITY, or NEXUS');
    }
    const taskKinds: Record<number, NewTask['kind'][]> = {
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW]: ['workflow', 'workflow-query'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY]: ['activity'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS]: ['nexus', 'nexus-cancel', 'nexus-handler-callback'],
    };
    const now = Date.now();
    const sinceTime = now - taskQueuePollerHistoryTtlMs;
    const pollerLists = await Promise.all(requestedTaskQueueTypes.map(type => this.host.asyncStore.listTaskQueuePollers(
      namespace.id, taskQueue, type, sinceTime,
    )));
    const queueKind = Number(request.taskQueue?.kind ?? temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL);
    const response: Record<string, unknown> = {
      pollers: enhancedMode && !request.reportPollers
        ? []
        : pollerLists.flat().map(poller => this.taskQueuePollerInfo(poller)),
    };
    if (enhancedMode) {
      response.versionsInfo = await this.taskQueueVersionsInfoAsync(
        namespace.id, namespace.name, taskQueue, requestedTaskQueueTypes, pollerLists, request, now, undefined,
        queueKind !== temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_STICKY,
      );
    }
    const statsType = requestedTaskQueueTypes[0]!;
    const versioningInfo = await this.taskQueueVersioningInfoAsync(namespace.id, taskQueue, statsType);
    if (versioningInfo) response.versioningInfo = versioningInfo;
    const useUnversionedStatsEligibility = !request.versions &&
      queueKind !== temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_STICKY &&
      (statsType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW ||
        statsType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY);
    const statsByPriorityKey = await this.host.asyncStore.getTaskQueueStatsByPriority(
      namespace.id, taskQueue, taskKinds[statsType]!, now, 30_000,
      useUnversionedStatsEligibility
        ? (task, workflow, transaction) => this.host.canWorkerLeaseTaskAsync(
          namespace.id,
          task,
          workflow,
          { workerVersioningMode: temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_UNVERSIONED },
          undefined,
          taskQueue,
          statsType,
          transaction,
        )
        : undefined,
    );
    const stats = Object.values(statsByPriorityKey).reduce((total, current) => ({
      approximateBacklogCount: total.approximateBacklogCount + current.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, current.approximateBacklogAgeMs),
      tasksAddRate: total.tasksAddRate + current.tasksAddRate,
      tasksDispatchRate: total.tasksDispatchRate + current.tasksDispatchRate,
    }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
    const queueConfig: StoredTaskQueueConfig | undefined =
      (await this.host.asyncStore.getTaskQueueConfig(namespace.id, taskQueue, statsType))?.config;
    const configuredRate = Number(queueConfig?.queueRateLimit?.rateLimit?.requestsPerSecond);
    const hasConfiguredRate = Number.isFinite(configuredRate);
    const rateLimit = hasConfiguredRate ? { requestsPerSecond: configuredRate } : undefined;
    const concurrencyLimit = queueConfig?.queueConcurrencyLimit?.concurrencyLimit;
    if (request.reportStats) {
      response.stats = {
        approximateBacklogCount: stats.approximateBacklogCount,
        approximateBacklogAge: durationSeconds(stats.approximateBacklogAgeMs),
        tasksAddRate: stats.tasksAddRate,
        tasksDispatchRate: stats.tasksDispatchRate,
      };
      response.statsByPriorityKey = Object.fromEntries(Object.entries(statsByPriorityKey).map(([priorityKey, priorityStats]) => [
        priorityKey,
        {
          approximateBacklogCount: priorityStats.approximateBacklogCount,
          approximateBacklogAge: durationSeconds(priorityStats.approximateBacklogAgeMs),
          tasksAddRate: priorityStats.tasksAddRate,
          tasksDispatchRate: priorityStats.tasksDispatchRate,
        },
      ]));
    }
    if (request.reportConfig) {
      response.config = {
        ...(rateLimit ? { queueRateLimit: rateLimit } : {}),
        ...(queueConfig?.fairnessKeysRateLimitDefault?.rateLimit
          ? { fairnessKeysRateLimitDefault: queueConfig.fairnessKeysRateLimitDefault.rateLimit } : {}),
        fairnessWeightOverrides: queueConfig?.fairnessWeightOverrides ?? {},
        ...(concurrencyLimit ? { queueConcurrencyLimit: concurrencyLimit } : {}),
      };
    }
    if (hasConfiguredRate) {
      response.effectiveRateLimit = {
        requestsPerSecond: configuredRate,
        rateLimitSource: temporal.api.enums.v1.RateLimitSource.RATE_LIMIT_SOURCE_API,
      };
    }
    if (request.includeTaskQueueStatus) {
      response.taskQueueStatus = {
        backlogCountHint: stats.approximateBacklogCount,
        readLevel: 0,
        ackLevel: 0,
        ratePerSecond: hasConfiguredRate ? configuredRate : 0,
      };
    }
    return response;
  }
}
