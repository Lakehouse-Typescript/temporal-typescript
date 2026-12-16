import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type {
  LeasedTask,
  NamespaceRecord,
  NewTask,
  WorkerDeploymentPollerRecord,
  WorkerDeploymentRecord,
  WorkerDeploymentVersionRecord,
  WorkflowFilter,
  WorkflowRecord,
} from '../../domain.js';
import type {
  AsyncTaskStartTransactionContext,
  NativeAsyncEventStore,
  TaskQueueStatsRecord,
  WorkerDeploymentListCursor,
} from '../../persistence/store.js';
import type { MatchingPollClient } from '../../matching/matching-service.js';
import type { PrometheusRpcMetrics } from '../../transport/metrics.js';
import { decodeOffsetPageToken, hashPageRequestIdentity } from '../../transport/page-offset-token.js';
import { boundedPageSize } from '../../transport/page-size.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { timestamp } from '../events.js';
import { durationSeconds, encodeMessage, required } from '../workflow-service-helpers.js';
import type { WorkerDeploymentRoutingCache } from '../worker-deployment-routing-cache.js';
import type { WorkerDeploymentVersionLifecycleService } from '../worker-deployment-version-lifecycle.js';
import { monotonicNow } from '../../timers.js';
import {
  assertWorkerDeploymentConflict,
  assertWorkerDeploymentManager,
  computeConfigWithUpdates,
  newWorkerDeploymentInfo,
  taskQueuePollerHistoryTtlMs,
  workerDeploymentConflictToken,
  workerDeploymentInfoData,
  workerDeploymentBuildIdFromRequest,
  workerDeploymentVersionFromLegacyString,
  validateWorkerDeploymentBuildId,
  validateWorkerDeploymentName,
  workerDeploymentPollerGroups,
  workerDeploymentRoutingConfig,
  workerDeploymentVersionInfoData,
  workerDeploymentVersionKey,
  workerDeploymentVersionString,
} from './worker-deployment-records.js';

const workerDeploymentReadConcurrency = 16;
const workerDeploymentPageTokenVersion = 1;

interface WorkerDeploymentPagePosition {
  offset: number;
  cursor?: WorkerDeploymentListCursor;
}

function encodeWorkerDeploymentPageToken(
  position: WorkerDeploymentPagePosition,
  requestIdentity: string,
): Uint8Array {
  if (!Number.isSafeInteger(position.offset) || position.offset < 0) {
    throw new RpcError(status.INTERNAL, 'Cannot encode an invalid Worker Deployment page offset');
  }
  return Buffer.from(JSON.stringify({
    version: workerDeploymentPageTokenVersion,
    requestHash: hashPageRequestIdentity(requestIdentity),
    offset: position.offset,
    cursor: position.cursor,
  }));
}

function decodeWorkerDeploymentPageToken(
  token: Uint8Array | null | undefined,
  requestIdentity: string,
): WorkerDeploymentPagePosition {
  const offset = decodeOffsetPageToken(token, requestIdentity);
  if (!token?.byteLength) return { offset };
  try {
    const value = JSON.parse(Buffer.from(token).toString('utf8')) as unknown;
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      const parsed = value as Record<string, unknown>;
      const cursor = parsed.cursor;
      if (parsed.version === workerDeploymentPageTokenVersion &&
        parsed.requestHash === hashPageRequestIdentity(requestIdentity) && parsed.offset === offset &&
        cursor && typeof cursor === 'object' && !Array.isArray(cursor)) {
        const deploymentName = (cursor as Record<string, unknown>).deploymentName;
        if (typeof deploymentName === 'string' && deploymentName.length > 0) {
          return { offset, cursor: { deploymentName } };
        }
      }
    }
  } catch {
    // Legacy offset tokens are decoded by decodeOffsetPageToken above.
  }
  return { offset };
}

async function mapLimit<T, R>(
  values: readonly T[],
  operation: (value: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(values.length);
  let firstError: unknown;
  let hasError = false;
  for (let offset = 0; offset < values.length; offset += workerDeploymentReadConcurrency) {
    const batch = values.slice(offset, offset + workerDeploymentReadConcurrency);
    const settled = await Promise.allSettled(batch.map((value, index) =>
      Promise.resolve().then(() => operation(value, offset + index))));
    for (let index = 0; index < settled.length; index += 1) {
      const result = settled[index]!;
      if (result.status === 'rejected') {
        if (!hasError) firstError = result.reason;
        hasError = true;
      } else {
        results[offset + index] = result.value;
      }
    }
  }
  if (hasError) throw firstError;
  return results;
}

/** A worker's deployment options, as its poll request carries them (see `workerDeploymentPollOptions`). */
type WorkerDeploymentOptions = Temporal.api.deployment.v1.IWorkerDeploymentOptions;

/** The History-store operations the Worker Deployment subsystem uses. */
export type WorkerDeploymentStore = Pick<NativeAsyncEventStore,
  | 'countWorkerDeployments'
  | 'countWorkflows'
  | 'createWorkerDeployment'
  | 'createWorkerDeploymentVersion'
  | 'deleteWorkerDeployment'
  | 'deleteWorkerDeploymentVersion'
  | 'getTaskQueueStatsByPriority'
  | 'getWorkerDeployment'
  | 'getWorkerDeploymentVersion'
  | 'listWorkerDeploymentPollers'
  | 'listWorkerDeploymentVersions'
  | 'listWorkerDeployments'
  | 'listWorkerDeploymentsPage'
  | 'observeWorkerDeploymentPoller'
  | 'updateWorkerDeployment'
  | 'updateWorkerDeploymentVersion'
>;

/** What the Worker Deployment subsystem needs from the rest of the History service. */
export interface WorkerDeploymentServiceDependencies {
  readonly store: WorkerDeploymentStore;
  /** Absent when Matching runs in-process; task-queue routing projections are then not pushed. */
  readonly matchingClient: Pick<MatchingPollClient, 'syncWorkerDeploymentTaskQueueData'> | undefined;
  readonly prometheusMetrics: Pick<PrometheusRpcMetrics, 'recordWorkerDeploymentRoutingCacheInvalidation'> | undefined;
  /** The dispatch-time routing cache owned by `TemporalWorkflowService`; invalidated on every routing change. */
  readonly workerDeploymentRoutingInfoCache: Pick<WorkerDeploymentRoutingCache<unknown>, 'invalidateNamespace'>;
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  /** Dispatch-time eligibility of a queued task for a worker with the given deployment options. */
  canWorkerLeaseTaskAsync(
    namespaceId: string,
    task: LeasedTask,
    workflow: WorkflowRecord,
    deploymentOptions: WorkerDeploymentOptions | undefined,
    buildIdCapabilities: Temporal.api.common.v1.IWorkerVersionCapabilities | undefined,
    taskQueue: string,
    taskQueueType: number,
    transaction?: AsyncTaskStartTransactionContext,
  ): Promise<boolean>;
  validateWorkerComputeConfig(
    config: Record<string, unknown>,
    context: { namespaceId: string; namespaceName: string; deploymentName: string; buildId: string },
  ): Promise<void>;
}

/**
 * The Worker Deployment subsystem of the History service: the Worker Deployment RPCs (create,
 * describe, list, set current / ramping version, manager identity, version metadata and compute
 * config, delete), registration of deployments and versions from versioned pollers, per-version
 * task-queue statistics, and pushing each deployment's routing config to the Matching partitions of
 * the task queues its versions poll.
 *
 * Dispatch-time versioning (which version a task is routed to, pinned/auto-upgrade inheritance,
 * legacy build-ID redirects) stays in `TemporalWorkflowService`, which reads the routing projections
 * maintained here through its routing cache.
 *
 * Invariants:
 * - Every deployment write is a compare-and-set on `conflictVersion` (`commitWorkerDeploymentInfoAsync`);
 *   a client-supplied conflict token that no longer matches is rejected with FAILED_PRECONDITION, and a manager
 *   identity, once set, must match the caller's identity for routing changes and deletes.
 * - Every change to a deployment's routing (current / ramping version, version or deployment delete,
 *   first poll of a version) invalidates the namespace's dispatch routing cache, and a routing change
 *   increments the routing config's `revisionNumber`.
 * - Current or ramping versions cannot be deleted; other versions can only be deleted once they have
 *   no pollers within `taskQueuePollerHistoryTtlMs` and are not draining (unless `skipDrainage`).
 * - Routing projections to Matching are re-pushed for a (task queue, version) at most once an hour on
 *   the poll path and once an hour per task queue by backfill; both memo tables are bounded.
 */
export class WorkerDeploymentService {
  private readonly workerDeploymentTaskQueueProjectionSyncs = new Map<string, number>();
  private readonly workerDeploymentTaskQueueProjectionBackfills = new Map<string, number>();
  /** Set once at server start through `TemporalWorkflowService.setWorkerDeploymentVersionLifecycle`. */
  workerDeploymentVersionLifecycle?: WorkerDeploymentVersionLifecycleService;

  constructor(private readonly deps: WorkerDeploymentServiceDependencies) {}

  async workerDeploymentVersionTaskQueueStats(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
    taskQueue: string,
    taskQueueType: number,
    now = Date.now(),
    windowMs = 30_000,
  ): Promise<TaskQueueStatsRecord> {
    const taskKindsByQueueType: Record<number, NewTask['kind'][]> = {
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW]: ['workflow', 'workflow-query'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY]: ['activity'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS]: ['nexus', 'nexus-cancel', 'nexus-handler-callback'],
    };
    const kinds = taskKindsByQueueType[taskQueueType] ?? [];
    const byPriority = await this.deps.store.getTaskQueueStatsByPriority(
      namespaceId,
      taskQueue,
      kinds,
      now,
      windowMs,
      (task, workflow, transaction) => this.deps.canWorkerLeaseTaskAsync(
        namespaceId,
        task,
        workflow,
        {
          workerVersioningMode: temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED,
          deploymentName,
          buildId,
        },
        undefined,
        taskQueue,
        taskQueueType,
        transaction,
      ),
    );
    return Object.values(byPriority).reduce((total, stats) => ({
      approximateBacklogCount: total.approximateBacklogCount + stats.approximateBacklogCount,
      approximateBacklogAgeMs: Math.max(total.approximateBacklogAgeMs, stats.approximateBacklogAgeMs),
      tasksAddRate: total.tasksAddRate + stats.tasksAddRate,
      tasksDispatchRate: total.tasksDispatchRate + stats.tasksDispatchRate,
    }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
  }

  async workerDeploymentVersionHasOutstandingWorkflowExecutions(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<boolean> {
    const keywordType = temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const visibilityQuery: NonNullable<WorkflowFilter['visibilityQuery']> = {
      kind: 'and',
      left: {
        kind: 'predicate',
        attributeName: 'TemporalWorkerDeploymentVersion',
        attributeType: keywordType,
        operator: '=',
        values: [`${deploymentName}:${buildId}`],
      },
      right: {
        kind: 'and',
        left: {
          kind: 'predicate',
          attributeName: 'TemporalWorkflowVersioningBehavior',
          attributeType: keywordType,
          operator: '=',
          values: ['Pinned'],
        },
        right: {
          kind: 'predicate',
          attributeName: 'ExecutionStatus',
          attributeType: keywordType,
          operator: '=',
          values: ['Running'],
        },
      },
    };
    return (await this.deps.store.countWorkflows(namespaceId, {
      status: 'running',
      visibilityQuery,
    })) > 0;
  }

  async createWorkerDeployment(request: ApiRequest<Temporal.api.workflowservice.v1.ICreateWorkerDeploymentRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const name = validateWorkerDeploymentName(required(request.deploymentName, 'deploymentName'));
    const now = Date.now();
    const info = newWorkerDeploymentInfo(name, now, String(request.identity ?? ''));
    const deployment: WorkerDeploymentRecord = {
      namespaceId: namespace.id,
      name,
      infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentInfo, info),
      conflictVersion: 1,
      createRequestId: String(request.requestId ?? ''),
      createdAt: now,
    };
    if (!await this.deps.store.createWorkerDeployment(deployment)) {
      const existing = await this.deps.store.getWorkerDeployment(namespace.id, name);
      if (existing && request.requestId && existing.createRequestId === request.requestId) {
        return { conflictToken: workerDeploymentConflictToken(existing) };
      }
      throw new RpcError(status.ALREADY_EXISTS, `Worker Deployment ${name} already exists`);
    }
    return { conflictToken: workerDeploymentConflictToken(deployment) };
  }

  async createWorkerDeploymentVersion(request: ApiRequest<Temporal.api.workflowservice.v1.ICreateWorkerDeploymentVersionRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const { deploymentName, buildId } = workerDeploymentVersionKey(request);
    if (!await this.deps.store.getWorkerDeployment(namespace.id, deploymentName)) {
      throw new RpcError(status.NOT_FOUND, `Worker Deployment ${deploymentName} was not found`);
    }
    const now = Date.now();
    const info: Record<string, any> = {
      version: workerDeploymentVersionString(deploymentName, buildId),
      deploymentName,
      deploymentVersion: { deploymentName, buildId },
      status: temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED,
      createTime: timestamp(now),
      rampPercentage: 0,
      ...(request.computeConfig ? { computeConfig: request.computeConfig } : {}),
    };
    const version: WorkerDeploymentVersionRecord = {
      namespaceId: namespace.id,
      deploymentName,
      buildId,
      infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentVersionInfo, info),
      createRequestId: String(request.requestId ?? ''),
      createdAt: now,
    };
    if (!await this.deps.store.createWorkerDeploymentVersion(version)) {
      const existing = await this.deps.store.getWorkerDeploymentVersion(namespace.id, deploymentName, buildId);
      if (existing && request.requestId && existing.createRequestId === request.requestId) return {};
      throw new RpcError(status.ALREADY_EXISTS, `Worker Deployment Version ${deploymentName}.${buildId} already exists`);
    }
    return {};
  }

  private async getWorkerDeploymentAsync(namespaceId: string, name: string): Promise<WorkerDeploymentRecord> {
    validateWorkerDeploymentName(name);
    const record = await this.deps.store.getWorkerDeployment(namespaceId, name);
    if (!record) throw new RpcError(status.NOT_FOUND, `Worker Deployment ${name} was not found`);
    return record;
  }

  private async getWorkerDeploymentVersionAsync(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
  ): Promise<WorkerDeploymentVersionRecord> {
    const record = await this.deps.store.getWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
    if (!record) throw new RpcError(status.NOT_FOUND, `Worker Deployment Version ${deploymentName}.${buildId} was not found`);
    return record;
  }

  private async reconcileWorkerDeploymentVersionLifecycle(
    record: WorkerDeploymentVersionRecord,
    deploymentInfo: Record<string, any>,
  ): Promise<void> {
    if (!this.workerDeploymentVersionLifecycle) return;
    const info = workerDeploymentVersionInfoData(record);
    const routing = workerDeploymentRoutingConfig({ ...deploymentInfo, name: record.deploymentName });
    const statuses = temporal.api.enums.v1.WorkerDeploymentVersionStatus;
    let nextStatus = Number(info.status ?? statuses.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE);
    if (record.buildId === String(routing.currentDeploymentVersion?.buildId ?? '')) {
      nextStatus = statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT;
    } else if (record.buildId === String(routing.rampingDeploymentVersion?.buildId ?? '')) {
      nextStatus = statuses.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING;
    } else if (nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT ||
      nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING) {
      nextStatus = statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING;
    } else if (nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED ||
      nextStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_UNSPECIFIED) {
      nextStatus = statuses.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE;
    }
    await this.workerDeploymentVersionLifecycle.reconcileRoutingState(
      record,
      nextStatus,
      info.drainageInfo as Record<string, unknown> | undefined,
      Number(routing.revisionNumber ?? 1),
    );
  }

  async workerDeploymentVersionInfoAsync(record: WorkerDeploymentVersionRecord): Promise<Record<string, any>> {
    const [deployment, pollers] = await Promise.all([
      this.deps.store.getWorkerDeployment(record.namespaceId, record.deploymentName),
      this.deps.store.listWorkerDeploymentPollers(record.namespaceId, record.deploymentName, record.buildId),
    ]);
    const info = workerDeploymentVersionInfoData(record);
    const deploymentInfo = deployment ? workerDeploymentInfoData(deployment) : {};
    const routing = workerDeploymentRoutingConfig({ ...deploymentInfo, name: record.deploymentName });
    const currentBuildId = String(routing.currentDeploymentVersion?.buildId ?? '');
    const rampingBuildId = String(routing.rampingDeploymentVersion?.buildId ?? '');
    let lifecycleState = await this.workerDeploymentVersionLifecycle?.stateFor(record);
    const statuses = temporal.api.enums.v1.WorkerDeploymentVersionStatus;
    const storedStatus = Number(info.status ?? statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED);
    const needsLifecycleState = lifecycleState !== undefined || record.buildId === currentBuildId ||
      record.buildId === rampingBuildId || pollers.length > 0 ||
      storedStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT ||
      storedStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING ||
      storedStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING ||
      storedStatus === statuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED;
    if (deployment && needsLifecycleState) {
      await this.reconcileWorkerDeploymentVersionLifecycle(record, deploymentInfo);
      lifecycleState = await this.workerDeploymentVersionLifecycle?.stateFor(record);
    }
    let versionStatus = Number(info.status ?? temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED);
    if (record.buildId === currentBuildId) {
      versionStatus = temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT;
    } else if (record.buildId === rampingBuildId) {
      versionStatus = temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING;
    } else if (lifecycleState) {
      versionStatus = lifecycleState.status;
    } else if (pollers.length > 0) {
      versionStatus = temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE;
    }
    const drainageInfo = lifecycleState?.drainageInfo ?? info.drainageInfo;
    return {
      ...info,
      version: workerDeploymentVersionString(record.deploymentName, record.buildId),
      deploymentName: record.deploymentName,
      deploymentVersion: { deploymentName: record.deploymentName, buildId: record.buildId },
      status: versionStatus,
      ...(drainageInfo ? { drainageInfo } : {}),
      createTime: info.createTime ?? timestamp(record.createdAt),
      taskQueueInfos: [...new Map(pollers.map(poller => [`${poller.taskQueue}\u0000${poller.taskQueueType}`, {
        taskQueue: poller.taskQueue,
        type: poller.taskQueueType,
      }])).values()],
    };
  }

  private async workerDeploymentVersionSummaryAsync(record: WorkerDeploymentVersionRecord): Promise<Record<string, any>> {
    const info = await this.workerDeploymentVersionInfoAsync(record);
    return {
      version: info.version,
      status: info.status,
      deploymentVersion: info.deploymentVersion,
      createTime: info.createTime,
      drainageStatus: info.drainageInfo?.status ?? temporal.api.enums.v1.VersionDrainageStatus.VERSION_DRAINAGE_STATUS_UNSPECIFIED,
      ...(info.drainageInfo ? { drainageInfo: info.drainageInfo } : {}),
      ...(info.currentSinceTime ? { currentSinceTime: info.currentSinceTime } : {}),
      ...(info.rampingSinceTime ? { rampingSinceTime: info.rampingSinceTime } : {}),
      ...(info.firstActivationTime ? { firstActivationTime: info.firstActivationTime } : {}),
      ...(info.lastCurrentTime ? { lastCurrentTime: info.lastCurrentTime } : {}),
      ...(info.lastDeactivationTime ? { lastDeactivationTime: info.lastDeactivationTime } : {}),
      ...(info.computeConfig ? { computeConfig: info.computeConfig } : {}),
      ...(info.computeStatus ? { computeStatus: info.computeStatus } : {}),
    };
  }

  private async workerDeploymentInfoAsync(record: WorkerDeploymentRecord): Promise<Record<string, any>> {
    const info = workerDeploymentInfoData(record);
    const versions = await this.deps.store.listWorkerDeploymentVersions(record.namespaceId, record.name);
    const versionSummaries = await mapLimit(versions, version => this.workerDeploymentVersionSummaryAsync(version));
    return {
      ...info,
      name: record.name,
      createTime: info.createTime ?? timestamp(record.createdAt),
      routingConfig: workerDeploymentRoutingConfig({ ...info, name: record.name }),
      versionSummaries,
      lastModifierIdentity: String(info.lastModifierIdentity ?? ''),
      managerIdentity: String(info.managerIdentity ?? ''),
      routingConfigUpdateState: temporal.api.enums.v1.RoutingConfigUpdateState.ROUTING_CONFIG_UPDATE_STATE_COMPLETED,
    };
  }

  async describeWorkerDeployment(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeWorkerDeploymentRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const record = await this.getWorkerDeploymentAsync(namespace.id, required(request.deploymentName, 'deploymentName'));
    return { workerDeploymentInfo: await this.workerDeploymentInfoAsync(record), conflictToken: workerDeploymentConflictToken(record) };
  }

  async describeWorkerDeploymentVersion(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeWorkerDeploymentVersionRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const legacyVersion = String(request.version ?? '');
    const { deploymentName, buildId } = legacyVersion
      ? workerDeploymentVersionFromLegacyString(legacyVersion)
      : workerDeploymentVersionKey(request);
    const version = await this.getWorkerDeploymentVersionAsync(namespace.id, deploymentName, buildId);
    const pollers = await this.deps.store.listWorkerDeploymentPollers(namespace.id, deploymentName, buildId);
    const taskKindsByQueueType: Record<number, NewTask['kind'][]> = {
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW]: ['workflow', 'workflow-query'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY]: ['activity'],
      [temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS]: ['nexus', 'nexus-cancel', 'nexus-handler-callback'],
    };
    const versionTaskQueues = [...new Map(pollers.map(poller => [`${poller.taskQueue}\u0000${poller.taskQueueType}`, {
      name: poller.taskQueue,
      type: poller.taskQueueType,
      ...(request.reportTaskQueueStats ? { statsByPriorityKey: {} } : {}),
    }])).values()];
    const responseTaskQueues = request.reportTaskQueueStats
      ? await mapLimit(versionTaskQueues, async taskQueue => {
        const taskKinds = taskKindsByQueueType[taskQueue.type];
        if (!taskKinds) {
          return {
            ...taskQueue,
            stats: { approximateBacklogCount: 0, approximateBacklogAge: durationSeconds(0), tasksAddRate: 0, tasksDispatchRate: 0 },
            statsByPriorityKey: {},
          };
        }
        const statsByPriorityKey = await this.deps.store.getTaskQueueStatsByPriority(
          namespace.id,
          taskQueue.name,
          taskKinds,
          Date.now(),
          30_000,
          async (task, workflow, transaction) => this.deps.canWorkerLeaseTaskAsync(
            namespace.id,
            task,
            workflow,
            {
              workerVersioningMode: temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED,
              deploymentName,
              buildId,
            },
            undefined,
            taskQueue.name,
            taskQueue.type,
            transaction,
          ),
        );
        const total = Object.values(statsByPriorityKey).reduce((stats, current) => ({
          approximateBacklogCount: stats.approximateBacklogCount + current.approximateBacklogCount,
          approximateBacklogAgeMs: Math.max(stats.approximateBacklogAgeMs, current.approximateBacklogAgeMs),
          tasksAddRate: stats.tasksAddRate + current.tasksAddRate,
          tasksDispatchRate: stats.tasksDispatchRate + current.tasksDispatchRate,
        }), { approximateBacklogCount: 0, approximateBacklogAgeMs: 0, tasksAddRate: 0, tasksDispatchRate: 0 });
        return {
          ...taskQueue,
          stats: {
            approximateBacklogCount: total.approximateBacklogCount,
            approximateBacklogAge: durationSeconds(total.approximateBacklogAgeMs),
            tasksAddRate: total.tasksAddRate,
            tasksDispatchRate: total.tasksDispatchRate,
          },
          statsByPriorityKey: Object.fromEntries(Object.entries(statsByPriorityKey).map(([priorityKey, stats]) => [
            priorityKey,
            {
              approximateBacklogCount: stats.approximateBacklogCount,
              approximateBacklogAge: durationSeconds(stats.approximateBacklogAgeMs),
              tasksAddRate: stats.tasksAddRate,
              tasksDispatchRate: stats.tasksDispatchRate,
            },
          ])),
        };
      })
      : versionTaskQueues;
    return { workerDeploymentVersionInfo: await this.workerDeploymentVersionInfoAsync(version), versionTaskQueues: responseTaskQueues };
  }

  async listWorkerDeployments(request: ApiRequest<Temporal.api.workflowservice.v1.IListWorkerDeploymentsRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const pageSize = boundedPageSize(request.pageSize);
    const requestIdentity = JSON.stringify(['ListWorkerDeployments', namespace.id]);
    const position = decodeWorkerDeploymentPageToken(request.nextPageToken, requestIdentity);
    let records: WorkerDeploymentRecord[];
    let hasMore: boolean;
    let nextCursor: WorkerDeploymentListCursor | undefined;
    if (position.cursor) {
      const page = await this.deps.store.listWorkerDeploymentsPage(namespace.id, pageSize, position.cursor);
      records = page.records;
      hasMore = page.hasMore;
      nextCursor = page.nextCursor;
    } else {
      const fetched = await this.deps.store.listWorkerDeployments(namespace.id, pageSize + 1, position.offset);
      hasMore = fetched.length > pageSize;
      records = fetched.slice(0, pageSize);
      if (hasMore && records.length) nextCursor = { deploymentName: records.at(-1)!.name };
    }
    const deployments = await mapLimit(records, async record => {
      const info = await this.workerDeploymentInfoAsync(record);
      const summaries = info.versionSummaries as Record<string, any>[];
      const latestVersionSummary = summaries[0];
      return {
        name: record.name,
        createTime: info.createTime,
        routingConfig: info.routingConfig,
        ...(latestVersionSummary ? { latestVersionSummary } : {}),
        ...(summaries.find(summary => summary.status === temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT)
          ? { currentVersionSummary: summaries.find(summary => summary.status === temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT) } : {}),
        ...(summaries.find(summary => summary.status === temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING)
          ? { rampingVersionSummary: summaries.find(summary => summary.status === temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING) } : {}),
      };
    });
    if (hasMore && !nextCursor) throw new Error('Worker Deployment page returned no cursor for its last record');
    const nextOffset = position.offset + records.length;
    return {
      workerDeployments: deployments,
      nextPageToken: hasMore
        ? encodeWorkerDeploymentPageToken({
          offset: nextOffset,
          ...(nextCursor ? { cursor: nextCursor } : {}),
        }, requestIdentity)
        : new Uint8Array(),
    };
  }

  private async commitWorkerDeploymentInfoAsync(
    record: WorkerDeploymentRecord,
    info: Record<string, any>,
  ): Promise<WorkerDeploymentRecord> {
    const updated: WorkerDeploymentRecord = {
      ...record,
      infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentInfo, info),
      conflictVersion: record.conflictVersion + 1,
    };
    if (!await this.deps.store.updateWorkerDeployment(updated, record.conflictVersion)) {
      throw new RpcError(status.ABORTED, `Worker Deployment ${record.name} changed during the update`);
    }
    return updated;
  }

  private async validateDeploymentVersionPollersAsync(
    namespaceId: string,
    deploymentName: string,
    buildId: string,
    expectedBuildId: string,
    request: {
      allowNoPollers?: boolean | null | undefined;
      ignoreMissingTaskQueues?: boolean | null | undefined;
    },
  ): Promise<void> {
    if (!buildId) return;
    const pollers = await this.deps.store.listWorkerDeploymentPollers(namespaceId, deploymentName, buildId);
    if (!pollers.length && !request.allowNoPollers) {
      throw new RpcError(status.FAILED_PRECONDITION, `Worker Deployment Version ${deploymentName}.${buildId} has no pollers`);
    }
    if (!expectedBuildId || expectedBuildId === buildId || request.ignoreMissingTaskQueues) return;
    const expectedQueues = await this.deps.store.listWorkerDeploymentPollers(namespaceId, deploymentName, expectedBuildId);
    const available = new Set(pollers.map(poller => `${poller.taskQueue}\u0000${poller.taskQueueType}`));
    const missing = [...new Set(expectedQueues.map(poller => `${poller.taskQueue}\u0000${poller.taskQueueType}`))]
      .filter(queue => !available.has(queue));
    if (missing.length) {
      throw new RpcError(status.FAILED_PRECONDITION, `Worker Deployment Version ${deploymentName}.${buildId} has not polled expected task queues: ${missing.map(value => value.split('\u0000')[0]).join(', ')}`);
    }
  }

  private async updateWorkerDeploymentVersionRoutingTimesAsync(
    namespaceId: string,
    deploymentName: string,
    oldCurrentBuildId: string,
    currentBuildId: string,
    oldRampingBuildId: string,
    rampingBuildId: string,
    oldRampingPercentage: number,
    rampingPercentage: number,
    now: number,
    routingRevision: number,
  ): Promise<void> {
    const versions = await this.deps.store.listWorkerDeploymentVersions(namespaceId, deploymentName);
    const pollerLists = await mapLimit(versions, version => this.deps.store.listWorkerDeploymentPollers(
      namespaceId, deploymentName, version.buildId,
    ));
    for (let index = 0; index < versions.length; index++) {
      const version = versions[index]!;
      const info = workerDeploymentVersionInfoData(version);
      const versionStatuses = temporal.api.enums.v1.WorkerDeploymentVersionStatus;
      const drainageStatuses = temporal.api.enums.v1.VersionDrainageStatus;
      const buildId = version.buildId;
      const wasRouted = buildId === oldCurrentBuildId || buildId === oldRampingBuildId;
      const isCurrent = buildId === currentBuildId;
      const isRamping = buildId === rampingBuildId;
      info.rampPercentage = isRamping ? rampingPercentage : 0;
      const routingChanged = (isCurrent && buildId !== oldCurrentBuildId) ||
        (isRamping && (buildId !== oldRampingBuildId || oldRampingPercentage !== rampingPercentage)) ||
        (buildId === oldCurrentBuildId && !isCurrent) ||
        (buildId === oldRampingBuildId && !isRamping);
      if (routingChanged) info.routingChangedTime = timestamp(now);
      if (isCurrent && buildId !== oldCurrentBuildId) {
        info.currentSinceTime = timestamp(now);
        info.lastCurrentTime = timestamp(now);
        info.firstActivationTime ??= timestamp(now);
        delete info.lastDeactivationTime;
      } else if (!isCurrent && buildId === oldCurrentBuildId) {
        delete info.currentSinceTime;
      }
      if (isRamping && buildId !== oldRampingBuildId) {
        info.rampingSinceTime = timestamp(now);
        info.firstActivationTime ??= timestamp(now);
        delete info.lastDeactivationTime;
      } else if (!isRamping && buildId === oldRampingBuildId) {
        delete info.rampingSinceTime;
      }
      if (wasRouted && !isCurrent && !isRamping) info.lastDeactivationTime = timestamp(now);
      if (isCurrent) {
        info.status = versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT;
        delete info.drainageInfo;
      } else if (isRamping) {
        info.status = versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING;
        delete info.drainageInfo;
      } else if (wasRouted && routingChanged) {
        info.status = versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING;
        info.drainageInfo = {
          status: drainageStatuses.VERSION_DRAINAGE_STATUS_DRAINING,
          lastChangedTime: timestamp(now),
          lastCheckedTime: timestamp(now),
        };
      } else if (info.status !== versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING &&
        info.status !== versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED && pollerLists[index]!.length) {
        info.status = versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE;
      }
      const updatedVersion = {
        ...version,
        infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentVersionInfo, info),
      };
      if (!await this.deps.store.updateWorkerDeploymentVersion(updatedVersion)) {
        throw new RpcError(status.ABORTED,
          `Worker Deployment Version ${deploymentName}.${buildId} changed while routing state was updated`);
      }
      await this.workerDeploymentVersionLifecycle?.updateRoutingState(
        updatedVersion,
        Number(info.status ?? versionStatuses.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE),
        info.drainageInfo as Record<string, unknown> | undefined,
        routingRevision,
      );
    }
  }

  async setWorkerDeploymentCurrentVersion(request: ApiRequest<Temporal.api.workflowservice.v1.ISetWorkerDeploymentCurrentVersionRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const deploymentName = required(request.deploymentName, 'deploymentName');
    const record = await this.getWorkerDeploymentAsync(namespace.id, deploymentName);
    const identity = String(request.identity ?? '');
    const info = workerDeploymentInfoData(record);
    const routing = workerDeploymentRoutingConfig({ ...info, name: deploymentName });
    const oldCurrentBuildId = String(routing.currentDeploymentVersion?.buildId ?? '');
    const oldRampingBuildId = String(routing.rampingDeploymentVersion?.buildId ?? '');
    const buildId = workerDeploymentBuildIdFromRequest(deploymentName, request);
    if (buildId === oldCurrentBuildId && String(info.lastModifierIdentity ?? '') === identity) {
      await this.syncWorkerDeploymentRoutingProjectionAsync(record);
      return {
        conflictToken: workerDeploymentConflictToken(record),
        previousVersion: oldCurrentBuildId ? workerDeploymentVersionString(deploymentName, oldCurrentBuildId) : '',
        ...(oldCurrentBuildId ? { previousDeploymentVersion: { deploymentName, buildId: oldCurrentBuildId } } : {}),
      };
    }
    assertWorkerDeploymentConflict(record, request.conflictToken as Uint8Array | undefined);
    if (buildId) await this.getWorkerDeploymentVersionAsync(namespace.id, deploymentName, buildId);
    assertWorkerDeploymentManager(record, identity);
    if (buildId && buildId !== oldCurrentBuildId) {
      await this.validateDeploymentVersionPollersAsync(namespace.id, deploymentName, buildId, oldCurrentBuildId, request);
    }
    const now = Date.now();
    const oldRampingPercentage = Number(routing.rampingVersionPercentage ?? 0);
    const promoteRamping = buildId === oldRampingBuildId && (Boolean(buildId) || oldRampingPercentage > 0);
    const newRampingBuildId = promoteRamping ? '' : oldRampingBuildId;
    const updatedInfo = {
      ...info,
      lastModifierIdentity: identity,
      routingConfig: {
        ...routing,
        ...(buildId ? { currentDeploymentVersion: { deploymentName, buildId } } : { currentDeploymentVersion: null }),
        currentVersion: buildId ? workerDeploymentVersionString(deploymentName, buildId) : '',
        currentVersionChangedTime: timestamp(now),
        ...(promoteRamping ? { rampingDeploymentVersion: null, rampingVersion: '', rampingVersionPercentage: 0,
          rampingVersionChangedTime: timestamp(now), rampingVersionPercentageChangedTime: timestamp(now) } : {}),
        revisionNumber: Number(routing.revisionNumber ?? 0) + 1,
      },
    };
    const updated = await this.commitWorkerDeploymentInfoAsync(record, updatedInfo);
    this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespace.id);
    this.deps.prometheusMetrics?.recordWorkerDeploymentRoutingCacheInvalidation();
    await this.updateWorkerDeploymentVersionRoutingTimesAsync(namespace.id, deploymentName, oldCurrentBuildId, buildId,
      oldRampingBuildId, newRampingBuildId, oldRampingPercentage,
      promoteRamping ? 0 : oldRampingPercentage, now,
      Number(updatedInfo.routingConfig.revisionNumber));
    await this.syncWorkerDeploymentRoutingProjectionAsync(updated);
    return {
      conflictToken: workerDeploymentConflictToken(updated),
      previousVersion: oldCurrentBuildId ? workerDeploymentVersionString(deploymentName, oldCurrentBuildId) : '',
      ...(oldCurrentBuildId ? { previousDeploymentVersion: { deploymentName, buildId: oldCurrentBuildId } } : {}),
    };
  }

  async setWorkerDeploymentRampingVersion(request: ApiRequest<Temporal.api.workflowservice.v1.ISetWorkerDeploymentRampingVersionRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const deploymentName = required(request.deploymentName, 'deploymentName');
    const record = await this.getWorkerDeploymentAsync(namespace.id, deploymentName);
    const identity = String(request.identity ?? '');
    const info = workerDeploymentInfoData(record);
    const routing = workerDeploymentRoutingConfig({ ...info, name: deploymentName });
    const oldCurrentBuildId = String(routing.currentDeploymentVersion?.buildId ?? '');
    const oldRampingBuildId = String(routing.rampingDeploymentVersion?.buildId ?? '');
    const buildId = workerDeploymentBuildIdFromRequest(deploymentName, request);
    const percentage = Number(request.percentage ?? 0);
    if (buildId === oldRampingBuildId && percentage === Number(routing.rampingVersionPercentage ?? 0) &&
      String(info.lastModifierIdentity ?? '') === identity) {
      await this.syncWorkerDeploymentRoutingProjectionAsync(record);
      return {
        conflictToken: workerDeploymentConflictToken(record),
        previousVersion: buildId ? workerDeploymentVersionString(deploymentName, buildId) : '',
        previousPercentage: percentage,
        ...(buildId ? { previousDeploymentVersion: { deploymentName, buildId } } : {}),
      };
    }
    assertWorkerDeploymentConflict(record, request.conflictToken as Uint8Array | undefined);
    if (!Number.isFinite(percentage) || percentage < 0 || percentage > 100) {
      throw new RpcError(status.INVALID_ARGUMENT, 'percentage must be between 0 and 100');
    }
    if (buildId === oldCurrentBuildId && (Boolean(buildId) || percentage > 0)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Current and ramping versions must be different');
    }
    if (buildId) await this.getWorkerDeploymentVersionAsync(namespace.id, deploymentName, buildId);
    assertWorkerDeploymentManager(record, identity);
    if (buildId && buildId !== oldRampingBuildId) {
      await this.validateDeploymentVersionPollersAsync(namespace.id, deploymentName, buildId, oldCurrentBuildId, request);
    }
    const now = Date.now();
    const oldRampingPercentage = Number(routing.rampingVersionPercentage ?? 0);
    const oldHasRampingTarget = Boolean(oldRampingBuildId) || oldRampingPercentage > 0;
    const hasRampingTarget = Boolean(buildId) || percentage > 0;
    const changedVersion = buildId !== oldRampingBuildId || oldHasRampingTarget !== hasRampingTarget;
    const updatedInfo = {
      ...info,
      lastModifierIdentity: identity,
      routingConfig: {
        ...routing,
        ...(buildId ? { rampingDeploymentVersion: { deploymentName, buildId } } : { rampingDeploymentVersion: null }),
        rampingVersion: buildId ? workerDeploymentVersionString(deploymentName, buildId) : '',
        rampingVersionPercentage: percentage,
        ...(changedVersion ? { rampingVersionChangedTime: timestamp(now) } : {}),
        rampingVersionPercentageChangedTime: timestamp(now),
        revisionNumber: Number(routing.revisionNumber ?? 0) + 1,
      },
    };
    const updated = await this.commitWorkerDeploymentInfoAsync(record, updatedInfo);
    this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespace.id);
    this.deps.prometheusMetrics?.recordWorkerDeploymentRoutingCacheInvalidation();
    await this.updateWorkerDeploymentVersionRoutingTimesAsync(namespace.id, deploymentName, oldCurrentBuildId, oldCurrentBuildId,
      oldRampingBuildId, buildId, oldRampingPercentage, percentage, now,
      Number(updatedInfo.routingConfig.revisionNumber));
    await this.syncWorkerDeploymentRoutingProjectionAsync(updated);
    return {
      conflictToken: workerDeploymentConflictToken(updated),
      previousVersion: oldRampingBuildId ? workerDeploymentVersionString(deploymentName, oldRampingBuildId) : '',
      previousPercentage: oldRampingPercentage,
      ...(oldRampingBuildId ? { previousDeploymentVersion: { deploymentName, buildId: oldRampingBuildId } } : {}),
    };
  }

  async deleteWorkerDeployment(request: ApiRequest<Temporal.api.workflowservice.v1.IDeleteWorkerDeploymentRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const name = required(request.deploymentName, 'deploymentName');
    const record = await this.getWorkerDeploymentAsync(namespace.id, name);
    assertWorkerDeploymentManager(record, String(request.identity ?? ''));
    const info = workerDeploymentInfoData(record);
    const routing = workerDeploymentRoutingConfig({ ...info, name });
    if (routing.currentDeploymentVersion?.buildId || routing.rampingDeploymentVersion?.buildId ||
      Number(routing.rampingVersionPercentage ?? 0) > 0) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Clear the Current and Ramping versions before deleting a Worker Deployment');
    }
    const pollers = await this.workerDeploymentPollersForDeploymentAsync(namespace.id, name);
    await this.syncWorkerDeploymentTaskQueueProjectionAsync(namespace.id, name, pollers, {
      removeDeployment: true,
    });
    if (await this.deps.store.deleteWorkerDeployment(namespace.id, name)) {
      this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespace.id);
      this.deps.prometheusMetrics?.recordWorkerDeploymentRoutingCacheInvalidation();
    }
    return {};
  }

  async deleteWorkerDeploymentVersion(request: ApiRequest<Temporal.api.workflowservice.v1.IDeleteWorkerDeploymentVersionRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const { deploymentName, buildId } = workerDeploymentVersionKey(request);
    const deployment = await this.getWorkerDeploymentAsync(namespace.id, deploymentName);
    const routing = workerDeploymentRoutingConfig({ ...workerDeploymentInfoData(deployment), name: deploymentName });
    if (routing.currentDeploymentVersion?.buildId === buildId || routing.rampingDeploymentVersion?.buildId === buildId) {
      const version = workerDeploymentVersionString(deploymentName, buildId);
      throw new RpcError(status.FAILED_PRECONDITION,
        `version '${version}' cannot be deleted since it is current or ramping`);
    }
    const version = await this.deps.store.getWorkerDeploymentVersion(namespace.id, deploymentName, buildId);
    if (!version) {
      assertWorkerDeploymentManager(deployment, String(request.identity ?? ''));
      const pollers = await this.deps.store.listWorkerDeploymentPollers(namespace.id, deploymentName, buildId);
      await this.syncWorkerDeploymentTaskQueueProjectionAsync(namespace.id, deploymentName, pollers, {
        upsertBuildIds: [],
        forgetBuildIds: [buildId],
      });
      await this.deps.store.deleteWorkerDeploymentVersion(namespace.id, deploymentName, buildId);
      this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespace.id);
      this.deps.prometheusMetrics?.recordWorkerDeploymentRoutingCacheInvalidation();
      await this.workerDeploymentVersionLifecycle?.deleteVersion({ namespaceId: namespace.id, deploymentName, buildId });
      return {};
    }
    assertWorkerDeploymentManager(deployment, String(request.identity ?? ''));
    const versionInfo = await this.workerDeploymentVersionInfoAsync(version);
    if (!request.skipDrainage && Number(versionInfo.drainageInfo?.status ?? 0) ===
      temporal.api.enums.v1.VersionDrainageStatus.VERSION_DRAINAGE_STATUS_DRAINING) {
      const versionName = workerDeploymentVersionString(deploymentName, buildId);
      throw new RpcError(status.FAILED_PRECONDITION,
        `version '${versionName}' cannot be deleted since it is draining`);
    }
    const pollers = await this.deps.store.listWorkerDeploymentPollers(namespace.id, deploymentName, buildId);
    if (pollers.some(poller => poller.lastPollTime >= Date.now() - taskQueuePollerHistoryTtlMs)) {
      const versionName = workerDeploymentVersionString(deploymentName, buildId);
      throw new RpcError(status.FAILED_PRECONDITION,
        `version '${versionName}' cannot be deleted since it has active pollers`);
    }
    await this.syncWorkerDeploymentTaskQueueProjectionAsync(namespace.id, deploymentName, pollers, {
      upsertBuildIds: [],
      forgetBuildIds: [buildId],
    });
    await this.deps.store.deleteWorkerDeploymentVersion(namespace.id, deploymentName, buildId);
    this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespace.id);
    this.deps.prometheusMetrics?.recordWorkerDeploymentRoutingCacheInvalidation();
    await this.workerDeploymentVersionLifecycle?.deleteVersion(version);
    return {};
  }

  async updateWorkerDeploymentVersionMetadata(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkerDeploymentVersionMetadataRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const { deploymentName, buildId } = workerDeploymentVersionKey(request);
    const record = await this.getWorkerDeploymentVersionAsync(namespace.id, deploymentName, buildId);
    const info = workerDeploymentVersionInfoData(record);
    const entries = { ...((info.metadata?.entries ?? {}) as Record<string, any>) };
    for (const [key, value] of Object.entries(request.upsertEntries ?? {})) entries[key] = value;
    for (const key of (request.removeEntries ?? []) as string[]) delete entries[key];
    info.metadata = { entries };
    await this.deps.store.updateWorkerDeploymentVersion({ ...record, infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentVersionInfo, info) });
    return {};
  }

  private async syncWorkerDeploymentTaskQueueProjectionAsync(
    namespaceId: string,
    deploymentName: string,
    pollers: WorkerDeploymentPollerRecord[],
    options: {
      routingConfig?: Uint8Array;
      upsertBuildIds?: string[];
      forgetBuildIds?: string[];
      removeDeployment?: boolean;
    } = {},
  ): Promise<void> {
    const matchingClient = this.deps.matchingClient;
    if (!matchingClient?.syncWorkerDeploymentTaskQueueData) return;
    const sync = matchingClient.syncWorkerDeploymentTaskQueueData.bind(matchingClient);
    const groups = workerDeploymentPollerGroups(pollers);
    if (!groups.length) return;
    try {
      await mapLimit(groups, async group => {
        await sync({
          namespaceId,
          taskQueue: group.taskQueue,
          taskQueueType: group.taskQueueType,
          deploymentName,
          ...(options.routingConfig ? { routingConfig: options.routingConfig } : {}),
          upsertBuildIds: options.upsertBuildIds ?? group.buildIds,
          forgetBuildIds: options.forgetBuildIds ?? [],
          removeDeployment: options.removeDeployment ?? false,
        });
        for (const buildId of group.buildIds) {
          const key = JSON.stringify([namespaceId, group.taskQueue, group.taskQueueType, deploymentName, buildId]);
          if (options.removeDeployment || options.forgetBuildIds?.includes(buildId)) {
            this.workerDeploymentTaskQueueProjectionSyncs.delete(key);
            continue;
          }
          if (this.workerDeploymentTaskQueueProjectionSyncs.size >= 50_000) {
            const oldest = this.workerDeploymentTaskQueueProjectionSyncs.keys().next().value as string | undefined;
            if (oldest) this.workerDeploymentTaskQueueProjectionSyncs.delete(oldest);
          }
          this.workerDeploymentTaskQueueProjectionSyncs.set(key, monotonicNow());
        }
      });
    } finally {
      this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespaceId);
    }
  }

  private async workerDeploymentPollersForDeploymentAsync(
    namespaceId: string,
    deploymentName: string,
  ): Promise<WorkerDeploymentPollerRecord[]> {
    const versions = await this.deps.store.listWorkerDeploymentVersions(namespaceId, deploymentName);
    const pollers = await mapLimit(versions, version =>
      this.deps.store.listWorkerDeploymentPollers(namespaceId, deploymentName, version.buildId));
    return pollers.flat();
  }

  private async syncWorkerDeploymentRoutingProjectionAsync(deployment: WorkerDeploymentRecord): Promise<void> {
    const pollers = await this.workerDeploymentPollersForDeploymentAsync(deployment.namespaceId, deployment.name);
    if (!pollers.length) return;
    const info = workerDeploymentInfoData(deployment);
    const routingConfig = encodeMessage(temporal.api.deployment.v1.RoutingConfig,
      workerDeploymentRoutingConfig({ ...info, name: deployment.name }));
    await this.syncWorkerDeploymentTaskQueueProjectionAsync(
      deployment.namespaceId, deployment.name, pollers, { routingConfig },
    );
  }

  async backfillWorkerDeploymentTaskQueueProjectionsAsync(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
  ): Promise<boolean> {
    const sync = this.deps.matchingClient?.syncWorkerDeploymentTaskQueueData;
    if (!sync) return false;
    const key = JSON.stringify([namespaceId, taskQueue, taskQueueType]);
    const lastBackfill = this.workerDeploymentTaskQueueProjectionBackfills.get(key);
    if (lastBackfill !== undefined && monotonicNow() - lastBackfill < 60 * 60_000) return false;

    const deploymentCount = await this.deps.store.countWorkerDeployments(namespaceId);
    let listed = 0;
    let cursor: WorkerDeploymentListCursor | undefined;
    while (listed < deploymentCount) {
      const pageSize = Math.min(1000, deploymentCount - listed);
      const page = await this.deps.store.listWorkerDeploymentsPage(namespaceId, pageSize, cursor);
      for (const deployment of page.records) {
        const pollers = (await this.workerDeploymentPollersForDeploymentAsync(namespaceId, deployment.name))
          .filter(poller => poller.taskQueue === taskQueue && poller.taskQueueType === taskQueueType);
        if (!pollers.length) continue;
        const info = workerDeploymentInfoData(deployment);
        const routingConfig = encodeMessage(temporal.api.deployment.v1.RoutingConfig,
          workerDeploymentRoutingConfig({ ...info, name: deployment.name }));
        await this.syncWorkerDeploymentTaskQueueProjectionAsync(
          namespaceId, deployment.name, pollers, { routingConfig },
        );
      }
      listed += page.records.length;
      if (!page.hasMore) break;
      if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
      cursor = page.nextCursor;
    }

    if (this.workerDeploymentTaskQueueProjectionBackfills.size >= 50_000) {
      const oldest = this.workerDeploymentTaskQueueProjectionBackfills.keys().next().value as string | undefined;
      if (oldest) this.workerDeploymentTaskQueueProjectionBackfills.delete(oldest);
    }
    this.workerDeploymentTaskQueueProjectionBackfills.set(key, monotonicNow());
    return true;
  }

  async updateWorkerDeploymentVersionComputeConfig(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkerDeploymentVersionComputeConfigRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const { deploymentName, buildId } = workerDeploymentVersionKey(request);
    const record = await this.getWorkerDeploymentVersionAsync(namespace.id, deploymentName, buildId);
    const info = workerDeploymentVersionInfoData(record);
    const computeConfig = computeConfigWithUpdates(
      (info.computeConfig ?? {}) as Record<string, any>,
      (request.computeConfigScalingGroups ?? {}) as Record<string, any>,
      (request.removeComputeConfigScalingGroups ?? []) as string[],
    );
    await this.deps.validateWorkerComputeConfig(computeConfig, {
      namespaceId: namespace.id,
      namespaceName: namespace.name,
      deploymentName,
      buildId,
    });
    info.computeConfig = computeConfig;
    await this.deps.store.updateWorkerDeploymentVersion({ ...record, infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentVersionInfo, info) });
    return {};
  }

  async validateWorkerDeploymentVersionComputeConfig(request: ApiRequest<Temporal.api.workflowservice.v1.IValidateWorkerDeploymentVersionComputeConfigRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const { deploymentName, buildId } = workerDeploymentVersionKey(request);
    const existing = await this.deps.store.getWorkerDeploymentVersion(namespace.id, deploymentName, buildId);
    const original = existing ? workerDeploymentVersionInfoData(existing).computeConfig ?? {} : {};
    const computeConfig = computeConfigWithUpdates(original as Record<string, any>,
      (request.computeConfigScalingGroups ?? {}) as Record<string, any>,
      (request.removeComputeConfigScalingGroups ?? []) as string[]);
    await this.deps.validateWorkerComputeConfig(computeConfig, {
      namespaceId: namespace.id,
      namespaceName: namespace.name,
      deploymentName,
      buildId,
    });
    return {};
  }

  async setWorkerDeploymentManager(request: ApiRequest<Temporal.api.workflowservice.v1.ISetWorkerDeploymentManagerRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const name = required(request.deploymentName, 'deploymentName');
    const record = await this.getWorkerDeploymentAsync(namespace.id, name);
    const info = workerDeploymentInfoData(record);
    const identity = required(request.identity, 'identity');
    const previousManagerIdentity = String(info.managerIdentity ?? '');
    let managerIdentity: string;
    const selectedManagerIdentity = request.newManagerIdentity ??
      (Object.hasOwn(request, 'self') ? 'self' : Object.hasOwn(request, 'managerIdentity') ? 'managerIdentity' : undefined);
    if (selectedManagerIdentity === 'self') managerIdentity = request.self === true ? identity : '';
    else if (selectedManagerIdentity === 'managerIdentity') {
      managerIdentity = String(request.managerIdentity ?? '');
    } else {
      throw new RpcError(status.INVALID_ARGUMENT, 'managerIdentity or self is required');
    }
    if (previousManagerIdentity === managerIdentity && String(info.lastModifierIdentity ?? '') === identity) {
      return { conflictToken: workerDeploymentConflictToken(record), previousManagerIdentity };
    }
    assertWorkerDeploymentConflict(record, request.conflictToken as Uint8Array | undefined);
    const updated = await this.commitWorkerDeploymentInfoAsync(record, {
      ...info,
      managerIdentity,
      lastModifierIdentity: identity,
    });
    return { conflictToken: workerDeploymentConflictToken(updated), previousManagerIdentity };
  }

  async observeWorkerDeploymentPoller(
    namespaceId: string,
    deploymentOptions: WorkerDeploymentOptions | null | undefined,
    taskQueue: string,
    taskQueueType: number,
    identity: string,
    workerInstanceKey: string,
  ): Promise<void> {
    if (Number(deploymentOptions?.workerVersioningMode ?? 0) !== temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED) return;
    const deploymentName = validateWorkerDeploymentName(
      required(deploymentOptions?.deploymentName, 'deploymentOptions.deploymentName'),
    );
    const buildId = validateWorkerDeploymentBuildId(
      required(deploymentOptions?.buildId, 'deploymentOptions.buildId'),
    );
    let deployment = await this.deps.store.getWorkerDeployment(namespaceId, deploymentName);
    if (!deployment) {
      const now = Date.now();
      await this.deps.store.createWorkerDeployment({
        namespaceId,
        name: deploymentName,
        infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentInfo,
          newWorkerDeploymentInfo(deploymentName, now)),
        conflictVersion: 1,
        createRequestId: '',
        createdAt: now,
      });
      deployment = await this.deps.store.getWorkerDeployment(namespaceId, deploymentName);
    }
    if (!deployment) throw new RpcError(status.INTERNAL, `Worker Deployment ${deploymentName} could not be initialized`);
    let version = await this.deps.store.getWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
    if (!version) {
      const now = Date.now();
      await this.deps.store.createWorkerDeploymentVersion({
        namespaceId,
        deploymentName,
        buildId,
        infoData: encodeMessage(temporal.api.deployment.v1.WorkerDeploymentVersionInfo, {
          version: workerDeploymentVersionString(deploymentName, buildId),
          deploymentName,
          deploymentVersion: { deploymentName, buildId },
          status: temporal.api.enums.v1.WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE,
          createTime: timestamp(now),
          rampPercentage: 0,
        }),
        createRequestId: '',
        createdAt: now,
      });
      version = await this.deps.store.getWorkerDeploymentVersion(namespaceId, deploymentName, buildId);
    }
    if (!version) throw new RpcError(status.INTERNAL, `Worker Deployment Version ${deploymentName}.${buildId} could not be initialized`);
    const poller: WorkerDeploymentPollerRecord = {
      namespaceId,
      deploymentName,
      buildId,
      taskQueue,
      taskQueueType,
      identity,
      workerInstanceKey: workerInstanceKey || identity || randomUUID(),
      lastPollTime: Date.now(),
    };
    await this.deps.store.observeWorkerDeploymentPoller(poller);
    const projectionKey = JSON.stringify([namespaceId, taskQueue, taskQueueType, deploymentName, buildId]);
    const lastProjectionSync = this.workerDeploymentTaskQueueProjectionSyncs.get(projectionKey);
    if (this.deps.matchingClient?.syncWorkerDeploymentTaskQueueData &&
      (lastProjectionSync === undefined || monotonicNow() - lastProjectionSync > 60 * 60_000)) {
      const deploymentInfo = workerDeploymentInfoData(deployment);
      const routingConfig = encodeMessage(temporal.api.deployment.v1.RoutingConfig,
        workerDeploymentRoutingConfig({ ...deploymentInfo, name: deploymentName }));
      try {
        await this.syncWorkerDeploymentTaskQueueProjectionAsync(namespaceId, deploymentName, [poller], {
          routingConfig,
          upsertBuildIds: [buildId],
        });
      } finally {
        this.deps.workerDeploymentRoutingInfoCache.invalidateNamespace(namespaceId);
        this.deps.prometheusMetrics?.recordWorkerDeploymentRoutingCacheInvalidation();
      }
    }
    await this.reconcileWorkerDeploymentVersionLifecycle(version, workerDeploymentInfoData(deployment));
  }
}
