/**
 * Internal History RPCs called by other services (historyHandlers/matchingHandlers targets): Matching poll
 * preparation, task-candidate evaluation and task starts (RecordWorkflowTaskStarted, RecordActivityTaskStarted
 * including CHASM activities, RecordNexusTaskStarted), speculative workflow-task polls, Matching task snapshots and
 * sync, replication snapshots, task-queue user-data replication, worker-poll tracking and cancellation, frontend and
 * cluster membership, and worker-controller signals.
 *
 * State: owns no authoritative state. Everything it reads or mutates lives on TemporalWorkflowService and is
 * reached through the host (see WorkflowServiceHost); calls to other components also go through the host, i.e.
 * through the service's delegating methods. It keeps bounded process-local cursors for bad-binary scans and
 * coalesces repeated sticky-workflow scans.
 * Mutates the service's matchingWorkerPollGenerations and activeMatchingWorkerPolls maps.
 *
 * Ordering: a task start is committed by the store's start*TaskAndAppendHistory, which builds the started event
 * inside its task-start transaction; a start whose lease changed meanwhile fails instead of starting the task twice.
 */
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { Metadata, status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import { decodeChasmNamespaceReplicationSnapshot } from '../../persistence/chasm-replication.js';
import { compareStringsOrdinal } from '../../string-order.js';
import type {
  ActivityExecutionPrincipalRecord,
  LeasedTask,
  MatchingTaskDropReason,
  MatchingTaskKind,
  MatchingTaskSnapshot,
  NewTask,
  NamespaceRecord,
  WorkflowKey,
  WorkflowRecord,
} from '../../domain.js';
import type {
  AsyncTaskEligibility,
  AsyncTaskStartTransactionContext,
  HistoryTaskQueueRecord,
} from '../../persistence/store.js';
import {
  durationMilliseconds,
  eventAttributes,
  historyEventId,
  historyEventVersionNumber,
  timestamp,
  workflowTaskHistoryState,
} from '../events.js';
import { RpcError, type RpcRequest } from '../../transport/grpc.js';
import type { Int64Like } from '../../transport/proto-types.js';
import type {
  ActivityTaskPollRequest,
  CancelOutstandingPollRequest,
  CancelOutstandingWorkerPollsRequest,
  MatchingPollActivityTaskQueueRequest,
  MatchingPollNexusTaskQueueRequest,
  MatchingPollRequest,
  MatchingPollWorkflowTaskQueueRequest,
  NexusTaskPollRequest,
  SyncTaskQueueTaskRequest,
  TaskPollRequest,
  WorkflowTaskPollRequest,
} from '../../matching/matching-rpc-types.js';
import { historyServiceDefinition } from '../../transport/proto-service.js';
import { required, taskTokenBytes, taskTokenString } from '../workflow-service-helpers.js';
import { workerDeploymentPollOptions, workerVersionStampFromCapabilities } from '../deployments/worker-deployment-records.js';
import type { ChasmActivityState } from '../../chasm/activity.js';
import { parseChasmActivityTaskId, taskIdFromChasmActivityTaskToken } from '../../matching/chasm-activity-task.js';
import { workflowAutoResetPointsFromHistory } from '../workflow-versioning-search-attributes.js';
import {
  toMatchingActivityTaskQueueResponse,
  toMatchingNexusTaskQueueResponse,
  toMatchingWorkflowTaskQueueResponse,
} from '../../matching/matching-protocol.js';
import {
  type ActiveMatchingWorkerPoll,
  historyState,
  isWorkerNexusTaskKind,
  standaloneActivityWorkflowType,
} from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that InternalHistoryRpcs uses; see WorkflowServiceHost. */
export type InternalHistoryRpcsHost = Pick<WorkflowServiceHost,
  | 'activeMatchingWorkerPolls' | 'activityChasmCoordinator' | 'activityLeaseDuration'
  | 'activityOptionsForAsync' | 'activityTaskPollResponse' | 'assertWorkflowShardOwnership' | 'asyncStore'
  | 'buildActivityTaskStartedEventAsync' | 'buildWorkflowTaskStartedEventAsync' | 'canWorkerLeaseTaskAsync'
  | 'clusterName' | 'deployments' | 'key' | 'leaseSpeculativeWorkflowTask' | 'matchingService'
  | 'matchingTaskQueue' | 'matchingWorkerPollGenerations' | 'nexus' | 'observeTaskQueuePoller'
  | 'observeWorkerBuildIdPoller' | 'pendingChildExecutions' | 'pollActivityTaskQueue' | 'pollNexusTaskQueue'
  | 'pollWorkflowTaskQueue' | 'prometheusMetrics' | 'requireNamespaceByIdAsync' | 'resetWorkflowExecution'
  | 'routedOperation' | 'sameWorkerDeploymentTarget' | 'searchAttributeProjectionLimitsForNamespaceId'
  | 'standaloneActivityWorkflowId' | 'workerBuildIdPollOptions' | 'workerCanStartSessionActivity'
  | 'workerCanStartWorkflowSessionTask' | 'workerControllerTaskAddedHandler'
  | 'workerSessionInfoForPollRequest' | 'workflowDeploymentTargetAsync' | 'workflowRules'
  | 'workflowTaskCompletionPaginationConfigProvider' | 'workflowTaskPollResponse' | 'workflowVersioningState'
>;

/*
 * Requests of the internal `server.api.historyservice.v1.HistoryService` methods served here; their protobuf
 * definitions live in src/transport/proto-service.ts. Any field may be absent or null after decoding, and int64
 * fields are Long after a gRPC hop and numbers or strings when built in process.
 */
type WorkflowExecutionMessage = Temporal.api.common.v1.IWorkflowExecution;

function hasDecodedRequestField(request: object, field: string, value: unknown): boolean {
  return Object.hasOwn(request, field) && value !== undefined && value !== null;
}

interface RegisterFrontendHostRequest {
  hostId?: string | null;
  serviceAddress?: string | null;
  leaseUntil?: Int64Like | null;
}

interface CountActiveFrontendHostsRequest {
  now?: Int64Like | null;
}

/** RemoveFrontendHostRequest and RemoveClusterServiceMemberRequest. */
interface RemoveHostRequest {
  hostId?: string | null;
}

interface RegisterClusterServiceMemberRequest {
  hostId?: string | null;
  role?: string | null;
  rpcAddress?: string | null;
  rpcPort?: number | null;
  sessionStartedAt?: Int64Like | null;
  lastHeartbeatAt?: Int64Like | null;
  leaseUntil?: Int64Like | null;
}

interface SignalWorkerControllerTaskAddedRequest {
  namespaceId?: string | null;
  businessId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  availableAt?: Int64Like | null;
}

interface GetPollerScalingStatsRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  workerInstanceKey?: string | null;
  identity?: string | null;
  targetPollers?: number | null;
  recordTargetPoller?: boolean | null;
}

interface PrepareMatchingPollRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  pollerId?: string | null;
  /** The frontend poll request (workflow, activity or Nexus), JSON-encoded. */
  pollRequestJson?: string | null;
}

interface EvaluateMatchingTaskCandidatesRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  taskQueueType?: number | null;
  kind?: string | null;
  pollRequestJson?: string | null;
  /** The candidate `LeasedTask`s, JSON-encoded. */
  candidatesJson?: string | null;
}

interface ListMatchingTaskSnapshotsRequest {
  afterTaskId?: string | null;
  pageSize?: number | null;
}

interface ApplyReplicationSnapshotRequest {
  senderClusterName?: string | null;
  snapshotJson?: string | null;
  snapshotSequence?: Int64Like | null;
}

interface QueueTaskQueueUserDataReplicationRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  sourceVersion?: Int64Like | null;
  dataBase64?: string | null;
}

interface PollSpeculativeWorkflowTaskRequest {
  namespaceId?: string | null;
  taskQueue?: string | null;
  /** The frontend `PollWorkflowTaskQueueRequest`, JSON-encoded. */
  pollRequestJson?: string | null;
  workflowExecution?: WorkflowExecutionMessage | null;
}

/** Fields shared by the RecordWorkflowTaskStarted, RecordActivityTaskStarted and RecordNexusTaskStarted requests. */
interface RecordTaskStartedRequest {
  namespaceId?: string | null;
  workflowExecution?: WorkflowExecutionMessage | null;
  scheduledEventId?: Int64Like | null;
  requestId?: string | null;
  taskToken?: Uint8Array | null;
  taskId?: string | null;
  attempt?: number | null;
  leaseUntil?: Int64Like | null;
  taskRevision?: Int64Like | null;
}

interface RecordWorkflowTaskStartedRequest extends RecordTaskStartedRequest {
  pollRequest?: WorkflowTaskPollRequest | null;
}

interface RecordActivityTaskStartedRequest extends RecordTaskStartedRequest {
  pollRequest?: ActivityTaskPollRequest | null;
  /** From the request, or else the principal the frontend attached to the call's metadata. */
  resolvedPrincipal?: Temporal.api.common.v1.IResolvedPrincipal | ActivityExecutionPrincipalRecord | null;
}

interface RecordNexusTaskStartedRequest extends RecordTaskStartedRequest {
  pollRequest?: NexusTaskPollRequest | null;
  taskKind?: string | null;
}

interface BadBinaryWorkflowTaskBatch {
  key: string;
  cursor: { afterTaskId?: string; revision: number };
  revision: number;
  tasks: HistoryTaskQueueRecord[];
  hasMore: boolean;
}

interface StickyWorkflowTaskScanState {
  lastCompletedAt: number;
  nextPageToken?: string;
  inFlight?: Promise<void>;
}

const badBinaryWorkflowTaskScanBatchSize = 100;
const stickyWorkflowTaskScanIntervalMs = 250;
const workflowTaskScanStateLimit = 4_096;

export class InternalHistoryRpcs {
  private readonly badBinaryTaskScanCursors = new Map<string, { afterTaskId?: string; revision: number }>();
  private readonly stickyWorkflowTaskScans = new Map<string, StickyWorkflowTaskScanState>();

  constructor(private readonly host: InternalHistoryRpcsHost) {}

  async syncMatchingTask(request: SyncTaskQueueTaskRequest): Promise<Record<string, never>> {
    if (!this.host.matchingTaskQueue) throw new RpcError(status.FAILED_PRECONDITION, 'Matching task storage is not configured');
    const payload = request.payload instanceof Uint8Array ? Buffer.from(request.payload) : Buffer.from(String(request.payload ?? ''), 'base64');
    if (payload.byteLength > 1024 * 1024) throw new RpcError(status.INVALID_ARGUMENT, 'Matching task payload is too large');
    let snapshot: MatchingTaskSnapshot;
    try {
      snapshot = JSON.parse(payload.toString('utf8')) as MatchingTaskSnapshot;
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, 'Matching task payload is not valid JSON');
    }
    try {
      const outcome = await this.host.matchingTaskQueue.applySnapshot(snapshot);
      if (outcome.added) {
        const behaviors = temporal.api.enums.v1.VersioningBehavior as unknown as Record<string, string | number>;
        const versioningBehaviorValue = snapshot.versioningBehavior === undefined ? undefined
          : Object.entries(behaviors).find(([name, candidate]) =>
            !/^\d+$/.test(name) && candidate === snapshot.versioningBehavior)?.[0];
        this.host.prometheusMetrics?.recordMatchingTaskAdded({
          namespaceId: snapshot.pollNamespaceId,
          taskQueue: snapshot.taskQueue,
          taskAddResult: 'backlog',
          forwarded: false,
          versioningBehavior: versioningBehaviorValue ?? '_unknown_',
        });
      }
    } catch (error) {
      throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : 'Matching task snapshot is invalid');
    }
    return {};
  }

  async registerFrontendHost(request: RegisterFrontendHostRequest): Promise<Record<string, never>> {
    const hostId = required(request.hostId, 'hostId');
    const serviceAddress = required(request.serviceAddress, 'serviceAddress');
    const leaseUntil = Number(request.leaseUntil);
    if (!Number.isSafeInteger(leaseUntil) || leaseUntil <= Date.now()) {
      throw new RpcError(status.INVALID_ARGUMENT, 'leaseUntil must be a future timestamp in milliseconds');
    }
    await this.host.asyncStore.upsertFrontendHost({ hostId, serviceAddress, leaseUntil });
    return {};
  }

  async countActiveFrontendHosts(request: CountActiveFrontendHostsRequest): Promise<{ count: number }> {
    const now = hasDecodedRequestField(request, 'now', request.now) ? Number(request.now) : Date.now();
    if (!Number.isSafeInteger(now) || now < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'now must be a non-negative timestamp in milliseconds');
    }
    const count = await this.host.asyncStore.countActiveFrontendHosts(now);
    if (count > 2_147_483_647) throw new RpcError(status.RESOURCE_EXHAUSTED, 'Frontend host count exceeds int32 range');
    return { count };
  }

  async removeFrontendHost(request: RemoveHostRequest): Promise<Record<string, never>> {
    const hostId = required(request.hostId, 'hostId');
    await this.host.asyncStore.removeFrontendHost(hostId);
    return {};
  }

  async registerClusterServiceMember(request: RegisterClusterServiceMemberRequest): Promise<Record<string, never>> {
    const hostId = required(request.hostId, 'hostId');
    const role = required(request.role, 'role');
    if (!['frontend', 'history', 'matching', 'worker'].includes(role)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'role must be frontend, history, matching, or worker');
    }
    const rpcAddress = required(request.rpcAddress, 'rpcAddress');
    const rpcPort = Number(request.rpcPort);
    const sessionStartedAt = Number(request.sessionStartedAt);
    const lastHeartbeatAt = Number(request.lastHeartbeatAt);
    const leaseUntil = Number(request.leaseUntil);
    if (!Number.isSafeInteger(rpcPort) || rpcPort < 0 || rpcPort > 65_535 ||
      !Number.isSafeInteger(sessionStartedAt) || sessionStartedAt < 0 ||
      !Number.isSafeInteger(lastHeartbeatAt) || lastHeartbeatAt < 0 ||
      !Number.isSafeInteger(leaseUntil) || leaseUntil <= lastHeartbeatAt) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Cluster service member timestamps or port are invalid');
    }
    await this.host.asyncStore.upsertClusterServiceMember({
      hostId,
      role: role as 'frontend' | 'history' | 'matching' | 'worker',
      rpcAddress,
      rpcPort,
      sessionStartedAt,
      lastHeartbeatAt,
      leaseUntil,
    });
    return {};
  }

  async removeClusterServiceMember(request: RemoveHostRequest): Promise<Record<string, never>> {
    const hostId = required(request.hostId, 'hostId');
    await this.host.asyncStore.removeClusterServiceMember(hostId);
    return {};
  }

  async signalWorkerControllerTaskAdded(request: SignalWorkerControllerTaskAddedRequest): Promise<Record<string, never>> {
    if (!this.host.workerControllerTaskAddedHandler) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Worker Controller task signaling is not configured');
    }
    const namespaceId = required(request.namespaceId, 'namespaceId');
    const businessId = required(request.businessId, 'businessId');
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    const taskQueueTypes = temporal.api.enums.v1.TaskQueueType;
    if (![taskQueueTypes.TASK_QUEUE_TYPE_WORKFLOW, taskQueueTypes.TASK_QUEUE_TYPE_ACTIVITY,
      taskQueueTypes.TASK_QUEUE_TYPE_NEXUS].includes(taskQueueType)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType is invalid');
    }
    const availableAt = hasDecodedRequestField(request, 'availableAt', request.availableAt)
      ? Number(request.availableAt) : undefined;
    if (availableAt !== undefined && (!Number.isSafeInteger(availableAt) || availableAt < 0)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'availableAt must be a non-negative safe integer');
    }
    await this.host.workerControllerTaskAddedHandler(
      namespaceId, businessId, taskQueue, taskQueueType, availableAt,
    );
    return {};
  }

  private matchingJson<T>(value: unknown, fallback: string, label: string): T {
    try {
      return JSON.parse(String(value ?? fallback)) as T;
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, `${label} is not valid JSON`);
    }
  }

  async getPollerScalingStats(request: GetPollerScalingStatsRequest): Promise<Record<string, unknown>> {
    const namespace = await this.host.requireNamespaceByIdAsync(required(request.namespaceId, 'namespaceId'));
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    const taskQueueTypes = temporal.api.enums.v1.TaskQueueType;
    const kinds = taskQueueType === taskQueueTypes.TASK_QUEUE_TYPE_WORKFLOW
      ? ['workflow', 'workflow-query'] as const
      : taskQueueType === taskQueueTypes.TASK_QUEUE_TYPE_ACTIVITY
        ? ['activity'] as const
        : taskQueueType === taskQueueTypes.TASK_QUEUE_TYPE_NEXUS
          ? ['nexus', 'nexus-cancel', 'nexus-handler-callback'] as const
          : undefined;
    if (!kinds) throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType is not supported for poller scaling');
    const now = Date.now();
    const workerInstanceKey = String(request.workerInstanceKey ?? '');
    const targetPollers = Number(request.targetPollers ?? 0);
    if (request.recordTargetPoller === true && workerInstanceKey && Number.isSafeInteger(targetPollers) &&
      targetPollers > 0 && targetPollers <= 2_147_483_647) {
      await this.host.asyncStore.recordTaskQueuePollerTarget({
        namespaceId: namespace.id,
        taskQueue,
        taskQueueType,
        identity: String(request.identity || workerInstanceKey),
        workerInstanceKey,
        lastPollTime: now,
        targetPollers,
      });
    }
    const stats = await this.host.asyncStore.getTaskQueueStats(namespace.id, taskQueue, [...kinds], now, 30_000);
    const pollerTargets = await this.host.asyncStore.getTaskQueuePollerTargetSummary(
      namespace.id, taskQueue, taskQueueType, now - 5 * 60_000,
    );
    return {
      ...stats,
      ...pollerTargets,
      taskAddToDispatchRatio: this.host.workflowTaskCompletionPaginationConfigProvider
        .pollerScalingTaskAddToDispatchRatioForTaskQueue(namespace.name, taskQueue, taskQueueType),
      enablePollerScalingDecisionMetrics: this.host.workflowTaskCompletionPaginationConfigProvider
        .pollerScalingDecisionMetricsEnabledForTaskQueue(namespace.name, taskQueue, taskQueueType),
    };
  }

  async prepareMatchingPoll(request: PrepareMatchingPollRequest): Promise<Record<string, unknown>> {
    const namespace = await this.host.requireNamespaceByIdAsync(required(request.namespaceId, 'namespaceId'));
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    if (!Number.isSafeInteger(taskQueueType) || taskQueueType < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'taskQueueType must be a non-negative integer');
    }
    const pollRequest = this.matchingJson<TaskPollRequest>(request.pollRequestJson, '{}', 'pollRequest');
    if (taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW ||
      taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY) {
      this.host.workerSessionInfoForPollRequest(pollRequest);
    }
    const pollerId = String(request.pollerId ?? '');
    const identity = String(pollRequest.identity || pollerId || randomUUID());
    await this.host.observeTaskQueuePoller(namespace.id, taskQueue, taskQueueType, identity, pollRequest);

    if (taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW ||
      taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY) {
      const deploymentOptions = workerDeploymentPollOptions(pollRequest);
      const buildIdCapabilities = this.host.workerBuildIdPollOptions(pollRequest);
      await this.host.deployments.observeWorkerDeploymentPoller(namespace.id, deploymentOptions, taskQueue,
        taskQueueType, identity, String(pollRequest.workerInstanceKey ?? ''));
      await this.host.observeWorkerBuildIdPoller(namespace.id, buildIdCapabilities, taskQueue,
        taskQueueType, identity, String(pollRequest.workerInstanceKey ?? ''));

      if (taskQueueType === temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW) {
        await this.clearStaleStickyWorkflowTasksAsync(namespace.id, taskQueue);
      }
    }

    const queueConfig = (await this.host.asyncStore.getTaskQueueConfig(namespace.id, taskQueue, taskQueueType))?.config ?? {};
    return {
      namespaceName: namespace.name,
      namespaceState: namespace.state,
      activeClusterName: namespace.replicationConfig.activeClusterName,
      queueConfigJson: JSON.stringify({
        ...queueConfig,
        fairnessEnabled: this.host.workflowTaskCompletionPaginationConfigProvider
          .fairnessEnabledForTaskQueue(namespace.name, taskQueue, taskQueueType),
        fairnessPassDither: this.host.workflowTaskCompletionPaginationConfigProvider
          .fairnessPassDitherForTaskQueue(namespace.name, taskQueue, taskQueueType),
      }),
    };
  }

  async evaluateMatchingTaskCandidates(request: EvaluateMatchingTaskCandidatesRequest): Promise<Record<string, unknown>> {
    const namespaceId = required(request.namespaceId, 'namespaceId');
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const taskQueueType = Number(request.taskQueueType);
    const kind = required(request.kind, 'kind') as MatchingTaskKind;
    const pollRequest = this.matchingJson<TaskPollRequest>(request.pollRequestJson, '{}', 'pollRequest');
    const sessionInfo = this.host.workerSessionInfoForPollRequest(pollRequest);
    const candidates = this.matchingJson<LeasedTask[]>(request.candidatesJson, '[]', 'candidates');
    if (!Array.isArray(candidates)) throw new RpcError(status.INVALID_ARGUMENT, 'candidates must be an array');
    const namespace = await this.host.requireNamespaceByIdAsync(namespaceId);
    const pollNamespaceCanProgress = (namespace.state === 1 || namespace.state === 2) &&
      namespace.replicationConfig.activeClusterName === this.host.clusterName;
    const deploymentOptions = workerDeploymentPollOptions(pollRequest);
    const buildIdCapabilities = this.host.workerBuildIdPollOptions(pollRequest);
    const decisions: Record<string, {
      eligible: boolean;
      leaseMs?: number;
      dropReason?: MatchingTaskDropReason;
    }> = {};

    for (const task of candidates) {
      if (!task || task.kind !== kind || typeof task.id !== 'string') continue;
      const chasmActivityTask = kind === 'activity' ? parseChasmActivityTaskId(task.id) : undefined;
      if (chasmActivityTask) {
        const taskNamespace = await this.host.asyncStore.getNamespaceById(task.namespaceId);
        const activity = await this.host.activityChasmCoordinator?.taskState(chasmActivityTask);
        if (!taskNamespace || task.namespaceId !== chasmActivityTask.namespaceId ||
          task.workflowId !== this.host.standaloneActivityWorkflowId(chasmActivityTask.activityId) ||
          task.runId !== chasmActivityTask.runId || task.scheduledEventId !== 2 || !activity ||
          activity.attempt !== chasmActivityTask.attempt ||
          activity.matchingTaskGeneration !== chasmActivityTask.generation ||
          activity.taskQueue !== taskQueue ||
          !['scheduled', 'paused', 'pause-requested', 'reset-requested', 'cancel-requested'].includes(activity.status)) {
          decisions[task.id] = { eligible: false, dropReason: 'not_found' };
          continue;
        }
        if (!pollNamespaceCanProgress || (taskNamespace.state !== 1 && taskNamespace.state !== 2) ||
          taskNamespace.replicationConfig.activeClusterName !== this.host.clusterName) continue;
        if (activity.status !== 'scheduled') {
          decisions[task.id] = activity.status === 'cancel-requested' || activity.startedAt !== undefined
            ? { eligible: false, dropReason: 'not_found' }
            : { eligible: false };
          continue;
        }
        const workflow: WorkflowRecord = {
          namespaceId: task.namespaceId,
          workflowId: task.workflowId,
          runId: task.runId,
          workflowType: standaloneActivityWorkflowType,
          taskQueue: activity.taskQueue,
          stickyTaskQueue: '',
          stickyScheduleToStartTimeoutMs: 0,
          status: 'running',
          nextEventId: 3,
          startTime: activity.scheduledAt,
          closeTime: null,
        };
        let eligible = this.host.workerCanStartSessionActivity(
          workflow, [], activity.request, sessionInfo,
        );
        if (eligible) {
          eligible = await this.host.canWorkerLeaseTaskAsync(namespaceId, task, workflow, deploymentOptions,
            buildIdCapabilities, taskQueue, taskQueueType);
        }
        decisions[task.id] = eligible
          ? { eligible: true, leaseMs: this.host.activityLeaseDuration(activity.request) }
          : { eligible: false };
        continue;
      }
      const [taskNamespace, workflow] = await Promise.all([
        this.host.asyncStore.getNamespaceById(task.namespaceId),
        this.host.asyncStore.getWorkflow(task),
      ]);
      if (!pollNamespaceCanProgress) continue;
      if (!taskNamespace || !workflow) {
        decisions[task.id] = { eligible: false, dropReason: 'not_found' };
        continue;
      }
      if ((taskNamespace.state !== 1 && taskNamespace.state !== 2) ||
        taskNamespace.replicationConfig.activeClusterName !== this.host.clusterName) continue;
      const scheduleToStartTimeoutType: NewTask['timeoutType'] = kind === 'activity'
        ? 'activity-schedule-to-start'
        : kind === 'nexus'
          ? 'nexus-schedule-to-start'
          : kind === 'workflow' && task.taskQueue === workflow.stickyTaskQueue
            ? 'workflow-sticky-schedule-to-start'
            : undefined;
      if (scheduleToStartTimeoutType) {
        const timeoutTask = await this.host.asyncStore.getTaskState(
          task, task.scheduledEventId, 'timeout', scheduleToStartTimeoutType,
        );
        if (timeoutTask && timeoutTask.state !== 'completed' && timeoutTask.availableAt <= Date.now()) {
          decisions[task.id] = { eligible: false, dropReason: 'expired_read' };
          continue;
        }
      }
      if (((kind === 'workflow' || kind === 'activity') && workflow.status !== 'running') ||
        (kind === 'workflow-query' && workflow.status === 'paused') ||
        (kind === 'activity' && workflow.versioningTransitionActive)) continue;

      let eligible = true;
      let history: Uint8Array[] | undefined;
      if (kind === 'workflow') {
        history = await this.host.asyncStore.listHistory(task);
        if (await this.tryAutoResetBadBinaryWorkflowTask(taskNamespace, task, workflow, history)) {
          decisions[task.id] = { eligible: false, dropReason: 'auto_reset' };
          continue;
        }
        eligible = workflowTaskHistoryState(history) !== 'started' &&
          this.host.workerCanStartWorkflowSessionTask(workflow, history, sessionInfo);
      }
      if (kind === 'workflow-query') {
        const query = task.queryId ? await this.host.asyncStore.getWorkflowQuery(task.queryId) : undefined;
        if (!query || query.state !== 'pending' || query.expiresAt <= Date.now()) {
          if (query?.state === 'pending') await this.host.asyncStore.expireWorkflowQuery(query.queryId);
          eligible = false;
          decisions[task.id] = { eligible: false };
        } else if (workflow.status === 'running') {
          history = await this.host.asyncStore.listHistory(task);
          if (historyState(history) !== 'none') eligible = false;
        }
      }
      if (kind === 'activity') {
        if ((await this.host.asyncStore.getActivityExecutionState(
          this.host.key(workflow), task.scheduledEventId,
        ))?.state === 'started') {
          decisions[task.id] = { eligible: false };
          continue;
        }
        if (await this.host.workflowRules.applyActivityStartRulesAsync(
          namespaceId, task, workflow,
        ) ||
          (await this.host.asyncStore.getActivityPause(this.host.key(workflow), task.scheduledEventId))?.paused) eligible = false;
        if (!eligible) {
          decisions[task.id] = { eligible: false };
          continue;
        }
        history = await this.host.asyncStore.listHistory(task);
        const scheduled = history?.find(data => historyEventId(data) === task.scheduledEventId);
        const attrs = scheduled ? eventAttributes(scheduled, 'activityTaskScheduledEventAttributes') : undefined;
        if (!this.host.workerCanStartSessionActivity(workflow, history ?? [], attrs ?? {}, sessionInfo)) eligible = false;
      }
      if (eligible && (kind === 'workflow' || kind === 'workflow-query' || kind === 'activity')) {
        // A bad-binary check can perform storage reads before versioning is evaluated.
        const candidateHistory = kind === 'workflow' && Object.keys(taskNamespace.badBinaries ?? {}).length > 0
          ? undefined : history;
        eligible = await this.host.canWorkerLeaseTaskAsync(namespaceId, task, workflow, deploymentOptions,
          buildIdCapabilities, taskQueue, taskQueueType, undefined, candidateHistory);
      }

      if (decisions[task.id]?.dropReason) continue;
      if (eligible && kind === 'activity') {
        const scheduled = history?.find(data => historyEventId(data) === task.scheduledEventId);
        const attrs = scheduled ? eventAttributes(scheduled, 'activityTaskScheduledEventAttributes') : undefined;
        const options = attrs
          ? await this.host.activityOptionsForAsync(workflow, task.scheduledEventId, attrs, history ?? [])
          : attrs;
        decisions[task.id] = { eligible: true, leaseMs: this.host.activityLeaseDuration(options) };
      } else {
        decisions[task.id] = { eligible };
      }
    }

    return {
      decisionsJson: JSON.stringify(decisions),
      queueConfigJson: JSON.stringify({
        ...((await this.host.asyncStore.getTaskQueueConfig(namespaceId, taskQueue, taskQueueType))?.config ?? {}),
        fairnessEnabled: this.host.workflowTaskCompletionPaginationConfigProvider
          .fairnessEnabledForTaskQueue(namespace.name, taskQueue, taskQueueType),
        fairnessPassDither: this.host.workflowTaskCompletionPaginationConfigProvider
          .fairnessPassDitherForTaskQueue(namespace.name, taskQueue, taskQueueType),
        requiresEagerCandidateEvaluation: kind === 'workflow' && Object.keys(namespace.badBinaries ?? {}).length > 0,
      }),
    };
  }

  private async tryAutoResetBadBinaryWorkflowTask(
    namespace: NamespaceRecord,
    task: Pick<LeasedTask, 'namespaceId' | 'workflowId' | 'runId' | 'kind' | 'scheduledEventId'> & { id?: string },
    workflow: WorkflowRecord,
    history: Uint8Array[],
  ): Promise<boolean> {
    const badBinaries = namespace.badBinaries ?? {};
    if (task.kind !== 'workflow' || workflow.status !== 'running' || Object.keys(badBinaries).length === 0 ||
      (namespace.state !== 1 && namespace.state !== 2) ||
      namespace.replicationConfig.activeClusterName !== this.host.clusterName ||
      this.host.pendingChildExecutions(history).length > 0) return false;

    if (namespace.isGlobalNamespace) {
      const taskVersion = await this.host.asyncStore.getWorkflowTaskVersion(
        this.host.key(workflow), task.scheduledEventId, task.id,
      );
      const startEvent = history.find(event => historyEventId(event) === 1);
      const startFailoverVersion = workflow.startFailoverVersion ??
        (startEvent === undefined ? 0 : historyEventVersionNumber(startEvent));
      if (startFailoverVersion === undefined || taskVersion === undefined ||
        startFailoverVersion !== taskVersion) return false;
    }

    const current = await this.host.asyncStore.getCurrentWorkflow(task.namespaceId, task.workflowId);
    if (current?.runId !== task.runId || current.status !== 'running') return false;
    const { maximumAutoResetPoints } = await this.host.searchAttributeProjectionLimitsForNamespaceId(task.namespaceId);
    const points = workflowAutoResetPointsFromHistory(history, maximumAutoResetPoints, task.runId);
    const now = Date.now();
    const point = points.find(candidate => {
      const badBinary = badBinaries[candidate.binaryChecksum];
      return candidate.resettable && Boolean(badBinary) &&
        (!candidate.expireTime || durationMilliseconds(candidate.expireTime) >= now);
    });
    if (!point) return false;

    const badBinary = badBinaries[point.binaryChecksum]!;
    const requestId = `auto-reset:${task.workflowId}:${task.runId}:${point.runId}:` +
      `${point.firstWorkflowTaskCompletedId}:${point.binaryChecksum}`;
    try {
      await this.host.resetWorkflowExecution({
        namespace: namespace.name,
        workflowExecution: { workflowId: task.workflowId, runId: point.runId },
        workflowTaskFinishEventId: point.firstWorkflowTaskCompletedId,
        requestId,
        reason: badBinary.reason || `Binary checksum ${point.binaryChecksum} is marked bad`,
        identity: 'history-service',
      }, {
        expectedCurrentRunId: task.runId,
        invalidateCurrentTask: {
          kind: 'workflow',
          scheduledEventId: task.scheduledEventId,
          includeQueued: true,
        },
      });
      return true;
    } catch (error) {
      if (error instanceof RpcError && (error.code === status.ABORTED || error.code === status.NOT_FOUND)) {
        return true;
      }
      if (error instanceof RpcError && error.code === status.INVALID_ARGUMENT) return false;
      throw error;
    }
  }

  private async nextBadBinaryWorkflowTaskBatch(
    namespaceId: string,
    taskQueue: string,
  ): Promise<BadBinaryWorkflowTaskBatch | undefined> {
    const listTaskQueueTasks = this.host.asyncStore.listTaskQueueTasks;
    if (!listTaskQueueTasks) return undefined;
    const key = JSON.stringify([namespaceId, taskQueue]);
    let cursor = this.badBinaryTaskScanCursors.get(key);
    if (!cursor) cursor = { revision: 0 };
    this.badBinaryTaskScanCursors.delete(key);
    this.badBinaryTaskScanCursors.set(key, cursor);
    if (this.badBinaryTaskScanCursors.size > workflowTaskScanStateLimit) {
      const oldestKey = this.badBinaryTaskScanCursors.keys().next().value;
      if (oldestKey !== undefined && oldestKey !== key) this.badBinaryTaskScanCursors.delete(oldestKey);
    }

    const revision = cursor.revision;
    const afterTaskId = cursor.afterTaskId;
    const limit = badBinaryWorkflowTaskScanBatchSize + 1;
    const listPage = (after?: string) => listTaskQueueTasks.call(this.host.asyncStore, {
      namespaceId,
      taskQueue,
      taskKinds: ['workflow'],
      onlyQueued: true,
      ...(after ? { afterTaskId: after } : {}),
      limit,
    });
    let page: HistoryTaskQueueRecord[];
    try {
      page = await listPage(afterTaskId);
      if (page.length === 0 && afterTaskId) page = await listPage();
    } catch (error) {
      if (this.badBinaryTaskScanCursors.get(key) === cursor && cursor.revision === revision) {
        this.badBinaryTaskScanCursors.delete(key);
      }
      throw error;
    }

    return {
      key,
      cursor,
      revision,
      tasks: page.slice(0, badBinaryWorkflowTaskScanBatchSize),
      hasMore: page.length > badBinaryWorkflowTaskScanBatchSize,
    };
  }

  private advanceBadBinaryWorkflowTaskCursor(batch: BadBinaryWorkflowTaskBatch): void {
    if (this.badBinaryTaskScanCursors.get(batch.key) !== batch.cursor || batch.cursor.revision !== batch.revision) return;
    if (batch.hasMore) {
      batch.cursor.afterTaskId = batch.tasks[batch.tasks.length - 1]!.taskId;
      batch.cursor.revision++;
    } else {
      this.badBinaryTaskScanCursors.delete(batch.key);
    }
  }

  async resetQueuedBadBinaryWorkflowTasks(namespace: NamespaceRecord, taskQueues: string[]): Promise<void> {
    if (Object.keys(namespace.badBinaries ?? {}).length === 0) return;
    const listTaskQueueTasks = this.host.asyncStore.listTaskQueueTasks;
    if (!listTaskQueueTasks) return;
    for (const taskQueue of new Set(taskQueues.filter(Boolean))) {
      const batch = await this.nextBadBinaryWorkflowTaskBatch(namespace.id, taskQueue);
      if (!batch) continue;
      for (const task of batch.tasks) {
        const workflow = await this.host.asyncStore.getWorkflow(task);
        if (!workflow || workflow.status !== 'running') continue;
        const history = await this.host.asyncStore.listHistory(task);
        await this.tryAutoResetBadBinaryWorkflowTask(namespace, task, workflow, history);
      }
      this.advanceBadBinaryWorkflowTaskCursor(batch);
    }
  }

  async clearStaleStickyWorkflowTasksAsync(namespaceId: string, taskQueue: string): Promise<void> {
    if (!taskQueue) return;
    const key = JSON.stringify([namespaceId, taskQueue]);
    let state = this.stickyWorkflowTaskScans.get(key);
    if (!state) state = { lastCompletedAt: 0 };
    this.stickyWorkflowTaskScans.delete(key);
    this.stickyWorkflowTaskScans.set(key, state);
    if (state.inFlight) return state.inFlight;
    if (state.lastCompletedAt > 0 && performance.now() - state.lastCompletedAt < stickyWorkflowTaskScanIntervalMs) return;

    const scan = Promise.resolve().then(async () => {
      const page = await this.host.asyncStore.listStaleStickyWorkflowTasksPage(
        namespaceId, taskQueue, badBinaryWorkflowTaskScanBatchSize, state.nextPageToken,
      );
      for (const workflow of page.records) {
        const history = await this.host.asyncStore.listHistory(this.host.key(workflow));
        const target = await this.host.workflowDeploymentTargetAsync(
          namespaceId,
          workflow,
          history,
          'workflow',
          workflow.taskQueue,
          temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
        );
        const currentTarget = this.host.workflowVersioningState(history).deploymentVersion;
        if (!this.host.sameWorkerDeploymentTarget(currentTarget, target)) {
          await this.host.asyncStore.clearStaleStickyWorkflowTask(this.host.key(workflow), workflow.stickyTaskQueue);
        }
      }
      if (page.nextPageToken) state.nextPageToken = page.nextPageToken;
      else delete state.nextPageToken;
    });
    state.inFlight = scan;
    this.trimStickyWorkflowTaskScans(key);
    try {
      await scan;
      state.lastCompletedAt = performance.now();
    } catch (error) {
      if (this.stickyWorkflowTaskScans.get(key) === state) this.stickyWorkflowTaskScans.delete(key);
      throw error;
    } finally {
      delete state.inFlight;
      this.trimStickyWorkflowTaskScans(key);
    }
  }

  private trimStickyWorkflowTaskScans(protectedKey: string): void {
    while (this.stickyWorkflowTaskScans.size > workflowTaskScanStateLimit) {
      let oldestEvictableKey: string | undefined;
      for (const [key, state] of this.stickyWorkflowTaskScans) {
        if (key !== protectedKey && !state.inFlight) {
          oldestEvictableKey = key;
          break;
        }
      }
      if (oldestEvictableKey === undefined) break;
      this.stickyWorkflowTaskScans.delete(oldestEvictableKey);
    }
  }

  async listMatchingTaskSnapshots(request: ListMatchingTaskSnapshotsRequest): Promise<Record<string, unknown>> {
    const pageSize = Number(request.pageSize || 500);
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000) {
      throw new RpcError(status.INVALID_ARGUMENT, 'pageSize must be between 1 and 1000');
    }
    const snapshots = await this.host.asyncStore.listMatchingTaskOutboxSnapshots(String(request.afterTaskId ?? ''), pageSize);
    return { snapshotsJson: JSON.stringify(snapshots) };
  }

  async applyHistoryReplicationSnapshot(request: ApplyReplicationSnapshotRequest): Promise<Record<string, unknown>> {
    const senderClusterName = required(request.senderClusterName, 'senderClusterName');
    const snapshotSequence = Number(request.snapshotSequence ?? 0);
    if (!Number.isSafeInteger(snapshotSequence) || snapshotSequence < 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'snapshotSequence must be a non-negative safe integer');
    }
    let snapshot: unknown;
    try {
      snapshot = JSON.parse(required(request.snapshotJson, 'snapshotJson')) as unknown;
    } catch (error) {
      if (error instanceof RpcError) throw error;
      throw new RpcError(status.INVALID_ARGUMENT, 'snapshotJson is not valid JSON');
    }
    const namespaceBootstrapResult = await this.applyNamespaceChasmBootstrapSnapshots(
      senderClusterName,
      snapshot,
      snapshotSequence,
    );
    if (namespaceBootstrapResult !== undefined && namespaceBootstrapResult !== 'applied') {
      return { result: namespaceBootstrapResult };
    }
    if (namespaceBootstrapResult === 'applied') {
      const root = snapshot as Record<string, unknown>;
      const resources = root.namespaceResources as Record<string, unknown>;
      const { chasmExecutions: _chasmExecutions, ...namespaceResources } = resources;
      snapshot = { ...root, namespaceResources };
    }
    return { result: await this.host.asyncStore.applyReplicationSnapshot(senderClusterName, snapshot, snapshotSequence) };
  }

  private async applyNamespaceChasmBootstrapSnapshots(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence: number,
  ): Promise<'applied' | 'stale' | 'deferred' | undefined> {
    if (!this.host.asyncStore.listChasmReplicationBusinessKeys || !snapshot || typeof snapshot !== 'object' ||
      Array.isArray(snapshot)) return undefined;
    const root = snapshot as Record<string, unknown>;
    if (root.kind !== 'namespace' || !root.namespaceResources || typeof root.namespaceResources !== 'object' ||
      Array.isArray(root.namespaceResources)) return undefined;
    const resources = root.namespaceResources as Record<string, unknown>;
    if (resources.chasmExecutions === undefined || resources.chasmExecutions === null) return undefined;
    const namespace = root.namespace;
    if (!namespace || typeof namespace !== 'object' || Array.isArray(namespace) ||
      typeof (namespace as Record<string, unknown>).id !== 'string' ||
      !(namespace as Record<string, unknown>).id) {
      throw new RpcError(status.INVALID_ARGUMENT, 'namespace snapshot identity is invalid');
    }
    const namespaceId = String((namespace as Record<string, unknown>).id);
    let rawExecutions: unknown[];
    let decodedExecutions: ReturnType<typeof decodeChasmNamespaceReplicationSnapshot>['executions'];
    try {
      if (!resources.chasmExecutions || typeof resources.chasmExecutions !== 'object' ||
        Array.isArray(resources.chasmExecutions)) throw new TypeError('CHASM snapshot is invalid');
      const executionList = (resources.chasmExecutions as Record<string, unknown>).executions;
      if (!Array.isArray(executionList)) throw new TypeError('CHASM snapshot executions are invalid');
      rawExecutions = executionList;
      decodedExecutions = decodeChasmNamespaceReplicationSnapshot(resources.chasmExecutions, namespaceId).executions;
    } catch (error) {
      throw new RpcError(status.INVALID_ARGUMENT,
        error instanceof Error ? error.message : 'CHASM namespace snapshot is invalid');
    }
    const groups = new Map<string, { businessId: string; archetypeId: number; executions: unknown[] }>();
    for (const [index, entry] of decodedExecutions.entries()) {
      const businessId = entry.record.businessId;
      const archetypeId = entry.record.archetypeId;
      const identity = JSON.stringify([archetypeId, businessId]);
      const group = groups.get(identity) ?? { businessId, archetypeId, executions: [] };
      group.executions.push(rawExecutions[index]);
      groups.set(identity, group);
    }
    for (const key of await this.host.asyncStore.listChasmReplicationBusinessKeys(namespaceId)) {
      const identity = JSON.stringify([key.archetypeId, key.businessId]);
      if (!groups.has(identity)) groups.set(identity, { ...key, executions: [] });
    }
    const orderedGroups = [...groups.values()].sort((left, right) => left.archetypeId - right.archetypeId ||
      compareStringsOrdinal(left.businessId, right.businessId));
    const { namespaceResources: _namespaceResources, ...rootWithoutResources } = root;
    const routedApply = this.host.routedOperation(
      historyServiceDefinition,
      'applyReplicationSnapshot',
      routedRequest => this.applyHistoryReplicationSnapshot(routedRequest),
    );
    for (let offset = 0; offset < orderedGroups.length; offset += 8) {
      const results = await Promise.all(orderedGroups.slice(offset, offset + 8).map(async group => {
        const businessSnapshot = {
          ...rootWithoutResources,
          kind: 'chasm',
          namespaceBootstrap: true,
          businessId: group.businessId,
          archetypeId: group.archetypeId,
          chasmExecutions: { executions: group.executions },
        };
        const response = await routedApply({
          senderClusterName,
          snapshotJson: JSON.stringify(businessSnapshot),
          snapshotSequence,
        }, () => false, {
          metadata: new Metadata(),
          deadline: Date.now() + 60_000,
        }) as Record<string, unknown>;
        const result = response.result;
        if (result !== 'applied' && result !== 'stale' && result !== 'deferred') {
          throw new Error('History service returned an invalid CHASM bootstrap result');
        }
        return result;
      }));
      if (results.includes('deferred')) return 'deferred';
    }
    return 'applied';
  }

  async queueHistoryTaskQueueUserDataReplication(request: QueueTaskQueueUserDataReplicationRequest): Promise<Record<string, unknown>> {
    const namespaceId = required(request.namespaceId, 'namespaceId');
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const sourceVersion = Number(request.sourceVersion?.toString?.() ?? request.sourceVersion);
    if (!Number.isSafeInteger(sourceVersion) || sourceVersion < 1) {
      throw new RpcError(status.INVALID_ARGUMENT, 'sourceVersion must be a positive safe integer');
    }
    if (typeof request.dataBase64 !== 'string') {
      throw new RpcError(status.INVALID_ARGUMENT, 'dataBase64 must be a string');
    }
    return {
      result: await this.host.asyncStore.queueTaskQueueUserDataReplication(
        namespaceId, taskQueue, sourceVersion, request.dataBase64,
      ),
    };
  }

  async matchingPollWorkflowTaskQueue(request: MatchingPollWorkflowTaskQueueRequest, cancelled: () => boolean): Promise<unknown> {
    const namespace = await this.host.requireNamespaceByIdAsync(request.namespaceId);
    const publicRequest = { ...(request.pollRequest ?? {}), namespace: namespace.name, matchingPollerId: String(request.pollerId ?? '') };
    const response = await this.host.pollWorkflowTaskQueue(publicRequest, cancelled);
    return toMatchingWorkflowTaskQueueResponse(response as RpcRequest);
  }

  async matchingPollActivityTaskQueue(request: MatchingPollActivityTaskQueueRequest, cancelled: () => boolean): Promise<unknown> {
    const namespace = await this.host.requireNamespaceByIdAsync(request.namespaceId);
    const publicRequest = { ...(request.pollRequest ?? {}), namespace: namespace.name, matchingPollerId: String(request.pollerId ?? '') };
    const response = await this.host.pollActivityTaskQueue(publicRequest, cancelled);
    return toMatchingActivityTaskQueueResponse(response as RpcRequest);
  }

  async matchingPollNexusTaskQueue(request: MatchingPollNexusTaskQueueRequest, cancelled: () => boolean): Promise<unknown> {
    const namespace = await this.host.requireNamespaceByIdAsync(request.namespaceId);
    const publicRequest = { ...(request.request ?? {}), namespace: namespace.name, matchingPollerId: String(request.pollerId ?? '') };
    const response = await this.host.pollNexusTaskQueue(publicRequest, cancelled);
    return toMatchingNexusTaskQueueResponse(response as RpcRequest);
  }

  async matchingCancelOutstandingPoll(request: CancelOutstandingPollRequest): Promise<Record<string, never>> {
    const namespaceId = required(request.namespaceId, 'namespaceId');
    await this.host.requireNamespaceByIdAsync(namespaceId);
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const pollerId = required(request.pollerId, 'pollerId');
    this.host.matchingService.cancelWorkerPolls(namespaceId, [taskQueue], [Number(request.taskQueueType)], pollerId);
    return {};
  }

  async matchingCancelOutstandingWorkerPolls(
    request: CancelOutstandingWorkerPollsRequest,
  ): Promise<{ cancelledCount: number }> {
    const namespaceId = required(request.namespaceId, 'namespaceId');
    await this.host.requireNamespaceByIdAsync(namespaceId);
    const taskQueue = required(request.taskQueue?.name, 'taskQueue.name');
    const taskQueueType = Number(request.taskQueueType);
    const workerInstanceKey = required(request.workerInstanceKey, 'workerInstanceKey');
    const workerIdentity = String(request.workerIdentity ?? '');
    const key = this.matchingWorkerPollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey);
    const generation = this.host.matchingWorkerPollGenerations.get(key) ?? 0;
    const activePolls = this.host.activeMatchingWorkerPolls.get(key);
    const cancelledCount = [...(activePolls ?? [])]
      .filter(activePoll => activePoll.generation === generation).length;
    if (activePolls?.size) this.host.matchingWorkerPollGenerations.set(key, generation + 1);
    else this.host.matchingWorkerPollGenerations.delete(key);
    this.host.matchingService.cancelWorkerPolls(namespaceId, [taskQueue], [taskQueueType], '', workerInstanceKey);
    await this.host.asyncStore.deleteTaskQueuePollers(
      namespaceId,
      taskQueue,
      taskQueueType,
      workerInstanceKey,
      workerIdentity,
    );
    return { cancelledCount };
  }

  async trackMatchingWorkerPoll<T>(
    request: MatchingPollRequest,
    taskQueueType: number,
    poll: () => Promise<T>,
  ): Promise<T> {
    const pollRequest: TaskPollRequest = request.pollRequest ?? request.request ?? {};
    const namespaceId = String(request.namespaceId ?? '');
    const taskQueue = String(pollRequest.taskQueue?.name ?? '');
    const workerInstanceKey = String(pollRequest.workerInstanceKey ?? '');
    if (!namespaceId || !taskQueue || !workerInstanceKey) return poll();

    const key = this.matchingWorkerPollKey(namespaceId, taskQueue, taskQueueType, workerInstanceKey);
    const activePoll: ActiveMatchingWorkerPoll = {
      generation: this.host.matchingWorkerPollGenerations.get(key) ?? 0,
    };
    const activePolls = this.host.activeMatchingWorkerPolls.get(key) ?? new Set<ActiveMatchingWorkerPoll>();
    activePolls.add(activePoll);
    this.host.activeMatchingWorkerPolls.set(key, activePolls);
    try {
      return await poll();
    } finally {
      activePolls.delete(activePoll);
      if (activePolls.size === 0) {
        this.host.activeMatchingWorkerPolls.delete(key);
        this.host.matchingWorkerPollGenerations.delete(key);
      }
    }
  }

  private matchingWorkerPollKey(
    namespaceId: string,
    taskQueue: string,
    taskQueueType: number,
    workerInstanceKey: string,
  ): string {
    return JSON.stringify([namespaceId, taskQueue, taskQueueType, workerInstanceKey]);
  }

  async pollSpeculativeWorkflowTask(request: PollSpeculativeWorkflowTaskRequest): Promise<Record<string, unknown>> {
    const namespaceId = required(request.namespaceId, 'namespaceId');
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const execution = request.workflowExecution;
    const key: WorkflowKey = {
      namespaceId,
      workflowId: required(execution?.workflowId, 'workflowExecution.workflowId'),
      runId: required(execution?.runId, 'workflowExecution.runId'),
    };
    const workflow = await this.host.asyncStore.getWorkflow(key);
    if (!workflow) return {};
    await this.host.assertWorkflowShardOwnership(workflow);
    const namespace = await this.host.requireNamespaceByIdAsync(namespaceId);
    if ((namespace.state !== 1 && namespace.state !== 2) ||
      namespace.replicationConfig.activeClusterName !== this.host.clusterName) return {};

    const pollRequest = this.matchingJson<WorkflowTaskPollRequest>(request.pollRequestJson, '{}', 'pollRequest');
    const identity = String(pollRequest.identity || randomUUID());
    const sessionInfo = this.host.workerSessionInfoForPollRequest(pollRequest);
    const deploymentOptions = workerDeploymentPollOptions(pollRequest);
    const buildIdCapabilities = this.host.workerBuildIdPollOptions(pollRequest);
    const canLease: AsyncTaskEligibility = async (task, workflow) => {
      if (workflow.status !== 'running') return false;
      const history = await this.host.asyncStore.listHistory(workflow);
      if (!this.host.workerCanStartWorkflowSessionTask(workflow, history, sessionInfo)) return false;
      return this.host.canWorkerLeaseTaskAsync(
        namespaceId,
        task,
        workflow,
        deploymentOptions,
        buildIdCapabilities,
        taskQueue,
        temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      );
    };
    const leased = await this.host.leaseSpeculativeWorkflowTask(namespaceId, taskQueue, identity, canLease, key);
    if (!leased) return {};
    return {
      pollResponse: await this.host.workflowTaskPollResponse(leased, String(pollRequest.pollerGroupId ?? '')),
    };
  }

  async recordWorkflowTaskStarted(request: RecordWorkflowTaskStartedRequest): Promise<Record<string, unknown>> {
    await this.host.requireNamespaceByIdAsync(request.namespaceId);
    const taskTokenBytesValue = request.taskToken;
    if (!taskTokenBytesValue?.length) throw new RpcError(status.INVALID_ARGUMENT, 'taskToken is required');
    const taskToken = taskTokenString(taskTokenBytesValue);
    const taskId = typeof request.taskId === 'string' ? request.taskId : '';
    const task = taskId ? await this.host.asyncStore.getTaskStartInfo(taskId) : await this.host.asyncStore.getTaskByToken(taskToken);
    if (!task || (task.kind !== 'workflow' && task.kind !== 'workflow-query')) {
      throw new RpcError(status.NOT_FOUND, 'Workflow task lease was not found');
    }
    const attempt = hasDecodedRequestField(request, 'attempt', request.attempt)
      ? Number(request.attempt) : task.attempt + 1;
    const leaseUntil = hasDecodedRequestField(request, 'leaseUntil', request.leaseUntil)
      ? Number(request.leaseUntil) : Date.now() + 60_000;
    this.assertMatchingTaskStartIdentity(task, request, task.kind);
    const pollRequest = request.pollRequest ?? {};
    const pollTaskQueue = String(pollRequest.taskQueue?.name ?? '');
    if (pollTaskQueue) await this.host.observeTaskQueuePoller(
      String(request.namespaceId), pollTaskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      String(pollRequest.identity ?? ''), pollRequest,
    );
    const requestId = required(request.requestId, 'requestId');
    if (task.kind === 'workflow-query') {
      if (!taskId) throw new RpcError(status.INVALID_ARGUMENT, 'taskId is required for a Workflow Query task');
      const leased = await this.host.asyncStore.leaseQueuedMatchingTask(taskId, 'workflow-query', taskToken, attempt,
        leaseUntil, requestId, Number(request.taskRevision));
      if (!leased) throw new RpcError(status.FAILED_PRECONDITION, 'Workflow Query task lease changed before it could be started');
      const workflow = await this.host.asyncStore.getWorkflow(leased);
      if (!workflow) throw new RpcError(status.NOT_FOUND, 'Workflow Query execution no longer exists');
      if (workflow.status === 'paused') {
        throw new RpcError(status.FAILED_PRECONDITION, 'Workflow execution is paused');
      }
      return {
        pollResponse: await this.host.workflowTaskPollResponse({ task: leased, workflow, eventId: 0 },
          String(pollRequest.pollerGroupId ?? '')),
      };
    }
    const identity = String(pollRequest.identity ?? '');
    const sessionInfo = this.host.workerSessionInfoForPollRequest(pollRequest);
    const workerControlTaskQueue = pollRequest.capabilities?.supportsWorkflowHeartbeatNotification
      ? String(pollRequest.workerControlTaskQueue ?? '') : '';
    const deploymentOptions = workerDeploymentPollOptions(pollRequest);
    const buildStartedEvent = (leasedTask: LeasedTask, workflow: WorkflowRecord, eventId: number, now: number, transaction: AsyncTaskStartTransactionContext) => this.host.buildWorkflowTaskStartedEventAsync(
      leasedTask, workflow, eventId, now, transaction, {
        identity,
        deploymentOptions,
        workerVersionCapabilities: this.host.workerBuildIdPollOptions(pollRequest),
        pollerTaskQueue: String(pollRequest.taskQueue?.name ?? leasedTask.taskQueue),
        requestId,
        sessionInfo,
        workerControlTaskQueue,
      });
    const started = taskId
      ? await this.host.asyncStore.startQueuedTaskAndAppendHistory(taskId, taskToken, attempt,
        leaseUntil, requestId, buildStartedEvent, Number(request.taskRevision))
      : await this.host.asyncStore.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent);
    if (!started) throw new RpcError(status.FAILED_PRECONDITION, 'Workflow task lease changed before it could be started');
    return {
      pollResponse: await this.host.workflowTaskPollResponse(started, String(pollRequest.pollerGroupId ?? '')),
    };
  }

  async recordActivityTaskStarted(request: RecordActivityTaskStartedRequest): Promise<Record<string, unknown>> {
    const namespace = await this.host.requireNamespaceByIdAsync(request.namespaceId);
    const taskTokenBytesValue = request.taskToken;
    if (!taskTokenBytesValue?.length) throw new RpcError(status.INVALID_ARGUMENT, 'taskToken is required');
    const taskToken = taskTokenString(taskTokenBytesValue);
    const taskId = typeof request.taskId === 'string' ? request.taskId : '';
    const chasmTaskId = taskIdFromChasmActivityTaskToken(taskToken);
    if (chasmTaskId) {
      const ref = parseChasmActivityTaskId(chasmTaskId);
      if (!ref || taskId !== chasmTaskId || ref.namespaceId !== String(request.namespaceId)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Activity task start does not match its CHASM lease');
      }
      return this.recordChasmActivityTaskStarted(request, taskToken, ref, namespace.name);
    }
    const task = taskId ? await this.host.asyncStore.getTaskStartInfo(taskId) : await this.host.asyncStore.getTaskByToken(taskToken);
    if (!task || task.kind !== 'activity') throw new RpcError(status.NOT_FOUND, 'Activity task lease was not found');
    const attempt = hasDecodedRequestField(request, 'attempt', request.attempt)
      ? Number(request.attempt) : task.attempt + 1;
    const leaseUntil = hasDecodedRequestField(request, 'leaseUntil', request.leaseUntil)
      ? Number(request.leaseUntil) : Date.now() + 60_000;
    this.assertMatchingTaskStartIdentity(task, request, 'activity');
    const pollRequest = request.pollRequest ?? {};
    const pollTaskQueue = String(pollRequest.taskQueue?.name ?? '');
    if (pollTaskQueue) await this.host.observeTaskQueuePoller(
      String(request.namespaceId), pollTaskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
      String(pollRequest.identity ?? ''), pollRequest,
    );
    const requestId = required(request.requestId, 'requestId');
    const identity = String(pollRequest.identity ?? '');
    const sessionInfo = this.host.workerSessionInfoForPollRequest(pollRequest);
    const workerPrincipal = this.activityExecutionPrincipal(request.resolvedPrincipal);
    // A poll request carries build-ID capabilities, not a stamp; the started event records the stamp they imply.
    const workerVersionStamp = workerVersionStampFromCapabilities(this.host.workerBuildIdPollOptions(pollRequest));
    const buildStartedEvent = (leasedTask: LeasedTask, workflow: WorkflowRecord, eventId: number, now: number, transaction: AsyncTaskStartTransactionContext) => this.host.buildActivityTaskStartedEventAsync(
      leasedTask, workflow, eventId, now, transaction, {
        identity,
        workerVersionStamp,
        requestId,
        sessionInfo,
        workerControlTaskQueue: String(pollRequest.workerControlTaskQueue ?? ''),
        eagerExecutionAccepted: false,
        workerPrincipal,
      });
    const started = taskId
      ? await this.host.asyncStore.startQueuedTaskAndAppendHistory(taskId, taskToken, attempt,
        leaseUntil, requestId, buildStartedEvent, Number(request.taskRevision))
      : await this.host.asyncStore.startLeasedTaskAndAppendHistory(taskToken, requestId, buildStartedEvent);
    if (!started) throw new RpcError(status.FAILED_PRECONDITION, 'Activity task lease changed before it could be started');
    const response = await this.host.activityTaskPollResponse(started, namespace.name);
    return { pollResponse: response };
  }

  private async recordChasmActivityTaskStarted(
    request: RecordActivityTaskStartedRequest,
    taskToken: string,
    ref: NonNullable<ReturnType<typeof parseChasmActivityTaskId>>,
    namespaceName: string,
  ): Promise<Record<string, unknown>> {
    if (!this.host.activityChasmCoordinator) throw new RpcError(status.NOT_FOUND, 'CHASM Activity execution was not found');
    const execution = request.workflowExecution;
    if (String(execution?.workflowId ?? '') !== this.host.standaloneActivityWorkflowId(ref.activityId) ||
      String(execution?.runId ?? '') !== ref.runId || Number(request.scheduledEventId) !== 2) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Activity task start does not match its CHASM execution');
    }
    const key = this.host.activityChasmCoordinator.executionKey(ref);
    let state = await this.host.activityChasmCoordinator.taskState(ref);
    if (!state) throw new RpcError(status.NOT_FOUND, 'CHASM Activity execution was not found');
    const requestId = required(request.requestId, 'requestId');
    const pollRequest = request.pollRequest ?? {};
    const identity = String(pollRequest.identity ?? '');
    const workerPrincipal = this.activityExecutionPrincipal(request.resolvedPrincipal);
    if (state.status === 'started' && state.startedByRequestId === requestId &&
      state.workerTaskToken === taskToken && state.attempt === ref.attempt) {
      return { pollResponse: this.chasmActivityTaskPollResponse(
        state, taskToken, namespaceName, String(pollRequest.pollerGroupId ?? ''),
      ) };
    }
    if (state.status !== 'scheduled' || state.attempt !== ref.attempt) {
      throw new RpcError(status.FAILED_PRECONDITION, 'CHASM Activity attempt changed before it could be started');
    }
    const workerVersion = workerVersionStampFromCapabilities(this.host.workerBuildIdPollOptions(pollRequest));
    await this.host.activityChasmCoordinator.transition(key, {
      type: 'started',
      now: Date.now(),
      requestId,
      identity,
      workerTaskToken: taskToken,
      ...(workerVersion ? { workerVersion } : {}),
      ...(workerPrincipal ? { principal: workerPrincipal } : {}),
    });
    state = await this.host.activityChasmCoordinator.state(key);
    if (state.status !== 'started' || state.workerTaskToken !== taskToken) {
      throw new RpcError(status.FAILED_PRECONDITION, 'CHASM Activity changed before its start could be confirmed');
    }
    return { pollResponse: this.chasmActivityTaskPollResponse(
      state, taskToken, namespaceName, String(pollRequest.pollerGroupId ?? ''),
    ) };
  }

  private chasmActivityTaskPollResponse(
    state: ChasmActivityState,
    taskToken: string,
    namespaceName: string,
    pollerGroupId: string,
  ): Record<string, unknown> {
    return {
      taskToken: taskTokenBytes(taskToken),
      workflowNamespace: namespaceName,
      workflowType: { name: standaloneActivityWorkflowType },
      workflowExecution: {
        workflowId: this.host.standaloneActivityWorkflowId(state.activityId),
        runId: state.runId,
      },
      scheduledEventId: 0,
      activityType: { name: state.activityType },
      activityId: state.activityId,
      header: state.request.header,
      input: state.request.input,
      scheduledTime: timestamp(state.scheduledAt),
      currentAttemptScheduledTime: timestamp(state.currentAttemptScheduledTime),
      startedTime: timestamp(state.startedAt ?? Date.now()),
      attempt: state.attempt,
      scheduleToCloseTimeout: state.request.scheduleToCloseTimeout,
      scheduleToStartTimeout: state.request.scheduleToStartTimeout,
      startToCloseTimeout: state.request.startToCloseTimeout,
      heartbeatTimeout: state.request.heartbeatTimeout,
      heartbeatDetails: state.heartbeatDetails,
      lastFailure: state.lastFailure,
      retryPolicy: state.request.retryPolicy,
      priority: state.request.priority,
      activityRunId: state.runId,
      pollerGroupId,
      pollerGroupInfos: [],
    };
  }

  async recordNexusTaskStarted(request: RecordNexusTaskStartedRequest): Promise<Record<string, unknown>> {
    await this.host.requireNamespaceByIdAsync(request.namespaceId);
    const taskTokenBytesValue = request.taskToken;
    if (!taskTokenBytesValue?.length) throw new RpcError(status.INVALID_ARGUMENT, 'taskToken is required');
    const taskId = required(request.taskId, 'taskId');
    const task = await this.host.asyncStore.getTaskStartInfo(taskId);
    if (!task || !isWorkerNexusTaskKind(task.kind)) {
      throw new RpcError(status.NOT_FOUND, 'Nexus task lease was not found');
    }
    if (request.taskKind !== task.kind) throw new RpcError(status.INVALID_ARGUMENT, 'Task kind does not match the task lease');
    this.assertMatchingTaskStartIdentity(task, request, task.kind);
    const pollRequest = request.pollRequest ?? {};
    const pollTaskQueue = String(pollRequest.taskQueue?.name ?? '');
    if (pollTaskQueue) await this.host.observeTaskQueuePoller(
      task.taskQueueNamespaceId ?? task.namespaceId, pollTaskQueue,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS,
      String(pollRequest.identity ?? ''), pollRequest,
    );
    const requestId = required(request.requestId, 'requestId');
    const attempt = hasDecodedRequestField(request, 'attempt', request.attempt)
      ? Number(request.attempt) : task.attempt + 1;
    const leaseUntil = hasDecodedRequestField(request, 'leaseUntil', request.leaseUntil)
      ? Number(request.leaseUntil) : Date.now() + 60_000;
    const leased = await this.host.asyncStore.leaseQueuedMatchingTask(taskId, task.kind, taskTokenString(taskTokenBytesValue),
      attempt, leaseUntil, requestId, Number(request.taskRevision));
    if (!leased) throw new RpcError(status.FAILED_PRECONDITION, 'Nexus task lease changed before it could be started');
    return { pollResponse: await this.host.nexus.nexusTaskPollResponse(leased, pollRequest) };
  }

  private assertMatchingTaskStartIdentity(
    task: Pick<NewTask, 'kind' | 'namespaceId' | 'workflowId' | 'runId' | 'scheduledEventId'>,
    request: RecordTaskStartedRequest,
    expectedKind: MatchingTaskKind,
  ): void {
    const execution = request.workflowExecution;
    const workflowId = required(execution?.workflowId, 'workflowExecution.workflowId');
    const runId = required(execution?.runId, 'workflowExecution.runId');
    const scheduledEventId = Number(request.scheduledEventId);
    if (task.kind !== expectedKind || task.namespaceId !== String(request.namespaceId) ||
      task.workflowId !== workflowId || task.runId !== runId ||
      task.scheduledEventId !== scheduledEventId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Task start request does not match its lease');
    }
  }

  private activityExecutionPrincipal(value: unknown): ActivityExecutionPrincipalRecord | undefined {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
    const candidate = value as Record<string, unknown>;
    if (typeof candidate.type !== 'string' || candidate.type.length === 0 ||
      typeof candidate.nameAtWriteTime !== 'string' || candidate.nameAtWriteTime.length === 0) return undefined;
    return { type: candidate.type, nameAtWriteTime: candidate.nameAtWriteTime };
  }
}
