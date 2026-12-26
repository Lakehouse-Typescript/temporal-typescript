/**
 * Worker registry: worker heartbeats (record, persist, list, count, describe, query), worker shutdown, worker
 * config, the periodic heartbeat and heartbeat-group lease cleanups, activities bound to an expired worker, and
 * single/multi-session worker bookkeeping (session info, session activity state, session worker-loss timeouts).
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * The cleanup scans write the service's in-flight check promises and namespace cursor
 * (workerHeartbeatCleanupCheck, workerHeartbeatLeaseCheck, workerHeartbeatCleanupNamespaceCursor).
 *
 * Ordering: initialize() starts the cleanup timers and close() stops them; each scan runs at most once at a time (a
 * second call returns the in-flight promise) and stops early once the service is closed.
 */
import type { google, temporal as Temporal } from '@temporalio/proto';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import {
  workerHeartbeatGroupExpiryScanTime,
  type LeasedTask,
  type NewTask,
  type WorkerHeartbeatRecord,
  type WorkerHeartbeatGroupRecord,
  type WorkerHeartbeatPendingExpiryRun,
  type WorkflowKey,
  type VisibilityQueryExpression,
  type WorkflowRecord,
} from '../../domain.js';
import {
  activityOutcomeAttributes,
  decodeHistoryEvent,
  eventAttributes,
  EventType,
  historyEventId,
  timestamp,
  workflowTaskHistorySnapshot,
} from '../events.js';
import { decodeOffsetPageToken, encodeOffsetPageToken } from '../../transport/page-offset-token.js';
import { boundedPageSize } from '../../transport/page-size.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import type { Int64Like } from '../../transport/proto-types.js';
import type { TaskPollRequest } from '../../matching/matching-rpc-types.js';
import {
  decodeMessage,
  durationSeconds,
  encodeMessage,
  historyEventType,
  required,
  taskTokenString,
  timestampMilliseconds,
} from '../workflow-service-helpers.js';
import { workerDeploymentPollOptions } from '../deployments/worker-deployment-records.js';
import { parseVisibilityQueryExpression, VisibilityQueryError } from '../../visibility-query.js';
import { workflowHistoryShardId } from '../history-shards.js';
import { RetryState, mergeWorkerConfigLayers, type WorkerConfigLayer } from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';

/** Members of TemporalWorkflowService that WorkerRegistry uses; see WorkflowServiceHost. */
export type WorkerRegistryHost = Pick<WorkflowServiceHost,
  | 'activityAttemptIsRunning' | 'asyncStore' | 'cancelWorkerPolls' | 'clusterRuntimeInfo'
  | 'enableMultiSessionWorkers' | 'enableSingleSessionWorkers' | 'getNamespaceAsync' | 'key'
  | 'latestActivityStart' | 'namespaceCapabilitiesForNamespace' | 'processActivityTimeout'
  | 'sessionWorkerHeartbeatTimeoutMs' | 'workerBuildIdPollOptions' | 'workerHeartbeatCleanupCheck'
  | 'workerHeartbeatCleanupClosed' | 'workerHeartbeatCleanupNamespaceCursor' | 'workerHeartbeatLeaseCheck'
  | 'workerHeartbeatLeaseClosed' | 'workflowTaskCompletionPaginationConfigProvider'
  | 'workflowTaskScheduledEventFromHistory'
>;

type SessionInfo = Temporal.api.session.v1.ISessionInfo;

/** The fields of an activity's scheduling (its ActivityTaskScheduled attributes) that place it in a session. */
export interface ActivitySessionPlacement {
  sessionOptions?: Temporal.api.session.v1.IActivitySessionOptions | null | undefined;
  workflowTaskCompletedEventId?: Int64Like | null | undefined;
}

/*
 * Worker activity reporting fields that src/temporal-proto.ts adds to the protobuf messages at runtime; the
 * generated types lack them.
 */
interface TaskBinding {
  operation?: number | null;
  taskToken?: Uint8Array | null;
}

interface WorkerActivityInfo {
  delta?: { bindings?: TaskBinding[] | null } | null;
}

interface HeartbeatVersion {
  currentVersion?: Int64Like | null;
  lastAckToken?: Uint8Array | null;
}

/** A WorkerHeartbeat with the runtime-added `activityInfo` field. */
export type WorkerHeartbeatMessage = Temporal.api.worker.v1.IWorkerHeartbeat & {
  activityInfo?: WorkerActivityInfo | null;
};

/** RecordWorkerHeartbeatRequest with the runtime-added `version` and `heartbeatTimeout` fields. */
export type RecordWorkerHeartbeatRequest =
  Omit<ApiRequest<Temporal.api.workflowservice.v1.IRecordWorkerHeartbeatRequest>, 'workerHeartbeat'> & {
    workerHeartbeat?: WorkerHeartbeatMessage[] | null | undefined;
    version?: HeartbeatVersion | null | undefined;
    heartbeatTimeout?: google.protobuf.IDuration | null | undefined;
  };

/** WorkerHeartbeatStatus, which src/temporal-proto.ts adds to the enums at runtime. */
interface WorkerHeartbeatStatusEnum {
  WORKER_HEARTBEAT_STATUS_UNSPECIFIED: number;
  WORKER_HEARTBEAT_STATUS_ACCEPTED: number;
}

export class WorkerRegistry {
  constructor(private readonly host: WorkerRegistryHost) {}

  workerSessionInfoForPollRequest(request: TaskPollRequest): SessionInfo | undefined {
    const options = request.sessionOptions;
    if (options === undefined || options === null) return undefined;

    const singleSession = options.singleSession;
    const multiSession = options.multiSession;
    if (Boolean(singleSession) === Boolean(multiSession)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'sessionOptions must select exactly one admission mode');
    }
    if (singleSession) {
      if (!this.host.enableSingleSessionWorkers) {
        throw new RpcError(status.FAILED_PRECONDITION,
          'single-session workers are disabled; set TEMPORAL_ENABLE_SINGLE_SESSION_WORKERS=true to enable them');
      }
      const stableIdentity = required(singleSession.stableIdentity, 'sessionOptions.singleSession.stableIdentity');
      const taskQueue = request.taskQueue;
      const taskQueueName = required(taskQueue?.name, 'taskQueue.name');
      const normalName = required(taskQueue?.normalName, 'taskQueue.normalName');
      required(request.workerInstanceKey, 'workerInstanceKey');
      if (stableIdentity !== taskQueueName || normalName === stableIdentity) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'a single-session sticky queue must match stableIdentity and have a different normalName');
      }
      const deploymentOptions = workerDeploymentPollOptions(request);
      const versionCapabilities = this.host.workerBuildIdPollOptions(request);
      const versionedDeployment = Number(deploymentOptions?.workerVersioningMode ?? 0) ===
        temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED;
      if (versionedDeployment || versionCapabilities?.useVersioning || versionCapabilities?.deploymentSeriesName) {
        throw new RpcError(status.FAILED_PRECONDITION,
          'session workers require an unversioned poll in this service');
      }
      return { exclusiveWorker: true, workerQueue: stableIdentity };
    }
    if (!this.host.enableMultiSessionWorkers) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'multi-session workers are disabled; set TEMPORAL_ENABLE_MULTI_SESSION_WORKERS=true to enable them');
    }

    const taskQueue = request.taskQueue;
    const taskQueueName = required(taskQueue?.name, 'taskQueue.name');
    const workerInstanceKey = required(request.workerInstanceKey, 'workerInstanceKey');
    const normalName = String(taskQueue?.normalName ?? '');
    if (normalName) {
      if (taskQueueName !== workerInstanceKey || normalName === workerInstanceKey) {
        throw new RpcError(status.INVALID_ARGUMENT,
          'a multi-session sticky queue must be named after workerInstanceKey and have a different normalName');
      }
    } else if (taskQueueName === workerInstanceKey) {
      throw new RpcError(status.INVALID_ARGUMENT,
        'workerInstanceKey must differ from the normal task queue name');
    }

    const deploymentOptions = workerDeploymentPollOptions(request);
    const versionCapabilities = this.host.workerBuildIdPollOptions(request);
    const versionedDeployment = Number(deploymentOptions?.workerVersioningMode ?? 0) ===
      temporal.api.enums.v1.WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED;
    if (versionedDeployment || versionCapabilities?.useVersioning || versionCapabilities?.deploymentSeriesName) {
      throw new RpcError(status.FAILED_PRECONDITION,
        'multi-session workers cannot poll with worker versioning');
    }
    return { exclusiveWorker: false, workerQueue: workerInstanceKey };
  }

  workflowTaskSessionInfo(history: readonly Uint8Array[], startedEventId: number): SessionInfo | undefined {
    const isStarted = (data: Uint8Array): boolean => historyEventId(data) === startedEventId &&
      historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED;
    const indexed = history[startedEventId - 1];
    const started = indexed && isStarted(indexed) ? indexed : history.find(isStarted);
    const sessionInfo = started
      ? eventAttributes(started, 'workflowTaskStartedEventAttributes')?.sessionInfo
      : undefined;
    return sessionInfo?.workerQueue ? sessionInfo : undefined;
  }

  workflowSessionBinding(record: WorkflowRecord, history: readonly Uint8Array[]): SessionInfo | undefined {
    const sessionInfo = this.workflowSessionInfoAtHistoryPoint(history);
    return sessionInfo?.workerQueue && record.stickyTaskQueue === sessionInfo.workerQueue ? sessionInfo : undefined;
  }

  workflowSessionInfoAtHistoryPoint(history: readonly Uint8Array[]): SessionInfo | undefined {
    // The last WORKFLOW_TASK_STARTED decides (its session info replaces any earlier one, even when absent), so the
    // scan runs backward and stops there; without one, the run's inherited session info applies.
    let sessionInfo: SessionInfo | null | undefined;
    let lastStarted: Uint8Array | undefined;
    for (let index = history.length - 1; index >= 0; index--) {
      if (historyEventType(history[index]!) !== EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) continue;
      lastStarted = history[index]!;
      break;
    }
    if (lastStarted) {
      sessionInfo = eventAttributes(lastStarted, 'workflowTaskStartedEventAttributes')?.sessionInfo;
    } else {
      const workflowStarted = history.find(data => historyEventId(data) === 1 &&
        historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
      sessionInfo = workflowStarted
        ? eventAttributes(workflowStarted, 'workflowExecutionStartedEventAttributes')?.inheritedSessionInfo
        : undefined;
    }
    return sessionInfo?.workerQueue ? sessionInfo : undefined;
  }

  inheritedSessionWorkerLossTimeout(
    key: WorkflowKey,
    sessionInfo: SessionInfo | undefined,
    firstTaskAvailableAt: number,
    triggerEventId = 0,
  ): NewTask | undefined {
    if (!sessionInfo?.workerQueue || sessionInfo.exclusiveWorker) return undefined;
    return {
      ...key,
      kind: 'timeout',
      taskQueue: '',
      scheduledEventId: 0,
      triggerEventId,
      timeoutType: 'session-worker-loss',
      availableAt: Math.max(Date.now(), firstTaskAvailableAt) + this.host.sessionWorkerHeartbeatTimeoutMs,
    };
  }

  workerCanStartWorkflowSessionTask(
    record: WorkflowRecord,
    history: readonly Uint8Array[],
    workerSessionInfo?: SessionInfo,
  ): boolean {
    let lastStarted: Uint8Array | undefined;
    let workflowStarted: Uint8Array | undefined;
    const pendingSessionActivities = new Set<number>();
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) lastStarted = data;
      if (type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED && historyEventId(data) === 1) {
        workflowStarted = data;
      }
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        const attrs = eventAttributes(data, 'activityTaskScheduledEventAttributes');
        if (attrs?.sessionOptions?.workflowSession) pendingSessionActivities.add(historyEventId(data));
        continue;
      }
      if (type !== EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) continue;
      const attributes = activityOutcomeAttributes(data);
      const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
      const retryState = Number(attributes?.retryState ?? 0);
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
        retryState !== RetryState.RETRY_STATE_IN_PROGRESS) pendingSessionActivities.delete(scheduledEventId);
    }
    const sessionInfo = lastStarted
      ? eventAttributes(lastStarted, 'workflowTaskStartedEventAttributes')?.sessionInfo
      : workflowStarted
        ? eventAttributes(workflowStarted, 'workflowExecutionStartedEventAttributes')?.inheritedSessionInfo
        : undefined;
    const binding = sessionInfo?.workerQueue && record.stickyTaskQueue === sessionInfo.workerQueue
      ? sessionInfo
      : undefined;
    if (binding && (!workerSessionInfo?.workerQueue ||
      workerSessionInfo.workerQueue !== binding.workerQueue ||
      Boolean(workerSessionInfo.exclusiveWorker) !== Boolean(binding.exclusiveWorker))) return false;
    if (pendingSessionActivities.size > 0 &&
      (!workerSessionInfo?.workerQueue ||
        record.stickyTaskQueue && workerSessionInfo.workerQueue !== record.stickyTaskQueue)) return false;
    return true;
  }

  workerCanStartSessionActivity(
    record: WorkflowRecord,
    history: readonly Uint8Array[],
    scheduled: ActivitySessionPlacement,
    workerSessionInfo?: SessionInfo,
  ): boolean {
    if (!scheduled.sessionOptions?.workflowSession) return true;
    const binding = this.workflowSessionBinding(record, history);
    return Boolean(binding && workerSessionInfo?.workerQueue === binding.workerQueue &&
      Boolean(workerSessionInfo?.exclusiveWorker) === Boolean(binding.exclusiveWorker));
  }

  private activitySessionInfo(history: readonly Uint8Array[], scheduled: ActivitySessionPlacement): SessionInfo | undefined {
    if (!scheduled.sessionOptions?.workflowSession) return undefined;
    const completedEventId = Number(scheduled.workflowTaskCompletedEventId ?? 0);
    const completed = history.find(data => historyEventId(data) === completedEventId &&
      historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED);
    const startedEventId = Number(completed
      ? eventAttributes(completed, 'workflowTaskCompletedEventAttributes')?.startedEventId ?? 0
      : 0);
    return this.workflowTaskSessionInfo(history, startedEventId);
  }

  activitySessionWorkerQueue(history: readonly Uint8Array[], scheduled: ActivitySessionPlacement): string | undefined {
    return this.activitySessionInfo(history, scheduled)?.workerQueue as string | undefined;
  }

  workflowSessionActivityScheduledEventIds(history: readonly Uint8Array[]): number[] {
    const pending = new Set<number>();
    for (const data of history) {
      const type = historyEventType(data);
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
        const attrs = eventAttributes(data, 'activityTaskScheduledEventAttributes');
        if (attrs?.sessionOptions?.workflowSession) pending.add(historyEventId(data));
        continue;
      }
      if (type !== EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED &&
        type !== EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) continue;
      const attributes = activityOutcomeAttributes(data);
      const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
      const retryState = Number(attributes?.retryState ?? 0);
      if (type === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        type === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
        retryState !== RetryState.RETRY_STATE_IN_PROGRESS) pending.delete(scheduledEventId);
    }
    return [...pending];
  }

  async sessionWorkerActivityState(
    record: WorkflowRecord,
    sessionInfo: SessionInfo,
    bindingStartedAt: number,
    now: number,
  ): Promise<{ workerIsShuttingDown: boolean; lastActivityAt: number }> {
    const workerQueue = String(sessionInfo.workerQueue ?? '');
    const heartbeat = workerQueue
      ? await this.getActiveWorkerHeartbeat(record.namespaceId, workerQueue, now)
      : undefined;
    const heartbeatInfo = heartbeat ? this.workerHeartbeatInfo(heartbeat) : undefined;
    const workerIsShuttingDown = Number(heartbeatInfo?.status ?? 0) ===
      temporal.api.enums.v1.WorkerStatus.WORKER_STATUS_SHUTTING_DOWN;
    const queueNames = [...new Set([workerQueue, record.taskQueue].filter(Boolean))];
    const queueTypes = [
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
      temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
    ];
    const pollers = (await Promise.all(queueNames.flatMap(taskQueue => queueTypes.map(taskQueueType =>
      this.host.asyncStore.listTaskQueuePollers(record.namespaceId, taskQueue, taskQueueType,
        now - this.host.sessionWorkerHeartbeatTimeoutMs),
    )))).flat();
    const lastPollAt = pollers
      .filter(poller => poller.workerInstanceKey === workerQueue)
      .reduce((latest, poller) => Math.max(latest, poller.lastPollTime), 0);
    return {
      workerIsShuttingDown,
      lastActivityAt: Math.max(heartbeat?.heartbeatTime ?? 0, lastPollAt, bindingStartedAt),
    };
  }

  async processSessionWorkerLossTimeout(
    task: LeasedTask,
    record: WorkflowRecord,
    history: readonly Uint8Array[],
  ): Promise<void> {
    const startedEventId = Number(task.triggerEventId ?? 0);
    const taskHistory = workflowTaskHistorySnapshot(history, { includeLatestStartedAttempt: false });
    const latestStarted = taskHistory.latestStartedEvent;
    if (startedEventId === 0 && latestStarted) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }
    const sessionInfo = startedEventId > 0
      ? this.workflowTaskSessionInfo(history, startedEventId)
      : this.workflowSessionBinding(record, history);
    if (!sessionInfo || sessionInfo.exclusiveWorker ||
      startedEventId > 0 && (!latestStarted || historyEventId(latestStarted) !== startedEventId) ||
      record.stickyTaskQueue !== sessionInfo.workerQueue) {
      await this.host.asyncStore.completeTask(task.taskToken);
      return;
    }

    const now = Date.now();
    const timeoutMs = this.host.sessionWorkerHeartbeatTimeoutMs;
    const bindingStartedAt = latestStarted
      ? timestampMilliseconds(decodeHistoryEvent(latestStarted).eventTime)
      : record.startTime;
    const workerState = await this.sessionWorkerActivityState(record, sessionInfo, bindingStartedAt, now);
    if (!workerState.workerIsShuttingDown && now - workerState.lastActivityAt < timeoutMs) {
      await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, record, [], {
        newTasks: [{
          ...this.host.key(record),
          kind: 'timeout',
          taskQueue: '',
          scheduledEventId: 0,
          triggerEventId: startedEventId,
          timeoutType: 'session-worker-loss',
          availableAt: Math.max(now + 1_000, workerState.lastActivityAt + timeoutMs),
        }],
      });
      return;
    }

    const pendingSessionActivities = this.workflowSessionActivityScheduledEventIds(history);
    const events: Uint8Array[] = [];
    const tasks: NewTask[] = [];
    if (pendingSessionActivities.length > 0 && taskHistory.workflowTaskState === 'none' && record.status === 'running') {
      const scheduledEventId = record.nextEventId;
      events.push(await this.host.workflowTaskScheduledEventFromHistory(scheduledEventId, record, history));
      tasks.push({ ...this.host.key(record), kind: 'workflow', taskQueue: record.taskQueue, scheduledEventId });
    }
    await this.host.asyncStore.completeTaskAndAppendHistory(task.taskToken, record, events, {
      newTasks: tasks,
      stickyTaskQueueUpdate: null,
    });
  }

  workerHeartbeatInfo(record: WorkerHeartbeatRecord): WorkerHeartbeatMessage {
    return decodeMessage<WorkerHeartbeatMessage>(temporal.api.worker.v1.WorkerHeartbeat, record.heartbeatData);
  }

  private workerHeartbeatVisibilityInfo(record: WorkerHeartbeatRecord): WorkerHeartbeatMessage {
    const heartbeat = this.workerHeartbeatInfo(record);
    delete heartbeat.activityInfo;
    return heartbeat;
  }

  async getActiveWorkerHeartbeat(
    namespaceId: string,
    workerInstanceKey: string,
    now = Date.now(),
  ): Promise<WorkerHeartbeatRecord | undefined> {
    const record = await this.host.asyncStore.getWorkerHeartbeat(namespaceId, workerInstanceKey);
    if (!record) return undefined;
    if (record.heartbeatTime >= now - this.host.workflowTaskCompletionPaginationConfigProvider.workerRegistryEntryTTL()) {
      return record;
    }
    await this.host.asyncStore.deleteWorkerHeartbeatIfCurrent(record);
    return undefined;
  }

  private async persistWorkerHeartbeat(
    namespaceId: string,
    workerInstanceKey: string,
    buildRecord: (
      current: WorkerHeartbeatRecord | undefined,
      currentHeartbeat: WorkerHeartbeatMessage | undefined,
    ) => WorkerHeartbeatRecord,
  ): Promise<void> {
    const pollerInfoFields = [
      'workflowPollerInfo', 'workflowStickyPollerInfo', 'activityPollerInfo', 'nexusPollerInfo',
    ] as const;
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const current = await this.getActiveWorkerHeartbeat(namespaceId, workerInstanceKey);
      const currentHeartbeat = current ? this.workerHeartbeatInfo(current) : undefined;
      const next = buildRecord(current, currentHeartbeat);
      if (next.namespaceId !== namespaceId || next.workerInstanceKey !== workerInstanceKey) {
        throw new Error('Worker heartbeat update identity changed');
      }

      if (currentHeartbeat) {
        const heartbeat = this.workerHeartbeatInfo(next);
        for (const field of pollerInfoFields) {
          const previousPollerInfo = currentHeartbeat[field];
          if (!previousPollerInfo) continue;
          const previousTargetPollers = Number(previousPollerInfo.targetPollers ?? 0);
          heartbeat[field] = {
            ...(heartbeat[field] ?? {}),
            targetPollers: Number.isSafeInteger(previousTargetPollers) && previousTargetPollers >= 0 &&
              previousTargetPollers <= 2_147_483_647 ? previousTargetPollers : 0,
          };
        }
        next.heartbeatData = encodeMessage(temporal.api.worker.v1.WorkerHeartbeat, heartbeat);
      }

      if (current
        ? await this.host.asyncStore.updateWorkerHeartbeatIfCurrent(current, next)
        : await this.host.asyncStore.recordWorkerHeartbeatIfAbsent(next)) {
        return;
      }
    }
    throw new RpcError(status.ABORTED, 'Worker heartbeat changed repeatedly while worker state was recorded');
  }

  private async deleteWorkerHeartbeatIfNotRefreshed(
    namespaceId: string,
    workerInstanceKey: string,
    shutdownTime: number,
  ): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const current = await this.host.asyncStore.getWorkerHeartbeat(namespaceId, workerInstanceKey);
      if (!current || current.heartbeatTime > shutdownTime) return;
      if (await this.host.asyncStore.deleteWorkerHeartbeatIfCurrent(current)) return;
    }
    throw new RpcError(status.ABORTED, 'Worker heartbeat changed repeatedly while shutdown was recorded');
  }

  async cleanupExpiredWorkerHeartbeats(): Promise<void> {
    if (this.host.workerHeartbeatCleanupClosed) return;
    if (this.host.workerHeartbeatCleanupCheck) return this.host.workerHeartbeatCleanupCheck;
    const check = this.runWorkerHeartbeatCleanup().finally(() => {
      if (this.host.workerHeartbeatCleanupCheck === check) this.host.workerHeartbeatCleanupCheck = undefined;
    });
    this.host.workerHeartbeatCleanupCheck = check;
    return check;
  }

  private async runWorkerHeartbeatCleanup(): Promise<void> {
    const namespaces = await this.host.asyncStore.listNamespaces();
    if (namespaces.length === 0) {
      this.host.workerHeartbeatCleanupNamespaceCursor = '';
      return;
    }
    const previousIndex = namespaces.findIndex(namespace => namespace.id === this.host.workerHeartbeatCleanupNamespaceCursor);
    const startIndex = previousIndex < 0 ? 0 : (previousIndex + 1) % namespaces.length;
    const namespaceCount = Math.min(4, namespaces.length);
    const cutoffTime = Date.now() - this.host.workflowTaskCompletionPaginationConfigProvider.workerRegistryEntryTTL();
    for (let offset = 0; offset < namespaceCount; offset++) {
      if (this.host.workerHeartbeatCleanupClosed) return;
      const namespace = namespaces[(startIndex + offset) % namespaces.length]!;
      await this.host.asyncStore.pruneExpiredWorkerHeartbeats(namespace.id, cutoffTime, 256);
      this.host.workerHeartbeatCleanupNamespaceCursor = namespace.id;
    }
  }

  async cleanupExpiredWorkerHeartbeatGroups(): Promise<void> {
    if (this.host.workerHeartbeatLeaseClosed) return;
    if (this.host.workerHeartbeatLeaseCheck) return this.host.workerHeartbeatLeaseCheck;
    const check = this.runWorkerHeartbeatGroupLeaseCleanup().finally(() => {
      if (this.host.workerHeartbeatLeaseCheck === check) this.host.workerHeartbeatLeaseCheck = undefined;
    });
    this.host.workerHeartbeatLeaseCheck = check;
    return check;
  }

  private async runWorkerHeartbeatGroupLeaseCleanup(): Promise<void> {
    const now = Date.now();
    const groups = await this.host.asyncStore.listExpiredWorkerHeartbeatGroups(now, 128);
    for (const expired of groups) {
      if (this.host.workerHeartbeatLeaseClosed) return;
      let group = await this.host.asyncStore.getWorkerHeartbeatGroup(expired.namespaceId, expired.workerGroupingKey);
      if (!group || group.state === 'expired') continue;
      if (group.state === 'active' && group.leaseExpiresAt !== null && group.leaseExpiresAt <= now) {
        const pendingExpiryRuns = group.pendingExpiryRuns.map(run => ({
          ...run,
          activityTaskTokens: [...run.activityTaskTokens],
        }));
        if (group.activityTaskTokens.length > 0) pendingExpiryRuns.push({
          runId: group.runId,
          heartbeatTimeoutMs: group.heartbeatTimeoutMs,
          leaseExpiresAt: group.leaseExpiresAt,
          activityTaskTokens: [...group.activityTaskTokens],
        });
        const expiringBase: WorkerHeartbeatGroupRecord = {
          ...group,
          revision: group.revision + 1,
          leaseExpiresAt: null,
          expiryScanAt: null,
          state: pendingExpiryRuns.length ? 'expiring' : 'expired',
          activityTaskTokens: [],
          pendingExpiryRuns,
        };
        const expiring = {
          ...expiringBase,
          expiryScanAt: workerHeartbeatGroupExpiryScanTime(expiringBase),
        };
        if (!await this.host.asyncStore.updateWorkerHeartbeatGroupIfCurrent(group, expiring)) continue;
        group = expiring;
      }

      for (const pendingRun of [...group.pendingExpiryRuns]) {
        if (pendingRun.leaseExpiresAt > now) continue;
        for (const taskToken of [...pendingRun.activityTaskTokens]) {
          if (this.host.workerHeartbeatLeaseClosed) return;
          const current = await this.host.asyncStore.getWorkerHeartbeatGroup(group.namespaceId, group.workerGroupingKey);
          const currentRun = current?.pendingExpiryRuns.find(run => run.runId === pendingRun.runId);
          if (!current || !currentRun || !currentRun.activityTaskTokens.includes(taskToken)) continue;
          if (!await this.expireWorkerHeartbeatBoundActivity(current, currentRun, taskToken)) continue;
          for (let attempt = 0; attempt < 16; attempt++) {
            const refreshed = await this.host.asyncStore.getWorkerHeartbeatGroup(group.namespaceId, group.workerGroupingKey);
            const refreshedRun = refreshed?.pendingExpiryRuns.find(run => run.runId === pendingRun.runId);
            if (!refreshed || !refreshedRun || !refreshedRun.activityTaskTokens.includes(taskToken)) break;
            const pendingExpiryRuns = refreshed.pendingExpiryRuns.flatMap(run => {
              if (run.runId !== pendingRun.runId) return [run];
              const activityTaskTokens = run.activityTaskTokens.filter(token => token !== taskToken);
              return activityTaskTokens.length ? [{ ...run, activityTaskTokens }] : [];
            });
            const nextState = refreshed.state === 'active'
              ? 'active' : pendingExpiryRuns.length ? 'expiring' : 'expired';
            const nextBase: WorkerHeartbeatGroupRecord = {
              ...refreshed,
              revision: refreshed.revision + 1,
              state: nextState,
              leaseExpiresAt: nextState === 'expired' ? null : refreshed.leaseExpiresAt,
              expiryScanAt: null,
              pendingExpiryRuns,
            };
            const next = { ...nextBase, expiryScanAt: workerHeartbeatGroupExpiryScanTime(nextBase) };
            if (await this.host.asyncStore.updateWorkerHeartbeatGroupIfCurrent(refreshed, next)) break;
          }
        }
      }
    }
  }

  private async expireWorkerHeartbeatBoundActivity(
    group: WorkerHeartbeatGroupRecord,
    expiryRun: WorkerHeartbeatPendingExpiryRun,
    taskToken: string,
  ): Promise<boolean> {
    const currentGroup = await this.host.asyncStore.getWorkerHeartbeatGroup(group.namespaceId, group.workerGroupingKey);
    const currentExpiryRun = currentGroup?.pendingExpiryRuns.find(run => run.runId === expiryRun.runId);
    if (!currentGroup || !currentExpiryRun || !currentExpiryRun.activityTaskTokens.includes(taskToken)) return true;
    const task = await this.host.asyncStore.getTaskByToken(taskToken);
    if (!task || task.kind !== 'activity') return true;
    const historyShardId = task.historyShardId ?? workflowHistoryShardId(
      task.namespaceId, task.workflowId, this.host.clusterRuntimeInfo.historyShardCount,
    );
    if (!await this.host.asyncStore.ownsHistoryShard(historyShardId)) return false;
    const key = this.host.key(task);
    const record = await this.host.asyncStore.getWorkflow(key);
    if (!record) {
      await this.host.asyncStore.completeTask(taskToken);
      return true;
    }
    const history = await this.host.asyncStore.listHistory(key);
    const scheduledEventId = task.scheduledEventId;
    const started = this.host.latestActivityStart(history, scheduledEventId);
    const executionState = await this.host.asyncStore.getActivityExecutionState(key, scheduledEventId);
    const activityIsStarted = executionState?.state === 'started' || Boolean(started &&
      this.host.activityAttemptIsRunning(history, scheduledEventId));
    const timeoutTask: LeasedTask & { workerHeartbeatLeaseTimeoutMs: number } = {
      ...task,
      kind: 'timeout',
      taskQueue: '',
      timeoutType: activityIsStarted ? 'activity-heartbeat' : 'activity-schedule-to-start',
      availableAt: Date.now(),
      ...(started ? { triggerEventId: historyEventId(started) } : {}),
      workerHeartbeatLeaseTimeoutMs: Math.max(1, expiryRun.heartbeatTimeoutMs),
    };
    try {
      await this.host.processActivityTimeout(timeoutTask, record, history);
    } catch (error) {
      if (error instanceof RpcError && error.code === status.NOT_FOUND) return true;
      throw error;
    }
    return true;
  }

  private workerListInfo(record: WorkerHeartbeatRecord): Record<string, unknown> {
    const heartbeat = this.workerHeartbeatInfo(record);
    const hostInfo = heartbeat.hostInfo ?? {};
    return {
      workerInstanceKey: record.workerInstanceKey,
      workerIdentity: String(heartbeat.workerIdentity ?? ''),
      taskQueue: String(heartbeat.taskQueue ?? ''),
      deploymentVersion: heartbeat.deploymentVersion,
      sdkName: String(heartbeat.sdkName ?? ''),
      sdkVersion: String(heartbeat.sdkVersion ?? ''),
      status: Number(heartbeat.status ?? temporal.api.enums.v1.WorkerStatus.WORKER_STATUS_UNSPECIFIED),
      startTime: heartbeat.startTime,
      hostName: String(hostInfo.hostName ?? ''),
      workerGroupingKey: record.workerGroupingKey || String(hostInfo.workerGroupingKey ?? ''),
      processId: String(hostInfo.processId ?? ''),
      plugins: heartbeat.plugins ?? [],
      drivers: heartbeat.drivers ?? [],
    };
  }

  private parseWorkerQuery(query: string): VisibilityQueryExpression | undefined {
    const indexedValueType = temporal.api.enums.v1.IndexedValueType;
    const keyword = indexedValueType.INDEXED_VALUE_TYPE_KEYWORD;
    const datetime = indexedValueType.INDEXED_VALUE_TYPE_DATETIME;
    const workerAttributes = {
      WorkerInstanceKey: keyword,
      WorkerIdentity: keyword,
      HostName: keyword,
      TaskQueue: keyword,
      DeploymentName: keyword,
      BuildId: keyword,
      SdkName: keyword,
      SdkVersion: keyword,
      WorkerStatus: keyword,
      Status: keyword,
      status: keyword,
      StartTime: datetime,
      HeartbeatTime: datetime,
    };
    try {
      const expression = parseVisibilityQueryExpression(query, workerAttributes, {}, Date.now(), {
        allowUnaryNot: false,
        allowNotBetween: true,
        allowNow: false,
        datetimeNumbersAreSeconds: true,
        requireRfc3339DateString: true,
      });
      const validate = (node: VisibilityQueryExpression): void => {
        if (node.kind === 'and' || node.kind === 'or') {
          validate(node.left);
          validate(node.right);
          return;
        }
        if (node.kind === 'not') {
          if (node.expression.kind !== 'predicate' || node.expression.operator !== 'BETWEEN' ||
            !['StartTime', 'HeartbeatTime'].includes(node.expression.attributeName)) {
            throw new VisibilityQueryError('not expression is not supported');
          }
          validate(node.expression);
          return;
        }
        if (node.kind !== 'predicate') return;
        const isTimeField = node.attributeName === 'StartTime' || node.attributeName === 'HeartbeatTime';
        const allowedOperators = isTimeField
          ? new Set(['=', '!=', '>', '>=', '<', '<=', 'BETWEEN', 'IS NULL', 'IS NOT NULL'])
          : new Set(['=', '!=', 'STARTS_WITH', 'NOT STARTS_WITH', 'IS NULL', 'IS NOT NULL']);
        if (!allowedOperators.has(node.operator)) {
          throw new VisibilityQueryError(`${node.operator} is not supported for worker field ${node.attributeName}`);
        }
        if (!isTimeField && node.values.some(value => value === '')) {
          throw new VisibilityQueryError(`${node.attributeName} cannot be compared to an empty value`);
        }
      };
      if (expression) validate(expression);
      return expression;
    } catch (error) {
      throw new RpcError(status.INVALID_ARGUMENT, error instanceof Error ? error.message : String(error));
    }
  }

  private workerMatchesQuery(
    record: WorkerHeartbeatRecord,
    expression: VisibilityQueryExpression | undefined,
    includeSystemWorkers: boolean,
    minimumHeartbeatTime: number,
  ): boolean {
    if (record.heartbeatTime < minimumHeartbeatTime) return false;
    const heartbeat = this.workerHeartbeatInfo(record);
    const isSystemWorker = record.isSystemWorker ?? String(heartbeat.taskQueue ?? '').startsWith('temporal-sys-');
    if (!includeSystemWorkers && isSystemWorker) return false;
    if (!expression) return true;
    const hostInfo = heartbeat.hostInfo ?? {};
    const version = heartbeat.deploymentVersion ?? {};
    const statusValue = Number(heartbeat.status ?? temporal.api.enums.v1.WorkerStatus.WORKER_STATUS_UNSPECIFIED);
    const workerStatuses = temporal.api.enums.v1.WorkerStatus as unknown as Record<number, string>;
    const statusName = workerStatuses[statusValue] ?? `WorkerStatus(${statusValue})`;
    const stringValues: Record<string, string> = {
      WorkerInstanceKey: record.workerInstanceKey,
      WorkerIdentity: String(heartbeat.workerIdentity ?? ''),
      HostName: String(hostInfo.hostName ?? ''),
      TaskQueue: String(heartbeat.taskQueue ?? ''),
      DeploymentName: String(version.deploymentName ?? ''),
      BuildId: String(version.buildId ?? ''),
      SdkName: String(heartbeat.sdkName ?? ''),
      SdkVersion: String(heartbeat.sdkVersion ?? ''),
      WorkerStatus: statusName,
      Status: statusName,
      status: statusName,
    };
    const startTime = heartbeat.startTime;
    const heartbeatTime = heartbeat.heartbeatTime;
    const timeValues: Record<string, { value: number; present: boolean }> = {
      StartTime: {
        value: startTime ? timestampMilliseconds(startTime) : Date.parse('0001-01-01T00:00:00Z'),
        present: startTime !== undefined && startTime !== null,
      },
      HeartbeatTime: {
        value: heartbeatTime ? timestampMilliseconds(heartbeatTime) : Date.parse('0001-01-01T00:00:00Z'),
        present: heartbeatTime !== undefined && heartbeatTime !== null,
      },
    };
    const evaluate = (node: VisibilityQueryExpression): boolean => {
      if (node.kind === 'and') return evaluate(node.left) && evaluate(node.right);
      if (node.kind === 'or') return evaluate(node.left) || evaluate(node.right);
      if (node.kind === 'not') {
        const range = node.expression;
        if (range.kind !== 'predicate' || range.operator !== 'BETWEEN' ||
          !['StartTime', 'HeartbeatTime'].includes(range.attributeName)) return false;
        const time = timeValues[range.attributeName]!;
        if (!time.present) return false;
        const [lower, upper] = range.values.map(Number);
        return time.value < lower! || time.value > upper!;
      }
      if (node.kind !== 'predicate') return false;
      const isTimeField = node.attributeName === 'StartTime' || node.attributeName === 'HeartbeatTime';
      if (node.operator === 'IS NULL') {
        return isTimeField ? !timeValues[node.attributeName]!.present : stringValues[node.attributeName] === '';
      }
      if (node.operator === 'IS NOT NULL') {
        return isTimeField ? timeValues[node.attributeName]!.present : stringValues[node.attributeName] !== '';
      }
      if (isTimeField) {
        const actual = timeValues[node.attributeName]!.value;
        const expected = node.values.map(Number);
        if (node.operator === 'BETWEEN' && !timeValues[node.attributeName]!.present) return false;
        switch (node.operator) {
          case '=': return actual === expected[0];
          case '!=': return actual !== expected[0];
          case '>': return actual > expected[0]!;
          case '>=': return actual >= expected[0]!;
          case '<': return actual < expected[0]!;
          case '<=': return actual <= expected[0]!;
          case 'BETWEEN': return actual >= expected[0]! && actual <= expected[1]!;
          default: return false;
        }
      }
      const actual = stringValues[node.attributeName]!;
      const expected = String(node.values[0] ?? '');
      switch (node.operator) {
        case '=': return actual === expected;
        case '!=': return actual !== expected;
        case 'STARTS_WITH': return actual.startsWith(expected);
        case 'NOT STARTS_WITH': return !actual.startsWith(expected);
        default: return false;
      }
    };
    return evaluate(expression);
  }

  async recordWorkerHeartbeat(
    // `version` is added to the message at runtime by src/temporal-proto.ts.
    request: RecordWorkerHeartbeatRequest,
    principalType: unknown,
  ): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const heartbeats = request.workerHeartbeat;
    if (!Array.isArray(heartbeats)) throw new RpcError(status.INVALID_ARGUMENT, 'workerHeartbeat is required');
    const groupingKey = String(request.resourceId ?? heartbeats[0]?.hostInfo?.workerGroupingKey ?? '');
    for (const input of heartbeats) {
      const workerInstanceKey = required(input.workerInstanceKey, 'workerHeartbeat.workerInstanceKey');
      const now = Date.now();
      const workerStatus = Number(input.status ?? temporal.api.enums.v1.WorkerStatus.WORKER_STATUS_UNSPECIFIED);
      if (workerStatus === temporal.api.enums.v1.WorkerStatus.WORKER_STATUS_SHUTDOWN) {
        await this.deleteWorkerHeartbeatIfNotRefreshed(namespace.id, workerInstanceKey, now);
        continue;
      }
      await this.persistWorkerHeartbeat(namespace.id, workerInstanceKey, (previous, previousHeartbeat) => {
        const workerGroupingKey = String(input.hostInfo?.workerGroupingKey ?? groupingKey);
        const heartbeat = {
          ...input,
          workerInstanceKey,
          ...(input.hostInfo || workerGroupingKey ? {
            hostInfo: {
              ...(input.hostInfo ?? {}),
              ...(workerGroupingKey ? { workerGroupingKey } : {}),
            },
          } : {}),
          startTime: input.startTime ?? previousHeartbeat?.startTime ?? timestamp(now),
          heartbeatTime: timestamp(now),
          elapsedSinceLastHeartbeat: durationSeconds(previous ? Math.max(0, now - previous.heartbeatTime) : 0),
        };
        delete heartbeat.activityInfo;
        const taskQueue = String(input.taskQueue ?? previousHeartbeat?.taskQueue ?? '');
        return {
          namespaceId: namespace.id,
          workerInstanceKey,
          workerGroupingKey,
          isSystemWorker: typeof principalType === 'string'
            ? principalType === 'temporal'
            : taskQueue.startsWith('temporal-sys-'),
          heartbeatData: encodeMessage(temporal.api.worker.v1.WorkerHeartbeat, heartbeat),
          heartbeatTime: now,
        };
      });
    }
    const version = request.version;
    if (version && this.host.namespaceCapabilitiesForNamespace(namespace.name).automaticActivityRescheduling) {
      return this.acceptWorkerActivityReport(namespace.id, namespace.name, groupingKey, request, heartbeats, version);
    }
    return {};
  }

  private async acceptWorkerActivityReport(
    namespaceId: string,
    namespaceName: string,
    groupingKey: string,
    request: RecordWorkerHeartbeatRequest,
    heartbeats: readonly WorkerHeartbeatMessage[],
    version: HeartbeatVersion,
  ): Promise<unknown> {
    if (!groupingKey) throw new RpcError(status.INVALID_ARGUMENT, 'resourceId worker grouping key is required');
    const currentVersion = String(version.currentVersion ?? '');
    if (!/^\d+$/.test(currentVersion) || BigInt(currentVersion) > (1n << 63n) - 1n) {
      throw new RpcError(status.INVALID_ARGUMENT, 'version.currentVersion must be a non-negative int64');
    }
    const rawAckToken = version.lastAckToken;
    const previousAckToken = rawAckToken instanceof Uint8Array
      ? Buffer.from(rawAckToken).toString('base64url') : '';
    const digest = createHash('sha256')
      .update(encodeMessage(temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest, request))
      .digest('hex');
    const now = Date.now();
    const heartbeatTimeoutMs = this.workerHeartbeatTimeoutMsForRequest(request.heartbeatTimeout, namespaceName);
    const operations = heartbeats.flatMap(heartbeat =>
      heartbeat.activityInfo?.delta?.bindings ?? [])
      .flatMap(binding => {
        const operation = Number(binding.operation ?? 0);
        if (operation !== 1 && operation !== 2) return [];
        const token = binding.taskToken;
        if (!(token instanceof Uint8Array) || token.byteLength === 0) {
          throw new RpcError(status.INVALID_ARGUMENT, 'activityInfo task bindings require a non-empty taskToken');
        }
        return [{ operation, taskToken: taskTokenString(token) }];
      });
    const applyOperations = (
      activityTokens: readonly string[],
      pendingRuns: readonly WorkerHeartbeatPendingExpiryRun[],
    ): { activityTaskTokens: string[]; pendingExpiryRuns: WorkerHeartbeatPendingExpiryRun[] } => {
      const active = new Set(activityTokens);
      const pending = pendingRuns.map(run => ({ ...run, activityTaskTokens: [...run.activityTaskTokens] }));
      for (const operation of operations) {
        if (operation.operation === 1) {
          active.add(operation.taskToken);
        } else {
          active.delete(operation.taskToken);
          for (const run of pending) {
            run.activityTaskTokens = run.activityTaskTokens.filter(token => token !== operation.taskToken);
          }
        }
      }
      return {
        activityTaskTokens: [...active].sort(),
        pendingExpiryRuns: pending.filter(run => run.activityTaskTokens.length > 0),
      };
    };
    const makeRecord = (
      state: WorkerHeartbeatGroupRecord['state'],
      revision: number,
      runId: string,
      versionValue: string,
      ackToken: string,
      requestDigest: string,
      timeoutMs: number,
      pendingExpiryRuns: WorkerHeartbeatPendingExpiryRun[],
      activityTaskTokens: string[],
      leaseExpiresAt = timeoutMs < 0 ? null : now + timeoutMs,
    ): WorkerHeartbeatGroupRecord => {
      const next: WorkerHeartbeatGroupRecord = {
        namespaceId,
        workerGroupingKey: groupingKey,
        runId,
        revision,
        currentVersion: versionValue,
        lastAckToken: ackToken,
        lastRequestDigest: requestDigest,
        heartbeatTime: now,
        heartbeatTimeoutMs: timeoutMs,
        leaseExpiresAt,
        expiryScanAt: null,
        state,
        activityTaskTokens,
        pendingExpiryRuns,
      };
      return { ...next, expiryScanAt: workerHeartbeatGroupExpiryScanTime(next) };
    };
    // The generated enums lack WorkerHeartbeatStatus: src/temporal-proto.ts adds it at runtime.
    const heartbeatStatus = (temporal.api.enums.v1 as unknown as { WorkerHeartbeatStatus: WorkerHeartbeatStatusEnum })
      .WorkerHeartbeatStatus;
    const accepted = (ackToken: string): unknown => ({
      status: heartbeatStatus.WORKER_HEARTBEAT_STATUS_ACCEPTED,
      ackToken: Buffer.from(ackToken, 'base64url'),
    });
    const unspecified = (): unknown => ({
      status: heartbeatStatus.WORKER_HEARTBEAT_STATUS_UNSPECIFIED,
    });

    for (let attempt = 0; attempt < 32; attempt++) {
      const current = await this.host.asyncStore.getWorkerHeartbeatGroup(namespaceId, groupingKey);
      if (!current) {
        const applied = applyOperations([], []);
        const created = makeRecord('active', 1, randomUUID(), currentVersion,
          randomBytes(24).toString('base64url'), digest, heartbeatTimeoutMs,
          applied.pendingExpiryRuns, applied.activityTaskTokens);
        if (await this.host.asyncStore.recordWorkerHeartbeatGroupIfAbsent(created)) return accepted(created.lastAckToken);
        continue;
      }
      const receivedVersion = BigInt(currentVersion);
      const storedVersion = BigInt(current.currentVersion);
      const sameVersion = receivedVersion === storedVersion;
      if (sameVersion && digest !== current.lastRequestDigest) {
          throw new RpcError(status.INVALID_ARGUMENT, 'A worker heartbeat version was reused with a different request');
      }
      const staleVersion = receivedVersion < storedVersion;
      const leaseExpired = current.state !== 'active' ||
        current.leaseExpiresAt !== null && current.leaseExpiresAt <= now;
      if (!leaseExpired) {
        if (sameVersion || staleVersion) return accepted(current.lastAckToken);
        if (previousAckToken !== current.lastAckToken) return unspecified();
        const applied = applyOperations(current.activityTaskTokens, current.pendingExpiryRuns);
        const next = makeRecord('active', current.revision + 1, current.runId, currentVersion,
          randomBytes(24).toString('base64url'), digest, heartbeatTimeoutMs,
          applied.pendingExpiryRuns, applied.activityTaskTokens);
        if (await this.host.asyncStore.updateWorkerHeartbeatGroupIfCurrent(current, next)) return accepted(next.lastAckToken);
        continue;
      }

      const pendingExpiryRuns = current.pendingExpiryRuns.map(run => ({
        ...run,
        activityTaskTokens: [...run.activityTaskTokens],
      }));
      if (current.state === 'active' && current.leaseExpiresAt !== null &&
        current.leaseExpiresAt <= now && current.activityTaskTokens.length > 0) {
        pendingExpiryRuns.push({
          runId: current.runId,
          heartbeatTimeoutMs: current.heartbeatTimeoutMs,
          leaseExpiresAt: current.leaseExpiresAt,
          activityTaskTokens: [...current.activityTaskTokens],
        });
      }
      const replayOrStale = sameVersion || staleVersion;
      const applied = replayOrStale
        ? { activityTaskTokens: [] as string[], pendingExpiryRuns }
        : applyOperations([], pendingExpiryRuns);
      const nextVersion = replayOrStale ? current.currentVersion : currentVersion;
      const nextAckToken = replayOrStale ? current.lastAckToken : randomBytes(24).toString('base64url');
      const nextDigest = replayOrStale ? current.lastRequestDigest : digest;
      const restarted = makeRecord('active', current.revision + 1, randomUUID(), nextVersion,
        nextAckToken, nextDigest, heartbeatTimeoutMs, applied.pendingExpiryRuns, applied.activityTaskTokens);
      if (await this.host.asyncStore.updateWorkerHeartbeatGroupIfCurrent(current, restarted)) {
        return accepted(restarted.lastAckToken);
      }
    }
    throw new RpcError(status.ABORTED, 'Worker heartbeat group changed repeatedly while the report was recorded');
  }

  private workerHeartbeatTimeoutMsForRequest(value: unknown, namespaceName: string): number {
    if (value === undefined || value === null) {
      return this.host.workflowTaskCompletionPaginationConfigProvider.workerHeartbeatLeaseTimeoutMsForNamespace(namespaceName);
    }
    if (typeof value !== 'object' || Array.isArray(value)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'heartbeatTimeout must be a protobuf Duration');
    }
    const duration = value as { seconds?: unknown; nanos?: unknown };
    const secondsText = String(duration.seconds ?? 0);
    if (!/^-?\d+$/.test(secondsText)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'heartbeatTimeout.seconds must be an integer');
    }
    const seconds = BigInt(secondsText);
    if (seconds < -(1n << 63n) || seconds > (1n << 63n) - 1n) {
      throw new RpcError(status.INVALID_ARGUMENT, 'heartbeatTimeout.seconds is outside the int64 range');
    }
    const nanos = Number(duration.nanos ?? 0);
    if (!Number.isInteger(nanos) || nanos < -999_999_999 || nanos > 999_999_999 ||
      seconds > 0n && nanos < 0 || seconds < 0n && nanos > 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'heartbeatTimeout is not a valid protobuf Duration');
    }
    const totalNanos = seconds * 1_000_000_000n + BigInt(nanos);
    if (totalNanos < 0n) return -1;
    if (totalNanos === 0n) {
      return this.host.workflowTaskCompletionPaginationConfigProvider.workerHeartbeatLeaseTimeoutMsForNamespace(namespaceName);
    }
    const milliseconds = (totalNanos + 999_999n) / 1_000_000n;
    const maximumMilliseconds = 100n * 365n * 24n * 60n * 60n * 1000n;
    return Number(milliseconds > maximumMilliseconds ? maximumMilliseconds : milliseconds);
  }

  async fetchWorkerConfig(request: ApiRequest<Temporal.api.workflowservice.v1.IFetchWorkerConfigRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const resourceId = required(request.resourceId, 'resourceId');
    const workerInstanceKey = String(request.selector?.workerInstanceKey ?? '');
    const workerConfig = await this.host.asyncStore.getWorkerConfig(namespace.id, resourceId, workerInstanceKey);
    return { workerConfig };
  }

  async updateWorkerConfig(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkerConfigRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const resourceId = required(request.resourceId, 'resourceId');
    const selector = request.selector;
    const workerInstanceKey = String(selector?.workerInstanceKey ?? '');
    const supplied = request.workerConfig;
    const paths = ((request.updateMask?.paths as unknown[] | undefined) ?? (supplied ? Object.keys(supplied) : []))
      .map(path => String(path).replaceAll(/_([a-z])/g, (_, letter: string) => letter.toUpperCase()));
    if (!supplied || !paths.length) throw new RpcError(status.INVALID_ARGUMENT, 'workerConfig and updateMask.paths are required');

    const allowed = new Set([
      'workflowCacheSize',
      'simplePollerBehavior', 'simplePollerBehavior.maxPollers',
      'autoscalingPollerBehavior', 'autoscalingPollerBehavior.minPollers',
      'autoscalingPollerBehavior.maxPollers', 'autoscalingPollerBehavior.initialPollers',
      'pollerBehavior',
    ]);
    const config: WorkerConfigLayer = await this.host.asyncStore.getWorkerConfigLayer(
      namespace.id, resourceId, workerInstanceKey,
    );
    const readPath = (value: Temporal.api.sdk.v1.IWorkerConfig, segments: string[]): unknown => segments.reduce<unknown>((current, segment) =>
      current && typeof current === 'object' ? (current as Record<string, unknown>)[segment] : undefined, value);
    for (const path of paths) {
      if (!allowed.has(path)) throw new RpcError(status.INVALID_ARGUMENT, `Unsupported worker config field ${path}`);
      if (path === 'pollerBehavior') {
        const selected = String(supplied.pollerBehavior ?? (supplied.simplePollerBehavior ? 'simplePollerBehavior'
          : supplied.autoscalingPollerBehavior ? 'autoscalingPollerBehavior' : ''));
        if (selected === 'simplePollerBehavior' && supplied.simplePollerBehavior) {
          config.simplePollerBehavior = { ...supplied.simplePollerBehavior };
          delete config.autoscalingPollerBehavior;
          config.pollerBehavior = selected;
        } else if (selected === 'autoscalingPollerBehavior' && supplied.autoscalingPollerBehavior) {
          config.autoscalingPollerBehavior = { ...supplied.autoscalingPollerBehavior };
          delete config.simplePollerBehavior;
          config.pollerBehavior = selected;
        } else {
          delete config.simplePollerBehavior;
          delete config.autoscalingPollerBehavior;
          delete config.pollerBehavior;
        }
        continue;
      }
      const segments = path.split('.');
      const root = segments[0]!;
      const value = readPath(supplied, segments);
      if (segments.length === 1) {
        if (value === undefined) delete config[root];
        else config[root] = value;
      } else {
        const nested = (config[root] ?? {}) as Record<string, unknown>;
        const leaf = segments.at(-1)!;
        if (value === undefined) delete nested[leaf];
        else nested[leaf] = value;
        if (Object.keys(nested).length) config[root] = nested;
        else delete config[root];
      }
      if (root === 'simplePollerBehavior' && value !== undefined) {
        delete config.autoscalingPollerBehavior;
        config.pollerBehavior = root;
      } else if (root === 'autoscalingPollerBehavior' && value !== undefined) {
        delete config.simplePollerBehavior;
        config.pollerBehavior = root;
      } else if (root === config.pollerBehavior && value === undefined) {
        delete config.pollerBehavior;
      }
    }

    const effectiveConfig = workerInstanceKey
      ? mergeWorkerConfigLayers(await this.host.asyncStore.getWorkerConfigLayer(namespace.id, resourceId, ''), config)
      : config;
    if (effectiveConfig.workflowCacheSize !== undefined &&
      (!Number.isInteger(Number(effectiveConfig.workflowCacheSize)) || Number(effectiveConfig.workflowCacheSize) < 0)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'workflowCacheSize must be a non-negative integer');
    }
    const simple = effectiveConfig.simplePollerBehavior;
    if (simple && (!Number.isInteger(Number(simple.maxPollers)) || Number(simple.maxPollers) < 0)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'simplePollerBehavior.maxPollers must be a non-negative integer');
    }
    const autoscaling = effectiveConfig.autoscalingPollerBehavior;
    if (autoscaling) {
      const minPollers = Number(autoscaling.minPollers);
      const maxPollers = Number(autoscaling.maxPollers);
      const initialPollers = Number(autoscaling.initialPollers);
      if (!Number.isInteger(minPollers) || minPollers < 1 || !Number.isInteger(maxPollers) || maxPollers < minPollers ||
        !Number.isInteger(initialPollers) || initialPollers < minPollers || initialPollers > maxPollers) {
        throw new RpcError(status.INVALID_ARGUMENT, 'autoscalingPollerBehavior requires 1 <= minPollers <= initialPollers <= maxPollers');
      }
    }

    await this.host.asyncStore.setWorkerConfig({ namespaceId: namespace.id, resourceId, workerInstanceKey, config, updatedAt: Date.now() });
    return workerInstanceKey ? { workerConfig: await this.host.asyncStore.getWorkerConfig(namespace.id, resourceId, workerInstanceKey) } : {};
  }

  async listWorkers(request: ApiRequest<Temporal.api.workflowservice.v1.IListWorkersRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const pageSize = boundedPageSize(request.pageSize);
    const queryText = String(request.query ?? '');
    const query = this.parseWorkerQuery(queryText);
    const includeSystemWorkers = request.includeSystemWorkers === true;
    const requestIdentity = JSON.stringify(['ListWorkers', namespace.id, queryText, includeSystemWorkers]);
    const offset = decodeOffsetPageToken(request.nextPageToken, requestIdentity);
    const minimumHeartbeatTime = Date.now() - this.host.workflowTaskCompletionPaginationConfigProvider.workerRegistryEntryTTL();
    const matches = await this.host.asyncStore.listWorkerHeartbeats(
      namespace.id,
      pageSize + 1,
      offset,
      minimumHeartbeatTime,
      record => this.workerMatchesQuery(record, query, includeSystemWorkers, minimumHeartbeatTime),
    );
    const hasMore = matches.length > pageSize;
    const page = matches.slice(0, pageSize);
    const nextOffset = offset + page.length;
    const info = page.map(record => ({ workerHeartbeat: this.workerHeartbeatVisibilityInfo(record) }));
    return {
      workersInfo: info,
      workers: page.map(record => this.workerListInfo(record)),
      nextPageToken: hasMore ? encodeOffsetPageToken(nextOffset, requestIdentity) : new Uint8Array(),
    };
  }

  async countWorkers(request: ApiRequest<Temporal.api.workflowservice.v1.ICountWorkersRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const query = this.parseWorkerQuery(String(request.query ?? ''));
    const includeSystemWorkers = request.includeSystemWorkers === true;
    const minimumHeartbeatTime = Date.now() - this.host.workflowTaskCompletionPaginationConfigProvider.workerRegistryEntryTTL();
    const count = await this.host.asyncStore.countWorkerHeartbeats(
      namespace.id,
      minimumHeartbeatTime,
      record => this.workerMatchesQuery(record, query, includeSystemWorkers, minimumHeartbeatTime),
    );
    return { count };
  }

  async describeWorker(request: ApiRequest<Temporal.api.workflowservice.v1.IDescribeWorkerRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const workerInstanceKey = required(request.workerInstanceKey, 'workerInstanceKey');
    const record = await this.getActiveWorkerHeartbeat(namespace.id, workerInstanceKey);
    if (!record) throw new RpcError(status.NOT_FOUND, `Worker ${workerInstanceKey} was not found`);
    return { workerInfo: { workerHeartbeat: this.workerHeartbeatVisibilityInfo(record) } };
  }

  async shutdownWorker(request: ApiRequest<Temporal.api.workflowservice.v1.IShutdownWorkerRequest>): Promise<unknown> {
    const namespace = await this.host.getNamespaceAsync(request.namespace);
    const stickyTaskQueue = String(request.stickyTaskQueue ?? '');
    const workerHeartbeat = request.workerHeartbeat;
    const workerInstanceKey = String(request.workerInstanceKey ?? workerHeartbeat?.workerInstanceKey ?? '');
    const previous = workerInstanceKey
      ? await this.getActiveWorkerHeartbeat(namespace.id, workerInstanceKey)
      : undefined;
    const previousHeartbeat: WorkerHeartbeatMessage = previous ? this.workerHeartbeatInfo(previous) : {};
    const workerSessionOptions = workerHeartbeat?.sessionOptions ?? previousHeartbeat.sessionOptions;
    const singleSession = Boolean(workerSessionOptions?.singleSession);
    const multiSession = Boolean(workerSessionOptions?.multiSession);
    const now = Date.now();
    if (workerInstanceKey) {
      await this.persistWorkerHeartbeat(namespace.id, workerInstanceKey, (current, currentHeartbeat) => {
        const existingHeartbeat: WorkerHeartbeatMessage = currentHeartbeat ?? {};
        const hostInfo: Temporal.api.worker.v1.IWorkerHostInfo = workerHeartbeat?.hostInfo ?? existingHeartbeat.hostInfo ?? {};
        const groupingKey = String(hostInfo.workerGroupingKey ?? current?.workerGroupingKey ?? '');
        const heartbeat = {
          ...existingHeartbeat,
          ...(workerHeartbeat ?? {}),
          workerInstanceKey,
          workerIdentity: workerHeartbeat?.workerIdentity ?? request.identity ?? existingHeartbeat.workerIdentity ?? '',
          taskQueue: workerHeartbeat?.taskQueue ?? request.taskQueue ?? existingHeartbeat.taskQueue ?? '',
          status: temporal.api.enums.v1.WorkerStatus.WORKER_STATUS_SHUTTING_DOWN,
          startTime: workerHeartbeat?.startTime ?? existingHeartbeat.startTime ?? timestamp(now),
          ...(Object.keys(hostInfo).length || groupingKey ? {
            hostInfo: { ...hostInfo, ...(groupingKey ? { workerGroupingKey: groupingKey } : {}) },
          } : {}),
        };
        return {
          namespaceId: namespace.id,
          workerInstanceKey,
          workerGroupingKey: groupingKey,
          isSystemWorker: current?.isSystemWorker ?? String(heartbeat.taskQueue ?? '').startsWith('temporal-sys-'),
          heartbeatData: encodeMessage(temporal.api.worker.v1.WorkerHeartbeat, heartbeat),
          heartbeatTime: now,
        };
      });
    }

    await this.host.cancelWorkerPolls(namespace.id, request);
    if (multiSession && this.host.enableMultiSessionWorkers) {
      await this.host.asyncStore.rescheduleSessionWorkerLossTimeouts(namespace.id, stickyTaskQueue || workerInstanceKey, now);
    } else if (!(singleSession && this.host.enableSingleSessionWorkers) && stickyTaskQueue) {
      await this.host.asyncStore.shutdownWorkerStickyTaskQueue(namespace.id, stickyTaskQueue);
    }
    return {};
  }
}
