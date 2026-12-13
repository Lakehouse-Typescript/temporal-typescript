/**
 * The background processors for History tasks: transfer (including the matching task snapshot
 * outbox and the workflow query outbox), internal transfer, outbound and timer tasks, each handed
 * to a dispatcher supplied by the History service.
 *
 * Invariants: each pass walks the shards this host owns round-robin, resuming from per-shard task
 * ID or fire-time cursors kept in memory, and requires the shard's range ID before reading its
 * tasks. A task that fails to decode is logged and counted as a failure, not retried.
 */
import type { CassandraHistoryMatchingOutboxDispatcher } from './cassandra-history-matching-outbox.js';
import { parseMatchingTaskSnapshotCursor, type MatchingTaskSnapshot, type TaskKind, type NewTask } from '../domain.js';
import {
  decodeCassandraHistoryOutboundTask,
  decodeCassandraHistoryTimerTask,
  decodeCassandraHistoryTransferTask,
  decodeCassandraWorkflowTransferTask,
} from './cassandra-history-task-codec.js';
import {
  maximumExclusiveHistoryTaskId,
  isMatchingTaskKind,
  maximumHistoryTaskTime,
  minimumHistoryTaskTime,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

export interface CassandraTransferTaskProcessingResult {
  processed: number;
  failures: number;
  scanned: number;
}

export type CassandraTransferTaskDispatcher = (snapshot: MatchingTaskSnapshot) => Promise<void>;

export type CassandraMatchingTaskOutboxProcessingResult = {
  processed: number;
  failures: number;
  scanned: number;
};

export type CassandraOutboundTaskKind = Extract<TaskKind,
  'nexus-external' | 'nexus-external-cancel' | 'nexus-http-callback' | 'worker-command'>;

export interface CassandraOutboundTask extends Omit<NewTask, 'kind'> {
  kind: CassandraOutboundTaskKind;
  taskId: bigint;
  version: bigint;
}

export type CassandraOutboundTaskDispatcher = (task: CassandraOutboundTask) => Promise<void>;

export interface CassandraTimerTask extends Omit<NewTask, 'kind'> {
  kind: 'timer' | 'timeout';
  taskId: bigint;
  version: bigint;
}

export type CassandraTimerTaskDispatcher = (task: CassandraTimerTask) => Promise<void>;

export type CassandraInternalTransferTaskKind = Extract<TaskKind,
  'child-start' | 'child-close' | 'parent-close' | 'external-signal' | 'external-cancel'>;

export interface CassandraInternalTransferTask extends Omit<NewTask, 'kind'> {
  kind: CassandraInternalTransferTaskKind;
  taskId: bigint;
  version: bigint;
}

export type CassandraInternalTransferTaskDispatcher = (task: CassandraInternalTransferTask) => Promise<void>;

export function isCassandraOutboundTaskKind(kind: TaskKind | undefined): kind is CassandraOutboundTaskKind {
  return kind === 'nexus-external' || kind === 'nexus-external-cancel' || kind === 'nexus-http-callback' ||
    kind === 'worker-command';
}

export function isCassandraInternalTransferTaskKind(kind: TaskKind | undefined): kind is CassandraInternalTransferTaskKind {
  return kind === 'child-start' || kind === 'child-close' || kind === 'parent-close' ||
    kind === 'external-signal' || kind === 'external-cancel';
}

/** Structured log for a History task that failed inside a processing loop; the loop continues. */
export function logCassandraHistoryTaskFailure(
  queue: 'transfer' | 'internal-transfer' | 'outbound' | 'timer',
  phase: 'decode' | 'dispatch',
  shardId: number,
  taskId: bigint,
  error: unknown,
): void {
  console.error(JSON.stringify({
    level: 'error',
    component: 'cassandra-history-task-processor',
    message: 'History task processing failed',
    queue,
    phase,
    shardId,
    taskId: taskId.toString(),
    error: error instanceof Error ? { name: error.name, message: error.message } : String(error),
  }));
}

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryTaskProcessingHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'historyTasks' | 'matchingOutbox' | 'shardCoordinator' | 'historyShardCount'
  | 'processWorkflowQueryOutboxBatch' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryTaskProcessing {
  private readonly transferTaskCursors = new Map<number, bigint>();
  private transferTaskShardCursor = 0;
  private readonly internalTransferTaskCursors = new Map<number, bigint>();
  private internalTransferTaskShardCursor = 0;
  private readonly outboundTaskCursors = new Map<number, bigint>();
  private outboundTaskShardCursor = 0;
  private readonly matchingOutboxTaskCursors = new Map<number, bigint>();
  private matchingOutboxShardCursor = 0;
  private transferTaskQueueCursor = 0;
  private readonly timerTaskPageCursors = new Map<number, string>();
  private timerTaskShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryTaskProcessingHost) {}

  async listMatchingTaskOutboxSnapshots(afterTaskId: string, limit: number): Promise<MatchingTaskSnapshot[]> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 5_000) {
      throw new RangeError('Cassandra History Matching snapshot page size must be between 1 and 5000');
    }
    const cursor = parseMatchingTaskSnapshotCursor(afterTaskId);
    if (afterTaskId && !cursor) throw new TypeError('Cassandra History Matching snapshot cursor is invalid');
    const shardCount = this.host.historyShardCount;
    const firstShard = cursor?.historyShardId ?? 1;
    if (firstShard > shardCount) throw new RangeError('Cassandra History Matching snapshot cursor shard is out of range');

    const snapshots: MatchingTaskSnapshot[] = [];
    for (let shard = firstShard; shard <= shardCount && snapshots.length < limit; shard += 16) {
      const shardIds = Array.from({ length: Math.min(16, shardCount - shard + 1) }, (_, index) => shard + index);
      const pages = await Promise.all(shardIds.map(shardId => this.host.matchingOutbox.listSnapshots(
        shardId,
        cursor?.historyShardId === shardId ? afterTaskId : '',
        limit - snapshots.length,
      )));
      for (const page of pages) {
        snapshots.push(...page);
        if (snapshots.length >= limit) break;
      }
    }
    return snapshots.slice(0, limit);
  }

  async processMatchingTaskSnapshotOutboxBatch(
    now: number,
    dispatch: CassandraHistoryMatchingOutboxDispatcher,
    limit = 50,
  ): Promise<CassandraMatchingTaskOutboxProcessingResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra Matching outbox processing time and limit are invalid');
    }
    if (typeof dispatch !== 'function') throw new TypeError('Cassandra History Matching outbox dispatcher is required');
    const result: CassandraMatchingTaskOutboxProcessingResult = { processed: 0, failures: 0, scanned: 0 };
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return result;
    const firstShard = this.matchingOutboxShardCursor % ownedShards.length;
    this.matchingOutboxShardCursor = (firstShard + 1) % ownedShards.length;
    for (let offset = 0; offset < ownedShards.length && result.scanned < limit; offset += 1) {
      const shardId = ownedShards[(firstShard + offset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const afterTaskId = this.matchingOutboxTaskCursors.get(shardId) ?? 0n;
      const batch = await this.host.matchingOutbox.processShard(
        shardId,
        rangeId,
        now,
        limit - result.scanned,
        dispatch,
        afterTaskId,
      );
      this.matchingOutboxTaskCursors.set(shardId, batch.exhausted ? 0n : batch.nextTaskId);
      result.processed += batch.processed;
      result.failures += batch.failures;
      result.scanned += batch.scanned;
    }
    return result;
  }

  async processTransferTasks(
    now: number,
    dispatch: CassandraTransferTaskDispatcher,
    limit = 50,
  ): Promise<CassandraTransferTaskProcessingResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra transfer task processing time and limit must be non-negative safe integers');
    }
    const processors: Array<(batchLimit: number) => Promise<CassandraTransferTaskProcessingResult>> = [
      batchLimit => this.processMatchingTaskSnapshotOutboxBatch(now, dispatch, batchLimit),
      batchLimit => this.host.processWorkflowQueryOutboxBatch(now, batchLimit),
      batchLimit => this.processHistoryTransferTasks(now, dispatch, batchLimit),
    ];
    const firstProcessor = this.transferTaskQueueCursor;
    this.transferTaskQueueCursor = (firstProcessor + 1) % processors.length;
    const result: CassandraTransferTaskProcessingResult = { processed: 0, failures: 0, scanned: 0 };
    for (let offset = 0; offset < processors.length && result.scanned < limit; offset += 1) {
      const processor = processors[(firstProcessor + offset) % processors.length]!;
      const batch = await processor(limit - result.scanned);
      result.processed += batch.processed;
      result.failures += batch.failures;
      result.scanned += batch.scanned;
    }
    return result;
  }

  private async processHistoryTransferTasks(
    now: number,
    dispatch: CassandraTransferTaskDispatcher,
    limit: number,
  ): Promise<CassandraTransferTaskProcessingResult> {
    const result: CassandraTransferTaskProcessingResult = { processed: 0, failures: 0, scanned: 0 };
    const batchSize = Math.min(500, limit);
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return result;
    const firstShard = this.transferTaskShardCursor % ownedShards.length;
    this.transferTaskShardCursor = (firstShard + 1) % ownedShards.length;
    for (let shardOffset = 0; shardOffset < ownedShards.length && result.scanned < limit; shardOffset += 1) {
      const shardId = ownedShards[(firstShard + shardOffset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let cursor = this.transferTaskCursors.get(shardId) ?? 0n;
      if (cursor >= maximumExclusiveHistoryTaskId - 1n) cursor = 0n;
      const queryMinimumTaskId = cursor + 1n;
      let nextPageToken: string | undefined;
      let reachedEnd = false;
      do {
        const pageLimit = Math.min(batchSize, limit - result.scanned);
        const page = await this.host.historyTasks.getTasks({
          shardId,
          kind: 'transfer',
          minimumTaskId: queryMinimumTaskId,
          maximumTaskId: maximumExclusiveHistoryTaskId,
          pageSize: pageLimit,
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        if (page.tasks.length === 0) {
          cursor = 0n;
          reachedEnd = true;
          break;
        }
        for (const task of page.tasks) {
          cursor = task.taskId;
          result.scanned += 1;
          let decoded;
          let countedProcessed = false;
          try {
            decoded = decodeCassandraWorkflowTransferTask(task.payload);
            if (task.encoding !== 'proto3' || decoded && decoded.taskId !== task.taskId) {
              throw new TypeError('Cassandra transfer task payload does not match its row');
            }
          } catch (error) {
            logCassandraHistoryTaskFailure('transfer', 'decode', shardId, task.taskId, error);
            result.processed += 1;
            result.failures += 1;
            if (result.scanned >= limit) break;
            continue;
          }
          if (!decoded) {
            if (result.scanned >= limit) break;
            continue;
          }
          if (decoded.availableAt > now) {
            if (result.scanned >= limit) break;
            continue;
          }

          try {
            const taskKey = {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
            };
            const lookup = await this.host.historyTasks.getTaskLookup(task, taskKey);
            if (lookup?.scheduledEventId !== undefined && lookup.scheduledEventId !== decoded.scheduledEventId) {
              throw new TypeError('Cassandra transfer task lookup does not match its scheduled event ID');
            }
            if (lookup?.taskQueue !== undefined && lookup.taskQueue !== decoded.taskQueue) {
              throw new TypeError('Cassandra transfer task lookup does not match its task queue');
            }
            const kind = lookup?.taskKind ?? decoded.kind;
            if (!isMatchingTaskKind(kind)) {
              if (result.scanned >= limit) break;
              continue;
            }
            result.processed += 1;
            countedProcessed = true;
            const snapshot: MatchingTaskSnapshot = {
              id: `cassandra-${shardId}-${decoded.taskId}`,
              temporalTaskId: String(decoded.taskId),
              historyShardId: shardId,
              namespaceId: decoded.namespaceId,
              pollNamespaceId: lookup?.taskQueueNamespaceId ?? decoded.taskQueueNamespaceId ?? decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue: lookup?.taskQueue ?? decoded.taskQueue,
              scheduledEventId: lookup?.scheduledEventId ?? decoded.scheduledEventId,
              availableAt: decoded.availableAt,
              attempt: lookup?.attempt ?? 0,
              ...(lookup?.taskQueueNamespaceId ? { taskQueueNamespaceId: lookup.taskQueueNamespaceId } : {}),
              ...(lookup?.triggerEventId === undefined ? {} : { triggerEventId: lookup.triggerEventId }),
              ...(lookup?.triggerAttempt === undefined ? {} : { triggerAttempt: lookup.triggerAttempt }),
              ...(lookup?.queryId === undefined ? {} : { queryId: lookup.queryId }),
              ...(lookup?.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: lookup.callbackDeliveryId }),
              ...(lookup?.callbackDeliveryAttempt === undefined
                ? {} : { callbackDeliveryAttempt: lookup.callbackDeliveryAttempt }),
              ...(lookup?.workerCommandTaskToken === undefined
                ? {} : { workerCommandTaskToken: lookup.workerCommandTaskToken }),
              ...(lookup?.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
              priorityKey: 0,
              fairnessKey: '',
              fairnessWeight: 1,
              createdAt: decoded.availableAt,
              state: 'queued',
              revision: 1,
            };
            await dispatch(snapshot);
            await this.host.historyTasks.completeTask(task, rangeId);
          } catch (error) {
            logCassandraHistoryTaskFailure('transfer', 'dispatch', shardId, task.taskId, error);
            if (!countedProcessed) result.processed += 1;
            result.failures += 1;
          }
          if (result.scanned >= limit) break;
        }
        nextPageToken = page.nextPageToken;
        if (!nextPageToken) {
          cursor = 0n;
          reachedEnd = true;
        }
      } while (nextPageToken && result.scanned < limit);
      this.transferTaskCursors.set(shardId, reachedEnd ? 0n : cursor);
    }
    return result;
  }

  async processInternalTransferTasks(
    now: number,
    dispatch: CassandraInternalTransferTaskDispatcher,
    limit = 50,
  ): Promise<CassandraTransferTaskProcessingResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra internal transfer task processing time and limit must be non-negative safe integers');
    }
    const batchSize = Math.min(500, limit);
    const result: CassandraTransferTaskProcessingResult = { processed: 0, failures: 0, scanned: 0 };
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return result;
    const firstShard = this.internalTransferTaskShardCursor % ownedShards.length;
    this.internalTransferTaskShardCursor = (firstShard + 1) % ownedShards.length;
    for (let shardOffset = 0; shardOffset < ownedShards.length && result.scanned < limit; shardOffset += 1) {
      const shardId = ownedShards[(firstShard + shardOffset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let cursor = this.internalTransferTaskCursors.get(shardId) ?? 0n;
      if (cursor >= maximumExclusiveHistoryTaskId - 1n) cursor = 0n;
      const queryMinimumTaskId = cursor + 1n;
      let nextPageToken: string | undefined;
      let reachedEnd = false;
      do {
        const page = await this.host.historyTasks.getTasks({
          shardId,
          kind: 'transfer',
          minimumTaskId: queryMinimumTaskId,
          maximumTaskId: maximumExclusiveHistoryTaskId,
          pageSize: Math.min(batchSize, limit - result.scanned),
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        if (page.tasks.length === 0) {
          cursor = 0n;
          reachedEnd = true;
          break;
        }
        for (const task of page.tasks) {
          cursor = task.taskId;
          result.scanned += 1;
          let decoded;
          try {
            decoded = decodeCassandraHistoryTransferTask(task.payload);
            if (task.encoding !== 'proto3' || decoded && decoded.taskId !== task.taskId) {
              throw new TypeError('Cassandra internal transfer task payload does not match its row');
            }
          } catch (error) {
            logCassandraHistoryTaskFailure('internal-transfer', 'decode', shardId, task.taskId, error);
            result.processed += 1;
            result.failures += 1;
            if (result.scanned >= limit) break;
            continue;
          }
          if (!decoded || decoded.availableAt > now || !isCassandraInternalTransferTaskKind(decoded.kind)) {
            if (result.scanned >= limit) break;
            continue;
          }

          let countedProcessed = false;
          try {
            const key = {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
            };
            const lookup = await this.host.historyTasks.getTaskLookup(task, key);
            const kind = lookup?.taskKind ?? decoded.kind;
            if (!isCassandraInternalTransferTaskKind(kind)) {
              throw new TypeError('Cassandra transfer task lookup does not match an internal transfer task');
            }
            const expectedKinds: Record<number, readonly CassandraInternalTransferTaskKind[]> = {
              5: ['child-close', 'parent-close'],
              6: ['external-cancel'],
              7: ['child-start'],
              8: ['external-signal'],
            };
            if (!expectedKinds[decoded.temporalTaskType]?.includes(kind)) {
              throw new TypeError('Cassandra internal transfer task kind does not match its Temporal task type');
            }
            if (lookup?.scheduledEventId !== undefined && lookup.scheduledEventId !== decoded.scheduledEventId) {
              throw new TypeError('Cassandra internal transfer task lookup does not match its scheduled event ID');
            }
            result.processed += 1;
            countedProcessed = true;
            await dispatch({
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue: lookup?.taskQueue ?? decoded.taskQueue ?? '',
              ...(lookup?.taskQueueNamespaceId ?? decoded.taskQueueNamespaceId
                ? { taskQueueNamespaceId: lookup?.taskQueueNamespaceId ?? decoded.taskQueueNamespaceId } : {}),
              scheduledEventId: lookup?.scheduledEventId ?? decoded.scheduledEventId,
              ...(lookup?.workerCommandTaskToken ? { workerCommandTaskToken: lookup.workerCommandTaskToken } : {}),
              availableAt: decoded.availableAt,
              attempt: lookup?.attempt ?? 0,
              ...(lookup?.triggerEventId === undefined ? {} : { triggerEventId: lookup.triggerEventId }),
              ...(lookup?.triggerAttempt === undefined ? {} : { triggerAttempt: lookup.triggerAttempt }),
              ...(lookup?.queryId === undefined ? {} : { queryId: lookup.queryId }),
              ...(lookup?.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: lookup.callbackDeliveryId }),
              ...(lookup?.callbackDeliveryAttempt === undefined
                ? {} : { callbackDeliveryAttempt: lookup.callbackDeliveryAttempt }),
              ...(lookup?.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
              taskId: decoded.taskId,
              version: decoded.version,
            });
            await this.host.historyTasks.completeTask(task, rangeId);
          } catch (error) {
            logCassandraHistoryTaskFailure('internal-transfer', 'dispatch', shardId, task.taskId, error);
            if (!countedProcessed) result.processed += 1;
            result.failures += 1;
          }
          if (result.scanned >= limit) break;
        }
        nextPageToken = page.nextPageToken;
        if (!nextPageToken) {
          cursor = 0n;
          reachedEnd = true;
        }
      } while (nextPageToken && result.scanned < limit);
      this.internalTransferTaskCursors.set(shardId, reachedEnd ? 0n : cursor);
    }
    return result;
  }

  async processOutboundTasks(
    now: number,
    dispatch: CassandraOutboundTaskDispatcher,
    limit = 50,
  ): Promise<CassandraTransferTaskProcessingResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra outbound task processing time and limit must be non-negative safe integers');
    }
    const batchSize = Math.min(500, limit);
    const result: CassandraTransferTaskProcessingResult = { processed: 0, failures: 0, scanned: 0 };
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return result;
    const firstShard = this.outboundTaskShardCursor % ownedShards.length;
    this.outboundTaskShardCursor = (firstShard + 1) % ownedShards.length;
    for (let shardOffset = 0; shardOffset < ownedShards.length && result.scanned < limit; shardOffset += 1) {
      const shardId = ownedShards[(firstShard + shardOffset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let cursor = this.outboundTaskCursors.get(shardId) ?? 0n;
      if (cursor >= maximumExclusiveHistoryTaskId - 1n) cursor = 0n;
      const queryMinimumTaskId = cursor + 1n;
      let nextPageToken: string | undefined;
      let reachedEnd = false;
      do {
        const page = await this.host.historyTasks.getTasks({
          shardId,
          kind: 'history',
          historyTaskType: 7,
          minimumTaskId: queryMinimumTaskId,
          maximumTaskId: maximumExclusiveHistoryTaskId,
          pageSize: Math.min(batchSize, limit - result.scanned),
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        if (page.tasks.length === 0) {
          cursor = 0n;
          reachedEnd = true;
          break;
        }
        for (const task of page.tasks) {
          cursor = task.taskId;
          result.scanned += 1;
          let decoded;
          try {
            decoded = decodeCassandraHistoryOutboundTask(task.payload);
            if (task.encoding !== 'proto3' || decoded && decoded.taskId !== task.taskId) {
              throw new TypeError('Cassandra outbound task payload does not match its row');
            }
          } catch (error) {
            logCassandraHistoryTaskFailure('outbound', 'decode', shardId, task.taskId, error);
            result.processed += 1;
            result.failures += 1;
            if (result.scanned >= limit) break;
            continue;
          }
          if (!decoded) {
            if (result.scanned >= limit) break;
            continue;
          }
          if (decoded.availableAt > now) {
            if (result.scanned >= limit) break;
            continue;
          }

          let countedProcessed = false;
          try {
            const key = {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
            };
            const lookup = await this.host.historyTasks.getTaskLookup(task, key);
            const kind = lookup?.taskKind ?? (decoded.kind === 'worker-command' ? 'worker-command' : undefined);
            if (!isCassandraOutboundTaskKind(kind)) {
              throw new TypeError('Cassandra outbound task has no supported TypeScript task kind');
            }
            if ((decoded.temporalTaskType === 35) !== (kind === 'worker-command')) {
              throw new TypeError('Cassandra outbound task kind does not match its Temporal task type');
            }
            if (!lookup?.taskKind || lookup.scheduledEventId === undefined) {
              throw new TypeError('Cassandra outbound task lookup is missing its task kind or scheduled event ID');
            }
            result.processed += 1;
            countedProcessed = true;
            await dispatch({
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue: lookup.taskQueue ?? '',
              ...(lookup.taskQueueNamespaceId ? { taskQueueNamespaceId: lookup.taskQueueNamespaceId } : {}),
              scheduledEventId: lookup.scheduledEventId,
              ...(lookup.workerCommandTaskToken ? { workerCommandTaskToken: lookup.workerCommandTaskToken } : {}),
              availableAt: decoded.availableAt,
              attempt: lookup.attempt ?? 0,
              ...(lookup.triggerEventId === undefined ? {} : { triggerEventId: lookup.triggerEventId }),
              ...(lookup.triggerAttempt === undefined ? {} : { triggerAttempt: lookup.triggerAttempt }),
              ...(lookup.queryId === undefined ? {} : { queryId: lookup.queryId }),
              ...(lookup.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: lookup.callbackDeliveryId }),
              ...(lookup.callbackDeliveryAttempt === undefined
                ? {} : { callbackDeliveryAttempt: lookup.callbackDeliveryAttempt }),
              ...(lookup.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
              taskId: decoded.taskId,
              version: decoded.version,
            });
            await this.host.historyTasks.completeTask(task, rangeId);
          } catch (error) {
            logCassandraHistoryTaskFailure('outbound', 'dispatch', shardId, task.taskId, error);
            if (!countedProcessed) result.processed += 1;
            result.failures += 1;
          }
          if (result.scanned >= limit) break;
        }
        nextPageToken = page.nextPageToken;
        if (!nextPageToken) {
          cursor = 0n;
          reachedEnd = true;
        }
      } while (nextPageToken && result.scanned < limit);
      this.outboundTaskCursors.set(shardId, reachedEnd ? 0n : cursor);
    }
    return result;
  }

  async processTimerTasks(
    now: number,
    dispatch: CassandraTimerTaskDispatcher,
    limit = 50,
  ): Promise<CassandraTransferTaskProcessingResult> {
    if (!Number.isSafeInteger(now) || now < 0 || now >= maximumHistoryTaskTime ||
      !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra timer processing time and limit must be valid non-negative safe integers');
    }
    const batchSize = Math.min(500, limit);
    const result: CassandraTransferTaskProcessingResult = { processed: 0, failures: 0, scanned: 0 };
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return result;
    const firstShard = this.timerTaskShardCursor % ownedShards.length;
    this.timerTaskShardCursor = (firstShard + 1) % ownedShards.length;
    for (let shardOffset = 0; shardOffset < ownedShards.length && result.scanned < limit; shardOffset += 1) {
      const shardId = ownedShards[(firstShard + shardOffset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let nextPageToken = this.timerTaskPageCursors.get(shardId);
      let reachedEnd = false;
      do {
        const page = await this.host.historyTasks.getTasks({
          shardId,
          kind: 'timer',
          minimumVisibilityTimeMs: minimumHistoryTaskTime,
          maximumVisibilityTimeMs: maximumHistoryTaskTime,
          pageSize: Math.min(batchSize, limit - result.scanned),
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        if (page.tasks.length === 0) {
          nextPageToken = undefined;
          reachedEnd = true;
          break;
        }
        for (const task of page.tasks) {
          result.scanned += 1;
          let decoded;
          try {
            decoded = decodeCassandraHistoryTimerTask(task.payload);
            if (task.encoding !== 'proto3' || !decoded || decoded.taskId !== task.taskId ||
              decoded.availableAt !== task.visibilityTimeMs) {
              throw new TypeError('Cassandra timer task payload does not match its row');
            }
          } catch (error) {
            logCassandraHistoryTaskFailure('timer', 'decode', shardId, task.taskId, error);
            result.processed += 1;
            result.failures += 1;
            if (result.scanned >= limit) break;
            continue;
          }
          if (decoded.availableAt > now) {
            if (result.scanned >= limit) break;
            continue;
          }

          let countedProcessed = false;
          try {
            const key = {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
            };
            const lookup = await this.host.historyTasks.getTaskLookup(task, key);
            const kind = lookup?.taskKind === 'timeout' || lookup?.taskKind === 'timer'
              ? lookup.taskKind : decoded.kind;
            result.processed += 1;
            countedProcessed = true;
            await dispatch({
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue: lookup?.taskQueue ?? '',
              ...(lookup?.taskQueueNamespaceId ? { taskQueueNamespaceId: lookup.taskQueueNamespaceId } : {}),
              scheduledEventId: lookup?.scheduledEventId ?? decoded.eventId,
              ...(decoded.timeoutType ? { timeoutType: decoded.timeoutType } : {}),
              availableAt: decoded.availableAt,
              attempt: lookup?.attempt ?? decoded.scheduleAttempt,
              triggerEventId: lookup?.triggerEventId ?? decoded.eventId,
              triggerAttempt: lookup?.triggerAttempt ?? decoded.scheduleAttempt,
              ...(lookup?.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
              taskId: decoded.taskId,
              version: decoded.version,
            });
            await this.host.historyTasks.completeTask(task, rangeId);
          } catch (error) {
            logCassandraHistoryTaskFailure('timer', 'dispatch', shardId, task.taskId, error);
            if (!countedProcessed) result.processed += 1;
            result.failures += 1;
          }
          if (result.scanned >= limit) break;
        }
        nextPageToken = page.nextPageToken;
        if (!nextPageToken) reachedEnd = true;
      } while (nextPageToken && result.scanned < limit);
      if (reachedEnd) this.timerTaskPageCursors.delete(shardId);
      else if (nextPageToken) this.timerTaskPageCursors.set(shardId, nextPageToken);
    }
    return result;
  }
}
