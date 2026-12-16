/**
 * The background processors for History tasks: transfer (including the matching task snapshot
 * outbox and the workflow query outbox), internal transfer, outbound and timer tasks, each handed
 * to a dispatcher supplied by the History service.
 *
 * Invariants: each pass walks the shards this host owns round-robin, resuming from per-shard task
 * ID, fire-time, or page-continuation cursors kept in memory. Page reads are bounded per pass, and
 * each scan requires the shard's range ID before reading tasks. Decode failures remain available for
 * repair, count as failures, and suppress repeated logs across a bounded set of task IDs.
 */
import { randomUUID } from 'node:crypto';
import type { CassandraHistoryMatchingOutboxDispatcher } from './cassandra-history-matching-outbox.js';
import type { CassandraHistoryTaskLease } from './cassandra-history-task-leases.js';
import {
  CassandraHistoryTaskDueIndexRebuildError,
  type CassandraHistoryTaskPage,
} from './cassandra-history-tasks.js';
import { logCassandraHistoryTaskFailure } from './cassandra-history-task-logging.js';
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
import { leaseRefreshIntervalMs } from '../timers.js';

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
  id: string;
  historyShardId: number;
  taskToken: string;
  leaseOwner: string;
  leaseUntil: number;
  attempt: number;
  taskId: bigint;
  version: bigint;
}

export type CassandraTimerTaskDispatcher = (task: CassandraTimerTask) => Promise<void>;

export type CassandraInternalTransferTaskKind = Extract<TaskKind,
  'child-start' | 'child-close' | 'parent-close' | 'external-signal' | 'external-cancel'>;

export interface CassandraInternalTransferTask extends Omit<NewTask, 'kind'> {
  kind: CassandraInternalTransferTaskKind;
  id: string;
  historyShardId: number;
  taskToken: string;
  leaseOwner: string;
  leaseUntil: number;
  attempt: number;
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

export { logCassandraHistoryTaskFailure } from './cassandra-history-task-logging.js';

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryTaskProcessingHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'historyTasks' | 'historyTaskLeases' | 'matchingOutbox' | 'shardCoordinator' | 'historyShardCount'
  | 'processWorkflowQueryOutboxBatch' | 'requiredOwnedShardRangeId' | 'withWorkflowWriteLock'
  | 'isLocalActiveNamespace'
>;

const internalTransferLeaseOwner = `cassandra-internal-transfer-${randomUUID()}`;
const internalTransferLeaseMs = 30_000;
const transferTaskLeaseOwner = `cassandra-transfer-${randomUUID()}`;
const transferTaskLeaseMs = 30_000;
const timerLeaseOwner = `cassandra-timer-${randomUUID()}`;
const timerLeaseMs = 30_000;
const maxHistoryTaskPagesPerPass = 64;
// Bound empty-shard reads so one queue cannot delay the other processors.
const maxHistoryShardsPerPass = 32;

interface CassandraHistoryTaskPageCursor {
  pageToken: string;
  minimumTaskId: bigint;
}

interface CassandraTimerTaskPageCursor {
  pageToken: string;
  maximumVisibilityTimeMs: number;
}

interface CassandraHistoryTaskDuePageCursor {
  pageToken: string;
  maximumAvailableAt: number;
}

export class CassandraPrimaryTaskProcessing {
  private readonly transferTaskCursors = new Map<number, bigint>();
  private readonly transferTaskPageCursors = new Map<number, CassandraHistoryTaskPageCursor>();
  private readonly transferTaskDuePageCursors = new Map<number, CassandraHistoryTaskDuePageCursor>();
  private transferTaskShardCursor = 0;
  private readonly internalTransferTaskCursors = new Map<number, bigint>();
  private readonly internalTransferTaskPageCursors = new Map<number, CassandraHistoryTaskPageCursor>();
  private readonly internalTransferTaskDuePageCursors = new Map<number, CassandraHistoryTaskDuePageCursor>();
  private internalTransferTaskShardCursor = 0;
  private readonly outboundTaskCursors = new Map<number, bigint>();
  private readonly outboundTaskPageCursors = new Map<number, CassandraHistoryTaskPageCursor>();
  private readonly outboundTaskDuePageCursors = new Map<number, CassandraHistoryTaskDuePageCursor>();
  private outboundTaskShardCursor = 0;
  private readonly matchingOutboxTaskCursors = new Map<number, bigint>();
  private matchingOutboxShardCursor = 0;
  private transferTaskQueueCursor = 0;
  private readonly timerTaskPageCursors = new Map<number, CassandraTimerTaskPageCursor>();
  private timerTaskShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryTaskProcessingHost) {}

  private async dispatchLeasedHistoryTask(
    lease: CassandraHistoryTaskLease,
    leaseMs: number,
    rangeId: bigint,
    queue: 'transfer' | 'internal-transfer' | 'timer',
    dispatch: () => Promise<void>,
  ): Promise<void> {
    let leaseLost = false;
    let leaseUntil = lease.leaseUntil;
    let renewalError: unknown;
    let renewal: Promise<void> | undefined;
    const renew = (): void => {
      if (renewal || leaseLost) return;
      if (Date.now() >= leaseUntil) {
        leaseLost = true;
        return;
      }
      renewal = this.host.withWorkflowWriteLock(lease, () =>
        this.host.historyTaskLeases.renew(lease, leaseMs, Date.now(), rangeId))
        .then(refreshed => {
          if (!refreshed) leaseLost = true;
          else {
            leaseUntil = refreshed.leaseUntil;
            renewalError = undefined;
          }
        })
        .catch(error => {
          renewalError = error;
          if (Date.now() >= leaseUntil) leaseLost = true;
        })
        .finally(() => { renewal = undefined; });
    };
    const renewalTimer = setInterval(renew, leaseRefreshIntervalMs(leaseMs));
    renewalTimer.unref();
    try {
      await dispatch();
    } finally {
      clearInterval(renewalTimer);
      if (renewal) await renewal;
    }
    const currentLease = await this.host.historyTaskLeases.getByLocator(lease);
    if (!currentLease) return;
    const message = currentLease.taskToken !== lease.taskToken
      ? `Cassandra ${queue} handler returned after its lease was replaced`
      : currentLease.leaseUntil <= Date.now()
        ? `Cassandra ${queue} handler returned after its lease expired without completing the task`
        : `Cassandra ${queue} handler returned without completing its leased task`;
    throw renewalError === undefined ? new Error(message) : new Error(message, { cause: renewalError });
  }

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
    const shardScanLimit = Math.min(maxHistoryShardsPerPass, ownedShards.length);
    for (let offset = 0; offset < shardScanLimit && result.scanned < limit; offset += 1) {
      const shardIndex = (firstShard + offset) % ownedShards.length;
      const shardId = ownedShards[shardIndex]!;
      this.matchingOutboxShardCursor = (shardIndex + 1) % ownedShards.length;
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
    const shardScanLimit = Math.min(maxHistoryShardsPerPass, ownedShards.length);
    let pagesRead = 0;
    for (let shardOffset = 0; shardOffset < shardScanLimit && result.scanned < limit &&
      pagesRead < maxHistoryTaskPagesPerPass; shardOffset += 1) {
      const shardIndex = (firstShard + shardOffset) % ownedShards.length;
      const shardId = ownedShards[shardIndex]!;
      this.transferTaskShardCursor = (shardIndex + 1) % ownedShards.length;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let dueIndexComplete: boolean;
      try {
        dueIndexComplete = await this.host.historyTasks.backfillDueIndex(shardId, rangeId, 'transfer');
      } catch (error) {
        if (!(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
        this.transferTaskCursors.set(shardId, 0n);
        this.transferTaskPageCursors.delete(shardId);
        this.transferTaskDuePageCursors.delete(shardId);
        continue;
      }
      let cursor = this.transferTaskCursors.get(shardId) ?? 0n;
      if (cursor >= maximumExclusiveHistoryTaskId - 1n) cursor = 0n;
      const pendingPage = this.transferTaskPageCursors.get(shardId);
      let pendingDuePage = this.transferTaskDuePageCursors.get(shardId);
      if (pendingDuePage && pendingDuePage.maximumAvailableAt > now) {
        this.transferTaskDuePageCursors.delete(shardId);
        pendingDuePage = undefined;
      }
      const queryMinimumTaskId = pendingPage?.minimumTaskId ?? cursor + 1n;
      const maximumAvailableAt = pendingDuePage?.maximumAvailableAt ?? now;
      let nextPageToken = dueIndexComplete ? pendingDuePage?.pageToken : pendingPage?.pageToken;
      let reachedEnd = false;
      let emptyPageContinuation = false;
      do {
        const pageLimit = Math.min(batchSize, limit - result.scanned);
        const previousPageToken = nextPageToken;
        let page: CassandraHistoryTaskPage;
        try {
          page = dueIndexComplete
            ? await this.host.historyTasks.getDueIndexedTasks(
              shardId, rangeId, 'transfer', maximumAvailableAt, pageLimit, nextPageToken,
            )
            : await this.host.historyTasks.getTasks({
              shardId,
              kind: 'transfer',
              minimumTaskId: queryMinimumTaskId,
              maximumTaskId: maximumExclusiveHistoryTaskId,
              pageSize: pageLimit,
              ...(nextPageToken ? { nextPageToken } : {}),
            });
        } catch (error) {
          if (!dueIndexComplete || !(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
          this.transferTaskCursors.set(shardId, 0n);
          this.transferTaskPageCursors.delete(shardId);
          this.transferTaskDuePageCursors.delete(shardId);
          cursor = 0n;
          nextPageToken = undefined;
          reachedEnd = true;
          break;
        }
        pagesRead += 1;
        if (page.tasks.length === 0) {
          nextPageToken = page.nextPageToken;
          if (!nextPageToken) {
            cursor = 0n;
            reachedEnd = true;
            if (dueIndexComplete) this.transferTaskDuePageCursors.delete(shardId);
            else this.transferTaskPageCursors.delete(shardId);
            break;
          }
          if (nextPageToken === previousPageToken) {
            throw new Error('Cassandra transfer task scan page state did not advance');
          }
          if (dueIndexComplete) {
            this.transferTaskDuePageCursors.set(shardId, { pageToken: nextPageToken, maximumAvailableAt });
          } else {
            this.transferTaskPageCursors.set(shardId, { pageToken: nextPageToken, minimumTaskId: queryMinimumTaskId });
          }
          emptyPageContinuation = true;
          continue;
        }
        if (dueIndexComplete) this.transferTaskDuePageCursors.delete(shardId);
        else this.transferTaskPageCursors.delete(shardId);
        emptyPageContinuation = false;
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
            const taskLookup = lookup ?? {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              taskKind: kind,
              scheduledEventId: decoded.scheduledEventId,
              attempt: 0,
              taskQueue: decoded.taskQueue,
              ...(decoded.taskQueueNamespaceId ? { taskQueueNamespaceId: decoded.taskQueueNamespaceId } : {}),
            };
            const leasedHistoryTask = { ...task, lookup: taskLookup };
            const lease = await this.host.historyTaskLeases.lease(
              leasedHistoryTask,
              transferTaskLeaseOwner,
              transferTaskLeaseMs,
              Math.max(now, Date.now()),
              rangeId,
            );
            if (!lease) {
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
              pollNamespaceId: taskLookup.taskQueueNamespaceId ?? decoded.taskQueueNamespaceId ?? decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue: taskLookup.taskQueue ?? decoded.taskQueue,
              scheduledEventId: taskLookup.scheduledEventId ?? decoded.scheduledEventId,
              availableAt: decoded.availableAt,
              attempt: taskLookup.attempt ?? 0,
              ...(taskLookup.taskQueueNamespaceId ? { taskQueueNamespaceId: taskLookup.taskQueueNamespaceId } : {}),
              ...(taskLookup.triggerEventId === undefined ? {} : { triggerEventId: taskLookup.triggerEventId }),
              ...(taskLookup.triggerAttempt === undefined ? {} : { triggerAttempt: taskLookup.triggerAttempt }),
              ...(taskLookup.queryId === undefined ? {} : { queryId: taskLookup.queryId }),
              ...(taskLookup.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: taskLookup.callbackDeliveryId }),
              ...(taskLookup.callbackDeliveryAttempt === undefined
                ? {} : { callbackDeliveryAttempt: taskLookup.callbackDeliveryAttempt }),
              ...(taskLookup.workerCommandTaskToken === undefined
                ? {} : { workerCommandTaskToken: taskLookup.workerCommandTaskToken }),
              ...(taskLookup.resetAttempt === undefined ? {} : { resetAttempt: taskLookup.resetAttempt }),
              priorityKey: 0,
              fairnessKey: '',
              fairnessWeight: 1,
              createdAt: decoded.availableAt,
              state: 'queued',
              revision: 1,
            };
            await this.dispatchLeasedHistoryTask(lease, transferTaskLeaseMs, rangeId, 'transfer', async () => {
              await dispatch(snapshot);
              await this.host.withWorkflowWriteLock(lease, async () => {
                const currentLease = await this.host.historyTaskLeases.getByLocator(lease);
                if (!currentLease || currentLease.taskToken !== lease.taskToken ||
                  currentLease.leaseOwner !== lease.leaseOwner || currentLease.leaseUntil <= Date.now()) {
                  throw new Error('Cassandra transfer task lease was lost before completion');
                }
                await this.host.historyTasks.completeTask(leasedHistoryTask, rangeId,
                  [this.host.historyTaskLeases.deleteStatement(currentLease)], true, true);
              });
            });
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
      } while (nextPageToken && result.scanned < limit && pagesRead < maxHistoryTaskPagesPerPass);
      if (dueIndexComplete) {
        if (reachedEnd) this.transferTaskDuePageCursors.delete(shardId);
        else if (nextPageToken) {
          this.transferTaskDuePageCursors.set(shardId, { pageToken: nextPageToken, maximumAvailableAt });
        }
      } else {
        if (reachedEnd || !emptyPageContinuation) this.transferTaskPageCursors.delete(shardId);
        this.transferTaskCursors.set(shardId, reachedEnd ? 0n : cursor);
      }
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
    const shardScanLimit = Math.min(32, ownedShards.length);
    let pagesRead = 0;
    for (let shardOffset = 0; shardOffset < shardScanLimit && result.scanned < limit &&
      pagesRead < maxHistoryTaskPagesPerPass; shardOffset += 1) {
      const shardIndex = (firstShard + shardOffset) % ownedShards.length;
      const shardId = ownedShards[shardIndex]!;
      this.internalTransferTaskShardCursor = (shardIndex + 1) % ownedShards.length;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let dueIndexComplete: boolean;
      try {
        dueIndexComplete = await this.host.historyTasks.backfillDueIndex(shardId, rangeId, 'transfer');
      } catch (error) {
        if (!(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
        this.internalTransferTaskCursors.set(shardId, 0n);
        this.internalTransferTaskPageCursors.delete(shardId);
        this.internalTransferTaskDuePageCursors.delete(shardId);
        continue;
      }
      let cursor = this.internalTransferTaskCursors.get(shardId) ?? 0n;
      if (cursor >= maximumExclusiveHistoryTaskId - 1n) cursor = 0n;
      const pendingPage = this.internalTransferTaskPageCursors.get(shardId);
      let pendingDuePage = this.internalTransferTaskDuePageCursors.get(shardId);
      if (pendingDuePage && pendingDuePage.maximumAvailableAt > now) {
        this.internalTransferTaskDuePageCursors.delete(shardId);
        pendingDuePage = undefined;
      }
      const queryMinimumTaskId = pendingPage?.minimumTaskId ?? cursor + 1n;
      const maximumAvailableAt = pendingDuePage?.maximumAvailableAt ?? now;
      let nextPageToken = dueIndexComplete ? pendingDuePage?.pageToken : pendingPage?.pageToken;
      let reachedEnd = false;
      let emptyPageContinuation = false;
      do {
        const previousPageToken = nextPageToken;
        const pageLimit = Math.min(batchSize, limit - result.scanned);
        let page: CassandraHistoryTaskPage;
        try {
          page = dueIndexComplete
            ? await this.host.historyTasks.getDueIndexedTasks(
              shardId, rangeId, 'transfer', maximumAvailableAt, pageLimit, nextPageToken,
            )
            : await this.host.historyTasks.getTasks({
              shardId,
              kind: 'transfer',
              minimumTaskId: queryMinimumTaskId,
              maximumTaskId: maximumExclusiveHistoryTaskId,
              pageSize: pageLimit,
              ...(nextPageToken ? { nextPageToken } : {}),
            });
        } catch (error) {
          if (!dueIndexComplete || !(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
          this.internalTransferTaskCursors.set(shardId, 0n);
          this.internalTransferTaskPageCursors.delete(shardId);
          this.internalTransferTaskDuePageCursors.delete(shardId);
          cursor = 0n;
          nextPageToken = undefined;
          reachedEnd = true;
          break;
        }
        pagesRead += 1;
        if (page.tasks.length === 0) {
          nextPageToken = page.nextPageToken;
          if (!nextPageToken) {
            cursor = 0n;
            reachedEnd = true;
            if (dueIndexComplete) this.internalTransferTaskDuePageCursors.delete(shardId);
            else this.internalTransferTaskPageCursors.delete(shardId);
            break;
          }
          if (nextPageToken === previousPageToken) {
            throw new Error('Cassandra internal transfer task scan page state did not advance');
          }
          if (dueIndexComplete) {
            this.internalTransferTaskDuePageCursors.set(shardId, { pageToken: nextPageToken, maximumAvailableAt });
          } else {
            this.internalTransferTaskPageCursors.set(shardId, { pageToken: nextPageToken, minimumTaskId: queryMinimumTaskId });
          }
          emptyPageContinuation = true;
          continue;
        }
        if (dueIndexComplete) this.internalTransferTaskDuePageCursors.delete(shardId);
        else this.internalTransferTaskPageCursors.delete(shardId);
        emptyPageContinuation = false;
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
            const scheduledEventId = lookup?.scheduledEventId ?? decoded.scheduledEventId;
            const taskQueue = lookup?.taskQueue ?? decoded.taskQueue ?? '';
            const taskLookup = lookup ?? {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              taskKind: kind,
              scheduledEventId,
              attempt: 0,
              taskQueue,
              ...(decoded.taskQueueNamespaceId ? { taskQueueNamespaceId: decoded.taskQueueNamespaceId } : {}),
            };
            const leaseNow = Math.max(now, Date.now());
            const lease = await this.host.withWorkflowWriteLock(key, async () => {
              if (!await this.host.isLocalActiveNamespace(key.namespaceId)) return undefined;
              return this.host.historyTaskLeases.lease(
                { ...task, lookup: taskLookup }, internalTransferLeaseOwner, internalTransferLeaseMs, leaseNow, rangeId,
              );
            });
            if (!lease) {
              if (result.scanned >= limit) break;
              continue;
            }
            result.processed += 1;
            countedProcessed = true;
            const leasedTask: CassandraInternalTransferTask = {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue,
              ...(lookup?.taskQueueNamespaceId ?? decoded.taskQueueNamespaceId
                ? { taskQueueNamespaceId: lookup?.taskQueueNamespaceId ?? decoded.taskQueueNamespaceId } : {}),
              scheduledEventId,
              ...(lookup?.workerCommandTaskToken ? { workerCommandTaskToken: lookup.workerCommandTaskToken } : {}),
              availableAt: decoded.availableAt,
              attempt: lease.attempt,
              ...(lookup?.triggerEventId === undefined ? {} : { triggerEventId: lookup.triggerEventId }),
              ...(lookup?.triggerAttempt === undefined ? {} : { triggerAttempt: lookup.triggerAttempt }),
              ...(lookup?.queryId === undefined ? {} : { queryId: lookup.queryId }),
              ...(lookup?.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: lookup.callbackDeliveryId }),
              ...(lookup?.callbackDeliveryAttempt === undefined
                ? {} : { callbackDeliveryAttempt: lookup.callbackDeliveryAttempt }),
              ...(lookup?.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
              id: `cassandra-history-task:${shardId}:${decoded.taskId}`,
              historyShardId: shardId,
              taskToken: lease.taskToken,
              leaseOwner: lease.leaseOwner,
              leaseUntil: lease.leaseUntil,
              taskId: decoded.taskId,
              version: decoded.version,
            };
            await this.dispatchLeasedHistoryTask(lease, internalTransferLeaseMs, rangeId,
              'internal-transfer', () => dispatch(leasedTask));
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
      } while (nextPageToken && result.scanned < limit && pagesRead < maxHistoryTaskPagesPerPass);
      if (dueIndexComplete) {
        if (reachedEnd) this.internalTransferTaskDuePageCursors.delete(shardId);
        else if (nextPageToken) {
          this.internalTransferTaskDuePageCursors.set(shardId, { pageToken: nextPageToken, maximumAvailableAt });
        }
      } else {
        if (reachedEnd || !emptyPageContinuation) this.internalTransferTaskPageCursors.delete(shardId);
        this.internalTransferTaskCursors.set(shardId, reachedEnd ? 0n : cursor);
      }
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
    let pagesRead = 0;
    for (let shardOffset = 0; shardOffset < ownedShards.length && result.scanned < limit &&
      pagesRead < maxHistoryTaskPagesPerPass; shardOffset += 1) {
      const shardId = ownedShards[(firstShard + shardOffset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let dueIndexComplete: boolean;
      try {
        dueIndexComplete = await this.host.historyTasks.backfillDueIndex(shardId, rangeId, 'outbound');
      } catch (error) {
        if (!(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
        this.outboundTaskCursors.set(shardId, 0n);
        this.outboundTaskPageCursors.delete(shardId);
        this.outboundTaskDuePageCursors.delete(shardId);
        continue;
      }
      let cursor = this.outboundTaskCursors.get(shardId) ?? 0n;
      if (cursor >= maximumExclusiveHistoryTaskId - 1n) cursor = 0n;
      const pendingPage = this.outboundTaskPageCursors.get(shardId);
      let pendingDuePage = this.outboundTaskDuePageCursors.get(shardId);
      if (pendingDuePage && pendingDuePage.maximumAvailableAt > now) {
        this.outboundTaskDuePageCursors.delete(shardId);
        pendingDuePage = undefined;
      }
      const queryMinimumTaskId = pendingPage?.minimumTaskId ?? cursor + 1n;
      const maximumAvailableAt = pendingDuePage?.maximumAvailableAt ?? now;
      let nextPageToken = dueIndexComplete ? pendingDuePage?.pageToken : pendingPage?.pageToken;
      let reachedEnd = false;
      let emptyPageContinuation = false;
      do {
        const previousPageToken = nextPageToken;
        const pageLimit = Math.min(batchSize, limit - result.scanned);
        let page: CassandraHistoryTaskPage;
        try {
          page = dueIndexComplete
            ? await this.host.historyTasks.getDueIndexedTasks(
              shardId, rangeId, 'outbound', maximumAvailableAt, pageLimit, nextPageToken,
            )
            : await this.host.historyTasks.getTasks({
              shardId,
              kind: 'history',
              historyTaskType: 7,
              minimumTaskId: queryMinimumTaskId,
              maximumTaskId: maximumExclusiveHistoryTaskId,
              pageSize: pageLimit,
              ...(nextPageToken ? { nextPageToken } : {}),
            });
        } catch (error) {
          if (!dueIndexComplete || !(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
          this.outboundTaskCursors.set(shardId, 0n);
          this.outboundTaskPageCursors.delete(shardId);
          this.outboundTaskDuePageCursors.delete(shardId);
          cursor = 0n;
          nextPageToken = undefined;
          reachedEnd = true;
          break;
        }
        pagesRead += 1;
        if (page.tasks.length === 0) {
          nextPageToken = page.nextPageToken;
          if (!nextPageToken) {
            cursor = 0n;
            reachedEnd = true;
            if (dueIndexComplete) this.outboundTaskDuePageCursors.delete(shardId);
            else this.outboundTaskPageCursors.delete(shardId);
            break;
          }
          if (nextPageToken === previousPageToken) {
            throw new Error('Cassandra outbound task scan page state did not advance');
          }
          if (dueIndexComplete) {
            this.outboundTaskDuePageCursors.set(shardId, { pageToken: nextPageToken, maximumAvailableAt });
          } else {
            this.outboundTaskPageCursors.set(shardId, { pageToken: nextPageToken, minimumTaskId: queryMinimumTaskId });
          }
          emptyPageContinuation = true;
          continue;
        }
        if (dueIndexComplete) this.outboundTaskDuePageCursors.delete(shardId);
        else this.outboundTaskPageCursors.delete(shardId);
        emptyPageContinuation = false;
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
      } while (nextPageToken && result.scanned < limit && pagesRead < maxHistoryTaskPagesPerPass);
      if (dueIndexComplete) {
        if (reachedEnd) this.outboundTaskDuePageCursors.delete(shardId);
        else if (nextPageToken) {
          this.outboundTaskDuePageCursors.set(shardId, { pageToken: nextPageToken, maximumAvailableAt });
        }
      } else {
        if (reachedEnd || !emptyPageContinuation) this.outboundTaskPageCursors.delete(shardId);
        this.outboundTaskCursors.set(shardId, reachedEnd ? 0n : cursor);
      }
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
    const shardScanLimit = Math.min(64, ownedShards.length);
    let pagesRead = 0;
    for (let shardOffset = 0; shardOffset < shardScanLimit && result.scanned < limit &&
      pagesRead < maxHistoryTaskPagesPerPass; shardOffset += 1) {
      const shardIndex = (firstShard + shardOffset) % ownedShards.length;
      const shardId = ownedShards[shardIndex]!;
      this.timerTaskShardCursor = (shardIndex + 1) % ownedShards.length;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const dueVisibilityTimeExclusive = Math.min(maximumHistoryTaskTime, now + 1);
      let cursor = this.timerTaskPageCursors.get(shardId);
      if (cursor && dueVisibilityTimeExclusive < cursor.maximumVisibilityTimeMs) {
        this.timerTaskPageCursors.delete(shardId);
        cursor = undefined;
      }
      // Keep the time bound fixed while resuming a Cassandra page token.
      const maximumVisibilityTimeMs = cursor?.maximumVisibilityTimeMs ?? dueVisibilityTimeExclusive;
      let nextPageToken = cursor?.pageToken;
      let reachedEnd = false;
      do {
        const previousPageToken = nextPageToken;
        const page = await this.host.historyTasks.getTasks({
          shardId,
          kind: 'timer',
          minimumVisibilityTimeMs: minimumHistoryTaskTime,
          maximumVisibilityTimeMs,
          pageSize: Math.min(batchSize, limit - result.scanned),
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        pagesRead += 1;
        if (page.tasks.length === 0) {
          nextPageToken = page.nextPageToken;
          if (!nextPageToken) {
            reachedEnd = true;
            break;
          }
          if (nextPageToken === previousPageToken) {
            throw new Error('Cassandra timer task scan page state did not advance');
          }
          continue;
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
            const scheduledEventId = lookup?.scheduledEventId ?? decoded.eventId;
            if (lookup?.scheduledEventId !== undefined && lookup.scheduledEventId !== decoded.eventId) {
              throw new TypeError('Cassandra timer task lookup does not match its scheduled event ID');
            }
            const timeoutType = lookup?.timeoutType ?? decoded.timeoutType;
            const taskQueue = lookup?.taskQueue ?? '';
            const taskLookup = {
              ...(lookup ?? {}),
              namespaceId: key.namespaceId,
              workflowId: key.workflowId,
              runId: key.runId,
              taskKind: kind,
              scheduledEventId,
              attempt: lookup?.attempt ?? decoded.scheduleAttempt,
              taskQueue,
              ...(timeoutType ? { timeoutType } : {}),
            };
            const leaseNow = Math.max(now, Date.now());
            const lease = await this.host.withWorkflowWriteLock(key, async () => {
              if (!await this.host.isLocalActiveNamespace(key.namespaceId)) return undefined;
              return this.host.historyTaskLeases.lease(
                { ...task, lookup: taskLookup }, timerLeaseOwner, timerLeaseMs, leaseNow, rangeId,
              );
            });
            if (!lease) {
              if (result.scanned >= limit) break;
              continue;
            }
            result.processed += 1;
            countedProcessed = true;
            const leasedTask: CassandraTimerTask = {
              namespaceId: decoded.namespaceId,
              workflowId: decoded.workflowId,
              runId: decoded.runId,
              kind,
              taskQueue,
              ...(lookup?.taskQueueNamespaceId ? { taskQueueNamespaceId: lookup.taskQueueNamespaceId } : {}),
              scheduledEventId,
              ...(timeoutType ? { timeoutType } : {}),
              availableAt: decoded.availableAt,
              attempt: lease.attempt,
              triggerEventId: lookup?.triggerEventId ?? decoded.eventId,
              triggerAttempt: lookup?.triggerAttempt ?? decoded.scheduleAttempt,
              ...(lookup?.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
              id: `cassandra-history-task:${shardId}:${decoded.taskId}`,
              historyShardId: shardId,
              taskToken: lease.taskToken,
              leaseOwner: lease.leaseOwner,
              leaseUntil: lease.leaseUntil,
              taskId: decoded.taskId,
              version: decoded.version,
            };
            await this.dispatchLeasedHistoryTask(lease, timerLeaseMs, rangeId, 'timer', () => dispatch(leasedTask));
          } catch (error) {
            logCassandraHistoryTaskFailure('timer', 'dispatch', shardId, task.taskId, error);
            if (!countedProcessed) result.processed += 1;
            result.failures += 1;
          }
          if (result.scanned >= limit) break;
        }
        nextPageToken = page.nextPageToken;
        if (!nextPageToken) reachedEnd = true;
      } while (nextPageToken && result.scanned < limit && pagesRead < maxHistoryTaskPagesPerPass);
      if (reachedEnd) this.timerTaskPageCursors.delete(shardId);
      else if (nextPageToken) {
        this.timerTaskPageCursors.set(shardId, { pageToken: nextPageToken, maximumVisibilityTimeMs });
      }
    }
    return result;
  }
}
