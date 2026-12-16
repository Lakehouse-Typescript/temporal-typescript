/**
 * History task queue access: listing history tasks, leasing them, mapping Cassandra task rows to
 * HistoryTaskRecord, and removing a task.
 *
 * Invariants: every read and lease is for a shard this host owns (requiredOwnedShardRangeId);
 * leases walk owned shards round-robin (historyTaskLeaseShardCursor) with per-shard cursors.
 */
import { cassandraInt64 } from './cassandra.js';
import {
  CassandraHistoryTaskDueIndexRebuildError,
  cassandraHistoryTaskDeletionStatements,
  type CassandraHistoryTaskDueIndexSource,
  type CassandraHistoryTask,
  type CassandraHistoryTaskPage,
  type CassandraHistoryTaskQuery,
} from './cassandra-history-tasks.js';
import type { CassandraHistoryTaskLease } from './cassandra-history-task-leases.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import type { HistoryTaskQuery, HistoryTaskRecord, HistoryTaskRemovalQuery } from './store.js';
import { HistoryShardOwnershipLostError, type NewTask, type LeasedTask } from '../domain.js';
import {
  decodeCassandraHistoryArchivalTask,
  decodeCassandraHistoryOutboundTask,
  decodeCassandraHistoryReplicationTask,
  decodeCassandraHistoryTimerTask,
  decodeCassandraHistoryTransferTask,
  decodeCassandraHistoryVisibilityTask,
} from './cassandra-history-task-codec.js';
import {
  safeHistoryTaskNumber,
  maximumExclusiveHistoryTaskId,
  minimumHistoryTaskTime,
  maximumHistoryTaskTime,
  isMatchingTaskKind,
} from './cassandra-primary-history-helpers.js';
import {
  logCassandraHistoryTaskFailure,
  type CassandraHistoryTaskFailureQueue,
} from './cassandra-history-task-logging.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

interface CassandraHistoryTaskLeaseCandidate extends HistoryTaskRecord {
  storageTask?: CassandraHistoryTask;
  semanticLookupLoaded: boolean;
}

const historyTaskLeaseCursorLimit = 16_384;
const historyTaskLeaseDueCandidateLimit = 8_192;

interface CassandraHistoryTaskLeaseDueCursor {
  pageToken?: string;
  maximumAvailableAt: number;
  pendingCandidates: CassandraHistoryTaskLeaseCandidate[];
}

function dueIndexSourceForTaskKind(kind: NewTask['kind']): CassandraHistoryTaskDueIndexSource {
  return kind === 'nexus-external' || kind === 'nexus-external-cancel' ||
    kind === 'nexus-http-callback' || kind === 'worker-command' ? 'outbound' : 'transfer';
}

function isMalformedHistoryTaskLookupError(error: unknown): boolean {
  return error instanceof TypeError || error instanceof RangeError;
}

function logHistoryTaskLookupFailure(task: CassandraHistoryTask, error: unknown): void {
  const queue = task.kind === 'history' ? 'outbound' : task.kind === 'timer' ? 'timer' : 'transfer';
  logCassandraHistoryTaskFailure(queue, 'decode', task.shardId, task.taskId, error);
}

function historyTaskFailureQueue(task: CassandraHistoryTask): CassandraHistoryTaskFailureQueue {
  if (task.kind === 'transfer') return 'transfer';
  if (task.kind === 'timer') return 'timer';
  if (task.kind === 'replication') return 'replication';
  if (task.kind === 'visibility') return 'visibility';
  return task.historyTaskType === 7 ? 'outbound' : 'history';
}

function historyTaskCandidateRecord(candidate: CassandraHistoryTaskLeaseCandidate): HistoryTaskRecord {
  const { storageTask: _storageTask, semanticLookupLoaded: _semanticLookupLoaded, ...record } = candidate;
  return record;
}

export function compareHistoryTaskKey(
  task: HistoryTaskRecord,
  key: NonNullable<HistoryTaskQuery['inclusiveMin']>,
  useFireTime: boolean,
): number {
  const keyTaskId = cassandraInt64(key.taskId, 'History task cursor ID');
  if (useFireTime && key.fireTime !== undefined) {
    if (!Number.isSafeInteger(key.fireTime)) throw new RangeError('History task cursor fire time must be a safe integer');
    if (task.fireTime !== key.fireTime) return task.fireTime < key.fireTime ? -1 : 1;
  }
  const taskId = BigInt(task.taskId);
  return taskId === keyTaskId ? 0 : taskId < keyTaskId ? -1 : 1;
}

export function historyTaskKindMatches(
  kind: HistoryTaskRecord['kind'],
  taskKinds: readonly HistoryTaskRecord['kind'][],
): boolean {
  if (taskKinds.includes(kind)) return true;
  if (kind === 'workflow' && taskKinds.includes('workflow-query')) return true;
  if (kind === 'child-close' && taskKinds.includes('parent-close')) return true;
  return kind === 'nexus' && taskKinds.some(taskKind => taskKind.startsWith('nexus'));
}

export function historyTaskMatchesQuery(task: HistoryTaskRecord, query: HistoryTaskQuery): boolean {
  if (!historyTaskKindMatches(task.kind, query.taskKinds)) return false;
  if (query.inclusiveMin && (query.inclusiveMin.taskId !== '0' ||
    query.useFireTime && query.inclusiveMin.fireTime !== undefined) &&
    compareHistoryTaskKey(task, query.inclusiveMin, query.useFireTime) < 0) return false;
  if (query.exclusiveMax && (query.exclusiveMax.taskId !== '0' ||
    query.useFireTime && query.exclusiveMax.fireTime !== undefined) &&
    compareHistoryTaskKey(task, query.exclusiveMax, query.useFireTime) >= 0) return false;
  if (query.after && (query.after.taskId !== '0' || query.useFireTime && query.after.fireTime !== undefined) &&
    compareHistoryTaskKey(task, query.after, query.useFireTime) <= 0) return false;
  return true;
}

export function compareHistoryTaskRecords(left: HistoryTaskRecord, right: HistoryTaskRecord, useFireTime: boolean): number {
  if (useFireTime && left.fireTime !== right.fireTime) return left.fireTime < right.fireTime ? -1 : 1;
  const leftId = BigInt(left.taskId);
  const rightId = BigInt(right.taskId);
  return leftId === rightId ? 0 : leftId < rightId ? -1 : 1;
}

export interface DecodedCassandraHistoryTask {
  kind: HistoryTaskRecord['kind'];
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskId: bigint;
  version: bigint;
  temporalTaskType: number;
  availableAt: number;
  timeoutType?: HistoryTaskRecord['timeoutType'];
}

export function historyTaskRecordFromDecodedTask(
  task: CassandraHistoryTask,
  decoded: DecodedCassandraHistoryTask,
  verifyVisibilityTime = false,
): HistoryTaskRecord {
  const storedTaskId = cassandraInt64(task.taskId, 'History task row ID');
  if (storedTaskId < 1n) throw new RangeError('Cassandra History task row ID must be positive');
  if (decoded.taskId !== storedTaskId) throw new TypeError(`Cassandra ${task.kind} task payload does not match its row ID`);
  if (verifyVisibilityTime && decoded.availableAt !== task.visibilityTimeMs) {
    throw new TypeError(`Cassandra ${task.kind} task payload does not match its visibility timestamp`);
  }
  return {
    namespaceId: decoded.namespaceId,
    workflowId: decoded.workflowId,
    runId: decoded.runId,
    taskId: storedTaskId.toString(),
    kind: decoded.kind,
    ...(decoded.timeoutType ? { timeoutType: decoded.timeoutType } : {}),
    temporalTaskType: decoded.temporalTaskType,
    fireTime: decoded.availableAt,
    version: safeHistoryTaskNumber(decoded.version, 'version'),
  };
}

export function historyTaskRecordFromCassandraTask(task: CassandraHistoryTask): HistoryTaskRecord | undefined {
  try {
    if (task.encoding !== 'proto3') throw new TypeError(`Cassandra ${task.kind} task encoding is unsupported`);

    if (task.kind === 'transfer') {
      const decoded = decodeCassandraHistoryTransferTask(task.payload);
      if (!decoded) return undefined;
      return historyTaskRecordFromDecodedTask(task, decoded);
    }

    if (task.kind === 'timer') {
      const decoded = decodeCassandraHistoryTimerTask(task.payload, task.lookup);
      if (!decoded) return undefined;
      return historyTaskRecordFromDecodedTask(task, decoded, true);
    }

    if (task.kind === 'replication') {
      return historyTaskRecordFromDecodedTask(task, decodeCassandraHistoryReplicationTask(task.payload));
    }
    if (task.kind === 'visibility') {
      return historyTaskRecordFromDecodedTask(task, decodeCassandraHistoryVisibilityTask(task.payload));
    }
    if (task.kind === 'history' && task.historyTaskType === 5) {
      return historyTaskRecordFromDecodedTask(task, decodeCassandraHistoryArchivalTask(task.payload), true);
    }
    if (task.kind === 'history' && task.historyTaskType === 7) {
      const decoded = decodeCassandraHistoryOutboundTask(task.payload);
      return decoded ? historyTaskRecordFromDecodedTask(task, decoded) : undefined;
    }
  } catch (error) {
    // Keep malformed rows stored while queue scans continue and report them once.
    logCassandraHistoryTaskFailure(historyTaskFailureQueue(task), 'decode', task.shardId, task.taskId, error);
  }
  return undefined;
}

export function validateHistoryTaskKey(key: HistoryTaskQuery['inclusiveMin'], useFireTime: boolean): void {
  if (!key) return;
  const taskId = cassandraInt64(key.taskId, 'History task cursor ID');
  if (taskId < 0n) throw new RangeError('History task cursor ID must not be negative');
  if (useFireTime && key.fireTime !== undefined) {
    if (!Number.isSafeInteger(key.fireTime) || !Number.isFinite(new Date(key.fireTime).getTime())) {
      throw new RangeError('History task cursor fire time must be a valid safe timestamp');
    }
  }
}

export function transferHistoryTaskBounds(query: HistoryTaskQuery): { minimumTaskId: bigint; maximumTaskId: bigint } {
  let minimumTaskId = 1n;
  let maximumTaskId = maximumExclusiveHistoryTaskId;
  const apply = (key: HistoryTaskQuery['inclusiveMin'], mode: 'min' | 'max' | 'after'): void => {
    if (!key || query.useFireTime && key.fireTime !== undefined || key.taskId === '0') return;
    const taskId = cassandraInt64(key.taskId, 'History task cursor ID');
    if (mode === 'min' && taskId > minimumTaskId) minimumTaskId = taskId;
    else if (mode === 'after' && taskId >= minimumTaskId) minimumTaskId = taskId + 1n;
    else if (mode === 'max' && taskId < maximumTaskId) maximumTaskId = taskId;
  };
  apply(query.inclusiveMin, 'min');
  apply(query.exclusiveMax, 'max');
  apply(query.after, 'after');
  return { minimumTaskId, maximumTaskId };
}

export function timerHistoryTaskBounds(query: HistoryTaskQuery): { minimumVisibilityTimeMs: number; maximumVisibilityTimeMs: number } {
  let minimumVisibilityTimeMs = minimumHistoryTaskTime;
  let maximumVisibilityTimeMs = maximumHistoryTaskTime;
  if (!query.useFireTime) return { minimumVisibilityTimeMs, maximumVisibilityTimeMs };
  for (const key of [query.inclusiveMin, query.after]) {
    if (key?.fireTime !== undefined && key.fireTime > minimumVisibilityTimeMs) {
      minimumVisibilityTimeMs = key.fireTime;
    }
  }
  const exclusiveMaximumTime = query.exclusiveMax?.fireTime;
  if (exclusiveMaximumTime !== undefined && exclusiveMaximumTime < maximumHistoryTaskTime) {
    maximumVisibilityTimeMs = Math.min(maximumVisibilityTimeMs, exclusiveMaximumTime + 1);
  }
  return { minimumVisibilityTimeMs, maximumVisibilityTimeMs };
}

export function retainHistoryTask<T extends HistoryTaskRecord>(
  tasks: T[],
  task: T,
  limit: number,
  alreadyOrdered: boolean,
  useFireTime: boolean,
): boolean {
  if (alreadyOrdered) {
    tasks.push(task);
    return tasks.length >= limit;
  }
  let low = 0;
  let high = tasks.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (compareHistoryTaskRecords(tasks[middle]!, task, useFireTime) <= 0) low = middle + 1;
    else high = middle;
  }
  if (tasks.length >= limit && low >= limit) return false;
  tasks.splice(low, 0, task);
  if (tasks.length > limit) tasks.pop();
  return false;
}

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryHistoryTaskQueueHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'historyTasks' | 'historyTaskLeases' | 'shardCoordinator' | 'connection' | 'isLocalActiveNamespace'
  | 'namespaces' | 'withWorkflowWriteLock' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryHistoryTaskQueue {
  private readonly historyTaskLeaseCursors = new Map<string, HistoryTaskQuery['after']>();
  private readonly historyTaskLeaseDueCursors = new Map<string, CassandraHistoryTaskLeaseDueCursor>();
  private readonly historyTaskLeaseDueIndexFallbackCursors = new Set<string>();
  private historyTaskLeaseDueCandidateCount = 0;
  private historyTaskLeaseShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryHistoryTaskQueueHost) {}

  private markHistoryTaskLeaseDueIndexFallback(key: string): void {
    // Due-index order is (available time, task ID), while the canonical scan resumes by task ID.
    // Start that scan at its beginning after dropping a page cursor so the two orders cannot skip work.
    this.historyTaskLeaseCursors.delete(key);
    this.historyTaskLeaseDueIndexFallbackCursors.delete(key);
    this.historyTaskLeaseDueIndexFallbackCursors.add(key);
    while (this.historyTaskLeaseDueIndexFallbackCursors.size > historyTaskLeaseCursorLimit) {
      const oldest = this.historyTaskLeaseDueIndexFallbackCursors.values().next().value as string | undefined;
      if (oldest === undefined) break;
      this.historyTaskLeaseDueIndexFallbackCursors.delete(oldest);
      this.historyTaskLeaseCursors.delete(oldest);
    }
  }

  private saveHistoryTaskLeaseDueCursor(
    key: string,
    cursor: CassandraHistoryTaskLeaseDueCursor | undefined,
  ): void {
    this.historyTaskLeaseDueCandidateCount -= this.historyTaskLeaseDueCursors.get(key)?.pendingCandidates.length ?? 0;
    this.historyTaskLeaseDueCursors.delete(key);
    if (cursor && !this.historyTaskLeaseDueIndexFallbackCursors.has(key) &&
      (cursor.pendingCandidates.length || cursor.pageToken)) {
      this.historyTaskLeaseDueCursors.set(key, cursor);
      this.historyTaskLeaseDueCandidateCount += cursor.pendingCandidates.length;
    }
    while (this.historyTaskLeaseDueCursors.size > historyTaskLeaseCursorLimit ||
      this.historyTaskLeaseDueCandidateCount > historyTaskLeaseDueCandidateLimit) {
      const oldest = this.historyTaskLeaseDueCursors.keys().next().value as string | undefined;
      if (oldest === undefined) break;
      this.historyTaskLeaseDueCandidateCount -= this.historyTaskLeaseDueCursors.get(oldest)?.pendingCandidates.length ?? 0;
      this.historyTaskLeaseDueCursors.delete(oldest);
      this.markHistoryTaskLeaseDueIndexFallback(oldest);
    }
  }

  async listHistoryTasks(query: HistoryTaskQuery): Promise<HistoryTaskRecord[]> {
    return (await this.listHistoryTaskCandidates(query, false)).map(historyTaskCandidateRecord);
  }

  private async listHistoryTaskCandidates(
    query: HistoryTaskQuery,
    includeStorageTasks: boolean,
  ): Promise<CassandraHistoryTaskLeaseCandidate[]> {
    if (!Number.isSafeInteger(query.limit) || query.limit < 0) {
      throw new RangeError('History task limit must be a non-negative safe integer');
    }
    if (query.limit === 0 || query.taskKinds.length === 0) return [];
    for (const key of [query.inclusiveMin, query.exclusiveMax, query.after]) {
      validateHistoryTaskKey(key, query.useFireTime);
    }
    await this.host.requiredOwnedShardRangeId(query.shardId);

    const candidates: CassandraHistoryTaskLeaseCandidate[] = [];
    const isTransferKind = (kind: HistoryTaskRecord['kind']): boolean =>
      kind !== 'timer' && kind !== 'timeout' && kind !== 'replication' && kind !== 'visibility' && kind !== 'archival';
    const shouldReadTransfer = query.taskKinds.some(isTransferKind);
    const shouldReadTimer = query.taskKinds.includes('timer') || query.taskKinds.includes('timeout');
    const shouldReadReplication = query.taskKinds.includes('replication');
    const shouldReadVisibility = query.taskKinds.includes('visibility');
    const shouldReadArchival = query.taskKinds.includes('archival');
    const shouldReadOutbound = query.taskKinds.some(kind => kind === 'worker-command' || kind.startsWith('nexus'));
    const pageSize = Math.min(500, query.limit);

    const readTaskRows = async (
      baseQuery: Omit<CassandraHistoryTaskQuery, 'pageSize' | 'nextPageToken'>,
      orderMatchesQuery: boolean,
    ): Promise<CassandraHistoryTaskLeaseCandidate[]> => {
      const taskRecords: CassandraHistoryTaskLeaseCandidate[] = [];
      let nextPageToken: string | undefined;
      let reachedLimit = false;
      do {
        const page = await this.host.historyTasks.getTasks({
          ...baseQuery,
          pageSize,
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        for (const storedTask of page.tasks) {
          let task = historyTaskRecordFromCassandraTask(storedTask);
          let storageTask = storedTask;
          let semanticLookupLoaded = false;
          const needsSemanticLookup = storedTask.kind === 'history' && storedTask.historyTaskType === 7 ||
            storedTask.kind === 'transfer' && [3, 5, 27].includes(task?.temporalTaskType ?? 0) ||
            storedTask.kind === 'timer' && query.taskKinds.includes('timeout') && task?.kind === 'timer';
          if (task && needsSemanticLookup) {
            let lookup: CassandraHistoryTask['lookup'];
            try {
              lookup = await this.host.historyTasks.getTaskLookup(storedTask, task);
            } catch (error) {
              if (!isMalformedHistoryTaskLookupError(error)) throw error;
              logHistoryTaskLookupFailure(storedTask, error);
              continue;
            }
            semanticLookupLoaded = true;
            if (lookup) storageTask = { ...storedTask, lookup };
            if (lookup?.timeoutType === 'session-worker-loss') {
              task = { ...task, kind: 'timeout', timeoutType: 'session-worker-loss' };
            } else if (lookup?.taskKind) {
              task = { ...task, kind: lookup.taskKind };
            }
          }
          if (!task || !historyTaskMatchesQuery(task, query)) continue;
          const candidate: CassandraHistoryTaskLeaseCandidate = {
            ...task,
            ...(includeStorageTasks ? { storageTask } : {}),
            semanticLookupLoaded,
          };
          if (retainHistoryTask(taskRecords, candidate, query.limit, orderMatchesQuery, query.useFireTime)) {
            reachedLimit = true;
            break;
          }
        }
        nextPageToken = page.nextPageToken;
      } while (nextPageToken && !reachedLimit);
      return taskRecords;
    };

    if (shouldReadTransfer) {
      const { minimumTaskId, maximumTaskId } = transferHistoryTaskBounds(query);
      if (minimumTaskId < maximumTaskId) {
        candidates.push(...await readTaskRows({
            shardId: query.shardId,
            kind: 'transfer',
            minimumTaskId,
            maximumTaskId,
          }, !query.useFireTime));
      }
    }

    if (shouldReadTimer) {
      const { minimumVisibilityTimeMs, maximumVisibilityTimeMs } = timerHistoryTaskBounds(query);
      if (minimumVisibilityTimeMs < maximumVisibilityTimeMs) {
        candidates.push(...await readTaskRows({
            shardId: query.shardId,
            kind: 'timer',
            minimumVisibilityTimeMs,
            maximumVisibilityTimeMs,
          }, query.useFireTime));
      }
    }

    if (shouldReadReplication || shouldReadVisibility || shouldReadOutbound) {
      const { minimumTaskId, maximumTaskId } = transferHistoryTaskBounds(query);
      if (minimumTaskId < maximumTaskId) {
        if (shouldReadReplication) candidates.push(...await readTaskRows({
          shardId: query.shardId,
          kind: 'replication',
          minimumTaskId,
          maximumTaskId,
        }, !query.useFireTime));
        if (shouldReadVisibility) candidates.push(...await readTaskRows({
          shardId: query.shardId,
          kind: 'visibility',
          minimumTaskId,
          maximumTaskId,
        }, !query.useFireTime));
        if (shouldReadOutbound) candidates.push(...await readTaskRows({
          shardId: query.shardId,
          kind: 'history',
          historyTaskType: 7,
          minimumTaskId,
          maximumTaskId,
        }, !query.useFireTime));
      }
    }

    if (shouldReadArchival) {
      const { minimumVisibilityTimeMs, maximumVisibilityTimeMs } = timerHistoryTaskBounds(query);
      if (minimumVisibilityTimeMs < maximumVisibilityTimeMs) candidates.push(...await readTaskRows({
        shardId: query.shardId,
        kind: 'history',
        historyTaskType: 5,
        minimumVisibilityTimeMs,
        maximumVisibilityTimeMs,
      }, query.useFireTime));
    }

    return candidates.sort((left, right) => compareHistoryTaskRecords(left, right, query.useFireTime))
      .slice(0, query.limit);
  }

  async leaseTask(
    namespaceId: string,
    taskQueue: string,
    kind: NewTask['kind'],
    owner: string,
    leaseMs: number,
    shouldStop: () => boolean = () => false,
  ): Promise<LeasedTask | undefined> {
    if (shouldStop() || !namespaceId || !owner || !Number.isFinite(leaseMs) || leaseMs <= 0 || isMatchingTaskKind(kind) ||
      !await this.host.isLocalActiveNamespace(namespaceId)) return undefined;
    const now = Date.now();
    const boundedLeaseMs = Math.max(1_000, Math.floor(leaseMs));
    if (!Number.isSafeInteger(now + boundedLeaseMs)) throw new RangeError('Cassandra task lease expiration exceeds the safe integer range');
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return undefined;
    const firstShard = this.historyTaskLeaseShardCursor % ownedShards.length;
    this.historyTaskLeaseShardCursor = (firstShard + 1) % ownedShards.length;
    const useFireTime = kind === 'timer' || kind === 'timeout';
    const pageSize = 128;

    for (let offset = 0; offset < ownedShards.length; offset += 1) {
      // A scan may span hundreds of shards. Stop between reads during shutdown.
      if (shouldStop()) return undefined;
      const shardId = ownedShards[(firstShard + offset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const cursorKey = JSON.stringify([shardId, kind, namespaceId, taskQueue]);
      let after = this.historyTaskLeaseCursors.get(cursorKey);
      if (after) {
        this.historyTaskLeaseCursors.delete(cursorKey);
        this.historyTaskLeaseCursors.set(cursorKey, after);
      }
      if (this.historyTaskLeaseDueIndexFallbackCursors.delete(cursorKey)) {
        this.historyTaskLeaseDueIndexFallbackCursors.add(cursorKey);
      }
      const dueSource = dueIndexSourceForTaskKind(kind);
      let dueIndexComplete = false;
      if (!useFireTime) {
        try {
          dueIndexComplete = await this.host.historyTasks.backfillDueIndex(shardId, rangeId, dueSource);
        } catch (error) {
          if (!(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
          this.markHistoryTaskLeaseDueIndexFallback(cursorKey);
          this.saveHistoryTaskLeaseDueCursor(cursorKey, undefined);
          after = undefined;
        }
      }
      let useDueIndexCursor = dueIndexComplete && !this.historyTaskLeaseDueIndexFallbackCursors.has(cursorKey);
      let candidates: CassandraHistoryTaskLeaseCandidate[] = [];
      if (useDueIndexCursor) {
        let dueCursor = this.historyTaskLeaseDueCursors.get(cursorKey);
        if (dueCursor && dueCursor.maximumAvailableAt > now) {
          this.saveHistoryTaskLeaseDueCursor(cursorKey, undefined);
          dueCursor = undefined;
        }
        const maximumAvailableAt = dueCursor?.maximumAvailableAt ?? now;
        if (dueCursor?.pendingCandidates.length) {
          candidates = dueCursor.pendingCandidates;
        } else {
          let page: CassandraHistoryTaskPage | undefined;
          try {
            page = await this.host.historyTasks.getDueIndexedTasks(
              shardId, rangeId, dueSource, maximumAvailableAt, pageSize, dueCursor?.pageToken,
            );
          } catch (error) {
            if (!(error instanceof CassandraHistoryTaskDueIndexRebuildError)) throw error;
            this.markHistoryTaskLeaseDueIndexFallback(cursorKey);
            this.saveHistoryTaskLeaseDueCursor(cursorKey, undefined);
            after = undefined;
            useDueIndexCursor = false;
          }
          if (page) {
            candidates = [];
            for (const storedTask of page.tasks) {
              let record = historyTaskRecordFromCassandraTask(storedTask);
              if (!record) continue;
              const needsSemanticLookup = storedTask.kind === 'history' && storedTask.historyTaskType === 7 ||
                storedTask.kind === 'transfer' && record.temporalTaskType !== undefined &&
                  [3, 5, 27].includes(record.temporalTaskType);
              let storageTask = storedTask;
              let semanticLookupLoaded = false;
              if (needsSemanticLookup) {
                let lookup: CassandraHistoryTask['lookup'];
                try {
                  lookup = await this.host.historyTasks.getTaskLookup(storedTask, record);
                } catch (error) {
                  if (!isMalformedHistoryTaskLookupError(error)) throw error;
                  logHistoryTaskLookupFailure(storedTask, error);
                  continue;
                }
                semanticLookupLoaded = true;
                if (lookup) storageTask = { ...storedTask, lookup };
                if (lookup?.taskKind) record = { ...record, kind: lookup.taskKind };
              }
              candidates.push({ ...record, storageTask, semanticLookupLoaded });
            }
            dueCursor = {
              maximumAvailableAt,
              pendingCandidates: candidates,
              ...(page.nextPageToken ? { pageToken: page.nextPageToken } : {}),
            };
            this.saveHistoryTaskLeaseDueCursor(cursorKey, dueCursor);
          }
        }
      }
      if (!useDueIndexCursor) {
        candidates = await this.listHistoryTaskCandidates({
          shardId,
          taskKinds: [kind],
          useFireTime,
          ...(useFireTime ? {
            exclusiveMax: { taskId: maximumExclusiveHistoryTaskId.toString(), fireTime: now + 1 },
          } : {
            inclusiveMin: { taskId: '1' },
            exclusiveMax: { taskId: maximumExclusiveHistoryTaskId.toString() },
          }),
          ...(after ? { after } : {}),
          limit: pageSize,
        }, true);
      }
      if (candidates.length === 0) {
        this.historyTaskLeaseCursors.delete(cursorKey);
        if (!useDueIndexCursor) {
          this.historyTaskLeaseDueIndexFallbackCursors.delete(cursorKey);
          this.saveHistoryTaskLeaseDueCursor(cursorKey, undefined);
        }
        continue;
      }
      for (const candidate of candidates) {
        const dueIndexCursorStillActive = useDueIndexCursor &&
          !this.historyTaskLeaseDueIndexFallbackCursors.has(cursorKey);
        if (dueIndexCursorStillActive) {
          const dueCursor = this.historyTaskLeaseDueCursors.get(cursorKey);
          if (dueCursor?.pendingCandidates[0] === candidate) {
            this.saveHistoryTaskLeaseDueCursor(cursorKey, {
              ...dueCursor,
              pendingCandidates: dueCursor.pendingCandidates.slice(1),
            });
          }
        }
        if (!useDueIndexCursor || dueIndexCursorStillActive) {
          this.historyTaskLeaseCursors.delete(cursorKey);
          this.historyTaskLeaseCursors.set(cursorKey, {
            taskId: candidate.taskId,
            ...(useFireTime ? { fireTime: candidate.fireTime } : {}),
          });
        }
        while (this.historyTaskLeaseCursors.size > historyTaskLeaseCursorLimit) {
          const oldest = this.historyTaskLeaseCursors.keys().next().value as string | undefined;
          if (oldest === undefined) break;
          const evictedDueCursor = this.historyTaskLeaseDueCursors.get(oldest);
          if (evictedDueCursor) {
            this.historyTaskLeaseDueCandidateCount -= evictedDueCursor.pendingCandidates.length;
            this.historyTaskLeaseDueCursors.delete(oldest);
            this.markHistoryTaskLeaseDueIndexFallback(oldest);
          } else {
            this.historyTaskLeaseDueIndexFallbackCursors.delete(oldest);
          }
          this.historyTaskLeaseCursors.delete(oldest);
        }
        const record = historyTaskCandidateRecord(candidate);
        if (record.namespaceId !== namespaceId || record.kind !== kind || record.fireTime > now) {
          continue;
        }
        let task = candidate.storageTask;
        if (!task) throw new Error('Cassandra History task lease candidate is missing its stored task row');
        if (!candidate.semanticLookupLoaded) {
          const lookup = await this.host.historyTasks.getTaskLookup(task, record);
          if (lookup) task = { ...task, lookup };
        }
        if (!task || task.lookup?.taskKind !== kind || task.lookup.scheduledEventId === undefined) {
          continue;
        }
        if (taskQueue && task.lookup.taskQueue !== taskQueue) continue;
        if (!taskQueue && kind !== 'worker-command' && task.lookup.taskQueue) {
          continue;
        }
        const key = { namespaceId: record.namespaceId, workflowId: record.workflowId, runId: record.runId };
        const leased = await this.host.withWorkflowWriteLock(key, async () => {
          if (!await this.host.isLocalActiveNamespace(namespaceId)) return undefined;
          await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
          const currentTask = await this.getCassandraHistoryTaskForRecord(shardId, record);
          if (!currentTask || currentTask.lookup?.taskKind !== kind ||
            currentTask.lookup.scheduledEventId === undefined ||
            taskQueue && currentTask.lookup.taskQueue !== taskQueue ||
            !taskQueue && kind !== 'worker-command' && currentTask.lookup.taskQueue) return undefined;
          const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
          const leaseNow = Math.max(now, Date.now());
          if (this.historyTaskAvailableAt(currentTask) > leaseNow) return undefined;
          const lease = await this.host.historyTaskLeases.lease(currentTask, owner, boundedLeaseMs, leaseNow, rangeId);
          return lease ? { lease, task: currentTask } : undefined;
        });
        const leasedTask = leased ? this.leasedHistoryTask(leased.lease, leased.task, record.fireTime) : undefined;
        if (!leasedTask) continue;
        return leasedTask;
      }
    }
    return undefined;
  }

  async getLeasedHistoryTask(
    lease: CassandraHistoryTaskLease,
  ): Promise<CassandraHistoryTask | undefined> {
    const task = await this.host.historyTasks.getTaskById(
      lease.historyShardId,
      lease.storageKind,
      lease.taskId,
      lease.storageVisibilityTimeMs,
      lease.storageKind === 'history' ? lease.storageRowType : undefined,
    );
    if (!task || task.rowType !== lease.storageRowType || task.visibilityTimeMs !== lease.storageVisibilityTimeMs) {
      return undefined;
    }
    const lookup = await this.host.historyTasks.getTaskLookup(task, lease);
    return lookup?.taskKind === lease.kind ? { ...task, lookup } : undefined;
  }

  leasedHistoryTask(
    lease: CassandraHistoryTaskLease,
    task: CassandraHistoryTask,
    availableAt?: number,
  ): LeasedTask | undefined {
    const lookup = task.lookup;
    const scheduledEventId = lookup?.scheduledEventId;
    if (!lookup?.taskKind || scheduledEventId === undefined || lookup.taskKind !== lease.kind) return undefined;
    const decodedAvailableAt = this.historyTaskAvailableAt(task);
    const decodedTimeoutType = task.kind === 'timer'
      ? decodeCassandraHistoryTimerTask(task.payload)?.timeoutType : undefined;
    const timeoutType = lookup.timeoutType ?? decodedTimeoutType;
    return {
      namespaceId: lease.namespaceId,
      workflowId: lease.workflowId,
      runId: lease.runId,
      historyShardId: lease.historyShardId,
      kind: lease.kind,
      taskQueue: lookup.taskQueue ?? '',
      ...(lookup.taskQueueNamespaceId ? { taskQueueNamespaceId: lookup.taskQueueNamespaceId } : {}),
      scheduledEventId,
      ...(lookup.workerCommandTaskToken === undefined ? {} : { workerCommandTaskToken: lookup.workerCommandTaskToken }),
      availableAt: availableAt ?? decodedAvailableAt ?? task.visibilityTimeMs,
      attempt: lease.attempt,
      ...(timeoutType ? { timeoutType } : {}),
      ...(lookup.triggerEventId === undefined ? {} : { triggerEventId: lookup.triggerEventId }),
      ...(lookup.triggerAttempt === undefined ? {} : { triggerAttempt: lookup.triggerAttempt }),
      ...(lookup.queryId === undefined ? {} : { queryId: lookup.queryId }),
      ...(lookup.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: lookup.callbackDeliveryId }),
      ...(lookup.callbackDeliveryAttempt === undefined ? {} : { callbackDeliveryAttempt: lookup.callbackDeliveryAttempt }),
      ...(lookup.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
      id: `cassandra-history-task:${lease.historyShardId}:${lease.taskId}`,
      taskToken: lease.taskToken,
      leaseOwner: lease.leaseOwner,
      leaseUntil: lease.leaseUntil,
    };
  }

  historyTaskAvailableAt(task: CassandraHistoryTask): number {
    const decoded = task.kind === 'timer'
      ? decodeCassandraHistoryTimerTask(task.payload)
      : task.kind === 'transfer'
        ? decodeCassandraHistoryTransferTask(task.payload)
        : task.kind === 'history' ? decodeCassandraHistoryOutboundTask(task.payload) : undefined;
    return decoded?.availableAt ?? task.visibilityTimeMs;
  }

  private async getCassandraHistoryTaskForRecord(
    shardId: number,
    record: HistoryTaskRecord,
  ): Promise<CassandraHistoryTask | undefined> {
    const outbound = record.kind === 'nexus-external' || record.kind === 'nexus-external-cancel' ||
      record.kind === 'nexus-http-callback' || record.kind === 'worker-command';
    const storageKind: CassandraHistoryTask['kind'] = record.kind === 'timer' || record.kind === 'timeout'
      ? 'timer' : outbound ? 'history' : 'transfer';
    const task = await this.host.historyTasks.getTaskById(
      shardId,
      storageKind,
      cassandraInt64(record.taskId, 'History task ID'),
      storageKind === 'timer' ? record.fireTime : undefined,
      storageKind === 'history' ? 7 : undefined,
    );
    if (!task) return undefined;
    const lookup = await this.host.historyTasks.getTaskLookup(task, record);
    return lookup ? { ...task, lookup } : task;
  }

  async removeHistoryTask(query: HistoryTaskRemovalQuery): Promise<boolean> {
    if (query.taskKinds.length === 0) return false;
    const taskId = cassandraInt64(query.taskId, 'History task ID');
    if (taskId < 0n) throw new RangeError('History task ID must be non-negative');
    if (query.fireTime !== undefined &&
      (!Number.isSafeInteger(query.fireTime) || !Number.isFinite(new Date(query.fireTime).getTime()))) {
      throw new RangeError('History task fire time must be a valid safe timestamp');
    }
    const requestedKinds = query.taskKinds;
    const removeTask = async (
      baseQuery: Omit<CassandraHistoryTaskQuery, 'pageSize' | 'nextPageToken'>,
    ): Promise<boolean> => {
      let nextPageToken: string | undefined;
      do {
        const page = await this.host.historyTasks.getTasks({
          ...baseQuery,
          pageSize: 100,
          ...(nextPageToken ? { nextPageToken } : {}),
        });
        for (const storedTask of page.tasks) {
          let task = historyTaskRecordFromCassandraTask(storedTask);
          if (task?.kind === 'timer' && requestedKinds.includes('timeout')) {
            const lookup = await this.host.historyTasks.getTaskLookup(storedTask, task);
            if (lookup?.timeoutType === 'session-worker-loss') {
              task = { ...task, kind: 'timeout', timeoutType: 'session-worker-loss' };
            }
          }
          if (!task || BigInt(task.taskId) !== taskId || !historyTaskKindMatches(task.kind, requestedKinds) ||
            query.fireTime !== undefined && task.fireTime !== query.fireTime) continue;
          const key = { namespaceId: task.namespaceId, workflowId: task.workflowId, runId: task.runId };
          return this.host.withWorkflowWriteLock(key, async () => {
            await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
            const rangeId = await this.host.requiredOwnedShardRangeId(query.shardId);
            const leaseDeletion = this.host.historyTaskLeases.deleteStatementForTask(storedTask);
            const applied = await commitCassandraHistoryShardBatch(this.host.connection, query.shardId, rangeId, [
              ...cassandraHistoryTaskDeletionStatements([storedTask]),
              ...(leaseDeletion ? [leaseDeletion] : []),
            ]);
            if (!applied) throw new HistoryShardOwnershipLostError(query.shardId);
            return true;
          });
        }
        nextPageToken = page.nextPageToken;
      } while (nextPageToken);
      return false;
    };

    if (query.taskKinds.some(kind => kind !== 'timer' && kind !== 'timeout' && kind !== 'replication' &&
      kind !== 'visibility' && kind !== 'archival') && taskId < maximumExclusiveHistoryTaskId &&
      await removeTask({
        shardId: query.shardId,
        kind: 'transfer',
        minimumTaskId: taskId,
        maximumTaskId: taskId + 1n,
      })) return true;

    if (query.taskKinds.includes('replication') && taskId < maximumExclusiveHistoryTaskId && await removeTask({
      shardId: query.shardId,
      kind: 'replication',
      minimumTaskId: taskId,
      maximumTaskId: taskId + 1n,
    })) return true;

    if (query.taskKinds.includes('visibility') && taskId < maximumExclusiveHistoryTaskId && await removeTask({
      shardId: query.shardId,
      kind: 'visibility',
      minimumTaskId: taskId,
      maximumTaskId: taskId + 1n,
    })) return true;

    if (query.taskKinds.some(kind => kind === 'worker-command' || kind.startsWith('nexus')) &&
      taskId < maximumExclusiveHistoryTaskId && await removeTask({
        shardId: query.shardId,
        kind: 'history',
        historyTaskType: 7,
        minimumTaskId: taskId,
        maximumTaskId: taskId + 1n,
      })) return true;

    if (query.taskKinds.includes('timer') || query.taskKinds.includes('timeout')) {
      const minimumVisibilityTimeMs = query.fireTime ?? minimumHistoryTaskTime;
      const maximumVisibilityTimeMs = query.fireTime === undefined
        ? maximumHistoryTaskTime
        : query.fireTime < maximumHistoryTaskTime ? query.fireTime + 1 : maximumHistoryTaskTime;
      if (minimumVisibilityTimeMs < maximumVisibilityTimeMs) {
        if (await removeTask({
            shardId: query.shardId,
            kind: 'timer',
            minimumVisibilityTimeMs,
            maximumVisibilityTimeMs,
          })) return true;
      }
    }

    if (query.taskKinds.includes('archival')) {
      const minimumVisibilityTimeMs = query.fireTime ?? minimumHistoryTaskTime;
      const maximumVisibilityTimeMs = query.fireTime === undefined
        ? maximumHistoryTaskTime
        : query.fireTime < maximumHistoryTaskTime ? query.fireTime + 1 : maximumHistoryTaskTime;
      if (minimumVisibilityTimeMs < maximumVisibilityTimeMs && await removeTask({
        shardId: query.shardId,
        kind: 'history',
        historyTaskType: 5,
        minimumVisibilityTimeMs,
        maximumVisibilityTimeMs,
      })) return true;
    }

    return false;
  }
}
