/**
 * Time skipping: the per-workflow time-skipping index used to advance timers in tests, and the test
 * service's virtual clock, its lock count and registered sleeps.
 *
 * Invariants: advancing a workflow's time-skipping tasks runs under withWorkflowWriteLock with the
 * shard range fence. The test service clock row is updated with a conditional write on its revision
 * (IF revision = ?), and sleep rows are created with IF NOT EXISTS, so concurrent callers on
 * several hosts cannot overwrite each other.
 */
import { types } from 'cassandra-driver';
import { forEachConcurrent } from '../async-concurrency.js';
import { cassandraInt64 } from './cassandra.js';
import {
  cassandraHistoryTaskDeletionStatements,
  cassandraHistoryTaskStatements,
  type CassandraHistoryTask,
} from './cassandra-history-tasks.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import type {
  TestServiceSleepRegistration,
  TestServiceTimeSkippingState,
  WorkflowTimeSkippingAdvanceResult,
} from './store.js';
import {
  type WorkflowRecord,
  type WorkflowKey,
  HistoryShardOwnershipLostError,
  type MatchingTaskSnapshot,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import {
  decodeCassandraHistoryTimerTask,
  decodeCassandraWorkflowTransferTask,
  encodeCassandraWorkflowStartTask,
} from './cassandra-history-task-codec.js';
import { getCassandraActivityExecutionState } from './cassandra-workflow-record-codec.js';
import {
  workflowTimeSkippingRowType,
  workflowTimeSkippingIndexStatement,
  reviseMatchingTaskSnapshot,
  safeHistoryTaskNumber,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

export interface CassandraTestServiceClockRow {
  enabled: boolean;
  lockCount: number;
  logicalTimeMs: bigint;
  wallTimeAtLogicalTimeMs: bigint;
  revision: bigint;
}

export const testServiceClockId = 1;

export const testServiceSleepBucket = 0;

const TIME_SKIPPING_READ_CONCURRENCY = 16;
const TIME_SKIPPING_TASK_LEASE_CONCURRENCY = 8;
const TIME_SKIPPING_ACTIVITY_RETRY_CONCURRENCY = 4;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryTimeSkippingHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'executions' | 'namespaces' | 'historyTasks' | 'historyTaskLeases' | 'matchingOutbox'
  | 'matchingTaskStartReader' | 'shardCoordinator' | 'connection' | 'historyShardCount' | 'getWorkflow'
  | 'workflowReplicationOutboxStatements' | 'getActivityPause' | 'withWorkflowWriteLock'
  | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryTimeSkipping {
  constructor(private readonly host: CassandraPrimaryTimeSkippingHost) {}

  async listTimeSkippingWorkflows(ownedOnly = true): Promise<WorkflowRecord[]> {
    const keys: WorkflowKey[] = [];
    const readShard = async (shardId: number): Promise<WorkflowKey[]> => {
      const shardKeys: WorkflowKey[] = [];
      let pageState: Buffer | undefined;
      do {
        const page = await this.host.connection.execute(`SELECT namespace_id, workflow_id, run_id FROM executions
          WHERE shard_id = ? AND type = ?`, [shardId, workflowTimeSkippingRowType], {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        for (const row of page.rows as unknown as Array<Record<string, unknown>>) {
          if (row.namespace_id === undefined || typeof row.workflow_id !== 'string' || row.run_id === undefined) continue;
          shardKeys.push({
            namespaceId: types.Uuid.fromString(String(row.namespace_id)).toString(),
            workflowId: row.workflow_id,
            runId: types.Uuid.fromString(String(row.run_id)).toString(),
          });
        }
        pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
      return shardKeys;
    };
    const appendShardBatch = async (shardIds: readonly number[]): Promise<void> => {
      const results = await Promise.allSettled(shardIds.map(readShard));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        for (const key of result.value) keys.push(key);
      }
    };
    if (ownedOnly) {
      const ownedShards = await this.host.shardCoordinator.ownedShardIds();
      for (let offset = 0; offset < ownedShards.length; offset += TIME_SKIPPING_READ_CONCURRENCY) {
        await appendShardBatch(ownedShards.slice(offset, offset + TIME_SKIPPING_READ_CONCURRENCY));
      }
    } else {
      for (let firstShard = 1; firstShard <= this.host.historyShardCount; firstShard += TIME_SKIPPING_READ_CONCURRENCY) {
        const shardIds = Array.from({
          length: Math.min(TIME_SKIPPING_READ_CONCURRENCY, this.host.historyShardCount - firstShard + 1),
        }, (_, index) => firstShard + index);
        await appendShardBatch(shardIds);
      }
    }
    const records: Array<WorkflowRecord | undefined> = [];
    for (let offset = 0; offset < keys.length; offset += TIME_SKIPPING_READ_CONCURRENCY) {
      const results = await Promise.allSettled(keys.slice(offset, offset + TIME_SKIPPING_READ_CONCURRENCY)
        .map(key => this.host.getWorkflow(key)));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        records.push(result.value);
      }
    }
    return records.filter((record): record is WorkflowRecord => record?.status === 'running');
  }

  async removeTimeSkippingWorkflow(key: WorkflowKey): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const rangeId = await this.host.shardCoordinator.ownedShardRangeId(shardId);
      if (rangeId === undefined) return;
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
        workflowTimeSkippingIndexStatement(key, shardId, false),
      ]);
      if (!applied) throw new HistoryShardOwnershipLostError(shardId);
    });
  }

  private async isSkippableActivityRetry(
    key: WorkflowKey,
    scheduledEventId: number,
    availableAt: number | undefined,
    upToTime: number,
    executionPromise?: ReturnType<CassandraPrimaryTimeSkippingHost['executions']['getWorkflowExecution']>,
  ): Promise<boolean> {
    if (availableAt === undefined || availableAt <= upToTime) return false;
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const [execution, pause] = await Promise.all([
      executionPromise ?? this.host.executions.getWorkflowExecution({ ...key, shardId }),
      this.host.getActivityPause(key, scheduledEventId),
    ]);
    const state = execution ? getCassandraActivityExecutionState(execution.maps, key, scheduledEventId) : undefined;
    const scheduledAt = state?.currentAttemptScheduledTime ?? state?.nextAttemptScheduleTime;
    return state?.state === 'scheduled' && state.attempt > 1 && scheduledAt === availableAt && pause?.paused !== true;
  }

  async hasWorkflowInFlightTasks(
    key: WorkflowKey,
    upToTime = Date.now(),
    allowWorkflowStartBackoff = false,
  ): Promise<boolean> {
    if (!Number.isSafeInteger(upToTime) || upToTime < 0) {
      throw new RangeError('Cassandra workflow in-flight task cutoff must be a non-negative safe integer');
    }
    const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
    if (!listSnapshots) throw new Error('Cassandra Matching workflow task snapshot reader is not configured');
    const matchingSnapshots = await listSnapshots.call(this.host.matchingTaskStartReader, key);
    for (const snapshot of matchingSnapshots) {
      if (snapshot.state !== 'queued' && snapshot.state !== 'leased') continue;
      if (snapshot.state === 'queued' && snapshot.kind === 'activity' &&
        await this.isSkippableActivityRetry(key, snapshot.scheduledEventId,
          snapshot.availableAt ?? snapshot.createdAt, upToTime)) continue;
      if (snapshot.state === 'queued' && snapshot.kind === 'workflow' && allowWorkflowStartBackoff &&
        (snapshot.availableAt ?? snapshot.createdAt) > upToTime) continue;
      return true;
    }

    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const tasks = await this.host.historyTasks.getTasksForWorkflow(shardId, key);
    const leaseLookupNow = Date.now();
    for (let offset = 0; offset < tasks.length; offset += TIME_SKIPPING_TASK_LEASE_CONCURRENCY) {
      const batch = tasks.slice(offset, offset + TIME_SKIPPING_TASK_LEASE_CONCURRENCY);
      const leaseResults = await Promise.allSettled(batch.map(task =>
        this.host.historyTaskLeases.getByTask(task, leaseLookupNow)));
      for (let index = 0; index < batch.length; index += 1) {
        const task = batch[index]!;
        const leaseResult = leaseResults[index]!;
        if (leaseResult.status === 'rejected') throw leaseResult.reason;
        if (leaseResult.value) return true;
        const taskKind = task.lookup?.taskKind;
        if (task.kind === 'transfer' && taskKind === 'activity') {
          const decoded = decodeCassandraWorkflowTransferTask(task.payload);
          if (decoded?.kind === 'activity' &&
            await this.isSkippableActivityRetry(key, decoded.scheduledEventId, decoded.availableAt, upToTime)) continue;
        }
        if (task.kind === 'transfer' && taskKind === 'workflow' && allowWorkflowStartBackoff) {
          const decoded = decodeCassandraWorkflowTransferTask(task.payload);
          if (decoded?.kind === 'workflow' && decoded.availableAt > upToTime) continue;
        }
        const timeoutLike = taskKind === 'timer' || taskKind === 'timeout';
        if (!timeoutLike) return true;
        const decoded = task.kind === 'timer' ? decodeCassandraHistoryTimerTask(task.payload) : undefined;
        const fireTime = decoded?.availableAt ?? task.visibilityTimeMs;
        if (fireTime <= upToTime) return true;
      }
    }
    return false;
  }

  async advanceWorkflowTimeSkippingTasks(
    key: WorkflowKey,
    targetTime: number,
    now: number,
    requireTestServiceTimeSkippingUnlocked = false,
    allowWorkflowStartBackoff = false,
    allowWorkflowTimeoutSkipping = !allowWorkflowStartBackoff,
  ): Promise<WorkflowTimeSkippingAdvanceResult> {
    if (!Number.isSafeInteger(targetTime) || targetTime < 0 || !Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Cassandra workflow time-skipping bounds must be non-negative safe integers');
    }
    if (requireTestServiceTimeSkippingUnlocked) {
      const clock = await this.getTestServiceTimeSkippingState(now);
      if (!clock || clock.enabled && clock.lockCount > 0) return { taskCount: 0 };
    }
    return this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      let workflowExecutionPromise: ReturnType<CassandraPrimaryTimeSkippingHost['executions']['getWorkflowExecution']> | undefined;
      const getWorkflowExecution = (): ReturnType<CassandraPrimaryTimeSkippingHost['executions']['getWorkflowExecution']> => {
        workflowExecutionPromise ??= this.host.executions.getWorkflowExecution({ ...key, shardId });
        return workflowExecutionPromise;
      };
      const getLeasedTasks = async (tasks: readonly CassandraHistoryTask[]): Promise<Set<CassandraHistoryTask>> => {
        const leased = new Set<CassandraHistoryTask>();
        await forEachConcurrent(tasks, TIME_SKIPPING_TASK_LEASE_CONCURRENCY, async task => {
          if (await this.host.historyTaskLeases.getByTask(task)) leased.add(task);
        });
        return leased;
      };
      const getSkippableActivityRetries = async <T extends { scheduledEventId: number; availableAt: number }>(
        candidates: readonly T[],
      ): Promise<T[]> => {
        const eligible = new Array<T | undefined>(candidates.length);
        await forEachConcurrent(candidates.map((candidate, index) => ({ candidate, index })),
          TIME_SKIPPING_ACTIVITY_RETRY_CONCURRENCY, async ({ candidate, index }) => {
            if (await this.isSkippableActivityRetry(
              key, candidate.scheduledEventId, candidate.availableAt, now, getWorkflowExecution(),
            )) eligible[index] = candidate;
          });
        return eligible.filter((candidate): candidate is T => candidate !== undefined);
      };
      const historyTasks = await this.host.historyTasks.getTasksForWorkflow(shardId, key);
      const listSnapshots = this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots;
      const matchingSnapshots = listSnapshots
        ? await listSnapshots.call(this.host.matchingTaskStartReader, key)
        : [];
      const eligibleTimers: Array<{
        task: CassandraHistoryTask;
        decoded: NonNullable<ReturnType<typeof decodeCassandraHistoryTimerTask>>;
      }> = [];
      const eligibleActivityTransfers: Array<{
        task: CassandraHistoryTask;
        decoded: NonNullable<ReturnType<typeof decodeCassandraWorkflowTransferTask>>;
      }> = [];
      const eligibleWorkflowTransfers: Array<{
        task: CassandraHistoryTask;
        decoded: NonNullable<ReturnType<typeof decodeCassandraWorkflowTransferTask>>;
      }> = [];
      const eligibleActivitySnapshots: MatchingTaskSnapshot[] = [];
      const eligibleWorkflowSnapshots: MatchingTaskSnapshot[] = [];
      const timerCandidates: Array<{
        task: CassandraHistoryTask;
        decoded: NonNullable<ReturnType<typeof decodeCassandraHistoryTimerTask>>;
      }> = [];
      for (const task of historyTasks) {
        if (task.kind !== 'timer') continue;
        const decoded = decodeCassandraHistoryTimerTask(task.payload, task.lookup);
        if (!decoded || decoded.availableAt <= now || decoded.availableAt > targetTime ||
          decoded.kind === 'timeout' && (!allowWorkflowTimeoutSkipping ||
            decoded.timeoutType !== 'workflow-run' && decoded.timeoutType !== 'workflow-execution')) continue;
        timerCandidates.push({ task, decoded });
      }
      const leasedTimers = await getLeasedTasks(timerCandidates.map(candidate => candidate.task));
      for (const candidate of timerCandidates) {
        if (!leasedTimers.has(candidate.task)) eligibleTimers.push(candidate);
      }
      const activityTransferCandidates: Array<{
        task: CassandraHistoryTask;
        decoded: NonNullable<ReturnType<typeof decodeCassandraWorkflowTransferTask>>;
        scheduledEventId: number;
        availableAt: number;
      }> = [];
      for (const task of historyTasks) {
        if (task.kind !== 'transfer' || task.lookup?.taskKind !== 'activity') continue;
        const decoded = decodeCassandraWorkflowTransferTask(task.payload);
        if (!decoded || decoded.kind !== 'activity' || decoded.availableAt <= now || decoded.availableAt > targetTime ||
          !Number.isSafeInteger(decoded.scheduledEventId)) continue;
        activityTransferCandidates.push({
          task,
          decoded,
          scheduledEventId: decoded.scheduledEventId,
          availableAt: decoded.availableAt,
        });
      }
      const skippableActivityTransfers = await getSkippableActivityRetries(activityTransferCandidates);
      const leasedActivityTransfers = await getLeasedTasks(skippableActivityTransfers.map(candidate => candidate.task));
      for (const candidate of skippableActivityTransfers) {
        if (!leasedActivityTransfers.has(candidate.task)) {
          eligibleActivityTransfers.push({ task: candidate.task, decoded: candidate.decoded });
        }
      }
      if (allowWorkflowStartBackoff) {
        const workflowTransferCandidates = historyTasks.filter(task =>
          task.kind === 'transfer' && task.lookup?.taskKind === 'workflow');
        const leasedWorkflowTransfers = await getLeasedTasks(workflowTransferCandidates);
        for (const task of workflowTransferCandidates) {
          if (leasedWorkflowTransfers.has(task)) continue;
          const decoded = decodeCassandraWorkflowTransferTask(task.payload);
          if (!decoded || decoded.kind !== 'workflow' || decoded.availableAt <= now || decoded.availableAt > targetTime) continue;
          eligibleWorkflowTransfers.push({ task, decoded });
        }
      }
      const activitySnapshotCandidates: Array<{
        snapshot: MatchingTaskSnapshot;
        scheduledEventId: number;
        availableAt: number;
      }> = [];
      for (const snapshot of matchingSnapshots) {
        const availableAt = snapshot.availableAt ?? snapshot.createdAt;
        if (snapshot.state !== 'queued' || snapshot.kind !== 'activity' || availableAt <= now || availableAt > targetTime) continue;
        activitySnapshotCandidates.push({ snapshot, scheduledEventId: snapshot.scheduledEventId, availableAt });
      }
      const skippableActivitySnapshots = await getSkippableActivityRetries(activitySnapshotCandidates);
      eligibleActivitySnapshots.push(...skippableActivitySnapshots.map(candidate => candidate.snapshot));
      if (allowWorkflowStartBackoff) {
        for (const snapshot of matchingSnapshots) {
          const availableAt = snapshot.availableAt ?? snapshot.createdAt;
          if (snapshot.state !== 'queued' || snapshot.kind !== 'workflow' || availableAt <= now || availableAt > targetTime) continue;
          eligibleWorkflowSnapshots.push(snapshot);
        }
      }
      const candidateTimes = [
        ...eligibleTimers.map(item => item.decoded.availableAt),
        ...eligibleActivityTransfers.map(item => item.decoded.availableAt),
        ...eligibleActivitySnapshots.map(snapshot => snapshot.availableAt ?? snapshot.createdAt),
        ...eligibleWorkflowTransfers.map(item => item.decoded.availableAt),
        ...eligibleWorkflowSnapshots.map(snapshot => snapshot.availableAt ?? snapshot.createdAt),
      ];
      if (candidateTimes.length === 0) return { taskCount: 0 };
      const nextTime = Math.min(...candidateTimes);
      const dueTimers = eligibleTimers.filter(item => item.decoded.availableAt === nextTime);
      const dueActivityTransfers = eligibleActivityTransfers.filter(item => item.decoded.availableAt === nextTime);
      const dueActivitySnapshots = eligibleActivitySnapshots.filter(
        snapshot => (snapshot.availableAt ?? snapshot.createdAt) === nextTime,
      );
      const dueWorkflowTransfers = eligibleWorkflowTransfers.filter(item => item.decoded.availableAt === nextTime);
      const dueWorkflowSnapshots = eligibleWorkflowSnapshots.filter(
        snapshot => (snapshot.availableAt ?? snapshot.createdAt) === nextTime,
      );
      const movedTimerTasks = dueTimers.map(({ task, decoded }) => encodeCassandraWorkflowStartTask({
        ...key,
        kind: decoded.kind,
        taskQueue: '',
        scheduledEventId: decoded.eventId,
        availableAt: now,
        ...(decoded.timeoutType ? { timeoutType: decoded.timeoutType } : {}),
        attempt: decoded.scheduleAttempt,
      }, task.taskId, decoded.version, now));
      const movedActivityTransferTasks = dueActivityTransfers.map(({ task, decoded }) => encodeCassandraWorkflowStartTask({
        ...key,
        kind: 'activity',
        taskQueue: decoded.taskQueue,
        ...(decoded.taskQueueNamespaceId ? { taskQueueNamespaceId: decoded.taskQueueNamespaceId } : {}),
        scheduledEventId: decoded.scheduledEventId,
        availableAt: now,
        ...(task.lookup?.attempt === undefined ? {} : { attempt: task.lookup.attempt }),
        ...(task.lookup?.resetAttempt === undefined ? {} : { resetAttempt: task.lookup.resetAttempt }),
      }, task.taskId, decoded.version, now));
      const movedWorkflowTransferTasks = dueWorkflowTransfers.map(({ task, decoded }) => encodeCassandraWorkflowStartTask({
        ...key,
        kind: 'workflow',
        taskQueue: decoded.taskQueue,
        ...(decoded.taskQueueNamespaceId ? { taskQueueNamespaceId: decoded.taskQueueNamespaceId } : {}),
        scheduledEventId: decoded.scheduledEventId,
        availableAt: now,
        ...(task.lookup?.attempt === undefined ? {} : { attempt: task.lookup.attempt }),
      }, task.taskId, decoded.version, now));
      const movedMatchingSnapshots = [...dueActivitySnapshots, ...dueWorkflowSnapshots].map(snapshot =>
        reviseMatchingTaskSnapshot(snapshot, { availableAt: now }));
      const workflow = await getWorkflowExecution();
      if (!workflow) return { taskCount: 0 };
      const replicationStatements = await this.host.workflowReplicationOutboxStatements(
        key, shardId, rangeId, workflow.databaseRecordVersion,
      );
      const statements = [
        ...cassandraHistoryTaskDeletionStatements(dueTimers.map(item => item.task)),
        ...cassandraHistoryTaskStatements(shardId, movedTimerTasks),
        ...cassandraHistoryTaskStatements(shardId, movedActivityTransferTasks),
        ...cassandraHistoryTaskStatements(shardId, movedWorkflowTransferTasks),
        ...this.host.matchingOutbox.statements(shardId, movedMatchingSnapshots),
        ...replicationStatements,
      ];
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
      if (!applied) throw new HistoryShardOwnershipLostError(shardId);
      return {
        taskCount: movedTimerTasks.length + movedActivityTransferTasks.length + movedWorkflowTransferTasks.length +
          movedMatchingSnapshots.length,
        targetTime: nextTime,
      };
    });
  }

  async initializeTestServiceTimeSkipping(initialTime: number, enabled: boolean, reset: boolean): Promise<void> {
    if (!Number.isSafeInteger(initialTime) || initialTime < 0) {
      throw new RangeError('Cassandra TestService initial time must be a non-negative safe integer');
    }
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.readTestServiceClock();
      if (!current) {
        const inserted = await this.host.connection.execute(`INSERT INTO ts_test_service_clock(
            singleton_id, is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms, revision
          ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
          testServiceClockId, enabled, Number(enabled), BigInt(initialTime), BigInt(initialTime), 1n,
        ], this.host.connection.conditionalOptions());
        if (!inserted.wasApplied()) continue;
        if (reset || enabled) await this.clearTestServiceSleeps();
        return;
      }
      if (!reset && (!enabled || current.enabled)) return;
      const next: CassandraTestServiceClockRow = {
        enabled,
        lockCount: Number(enabled),
        logicalTimeMs: BigInt(initialTime),
        wallTimeAtLogicalTimeMs: BigInt(initialTime),
        revision: current.revision + 1n,
      };
      if (!await this.writeTestServiceClock(current, next)) continue;
      await this.clearTestServiceSleeps();
      return;
    }
    throw new Error('Cassandra TestService clock changed too often during initialization');
  }

  async getTestServiceTimeSkippingState(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.validateTestServiceNow(now);
    const row = await this.readTestServiceClock();
    return row ? this.testServiceClockState(row, now) : undefined;
  }

  async lockTestServiceTimeSkipping(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.validateTestServiceNow(now);
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.readTestServiceClock();
      if (!current || !current.enabled) return undefined;
      if (current.lockCount >= 2_147_483_647) throw new RangeError('Cassandra TestService clock lock count overflowed');
      const currentTime = this.testServiceCurrentTime(current, now);
      const next = {
        ...current,
        lockCount: current.lockCount + 1,
        logicalTimeMs: BigInt(currentTime),
        wallTimeAtLogicalTimeMs: BigInt(now),
        revision: current.revision + 1n,
      };
      if (await this.writeTestServiceClock(current, next)) return this.testServiceClockState(next, now);
    }
    throw new Error('Cassandra TestService clock changed too often while locking');
  }

  async unlockTestServiceTimeSkipping(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.validateTestServiceNow(now);
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.readTestServiceClock();
      if (!current || !current.enabled || current.lockCount < 1) return undefined;
      const currentTime = this.testServiceCurrentTime(current, now);
      const next = {
        ...current,
        lockCount: current.lockCount - 1,
        logicalTimeMs: BigInt(currentTime),
        wallTimeAtLogicalTimeMs: BigInt(now),
        revision: current.revision + 1n,
      };
      if (await this.writeTestServiceClock(current, next)) return this.testServiceClockState(next, now);
    }
    throw new Error('Cassandra TestService clock changed too often while unlocking');
  }

  async advanceTestServiceTimeSkipping(targetTime: number, now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.validateTestServiceNow(now);
    if (!Number.isSafeInteger(targetTime) || targetTime < 0) {
      throw new RangeError('Cassandra TestService target time must be a non-negative safe integer');
    }
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.readTestServiceClock();
      if (!current || !current.enabled) return undefined;
      const currentTime = this.testServiceCurrentTime(current, now);
      if (current.lockCount > 0) return { enabled: true, lockCount: current.lockCount, currentTime };
      const nextTime = Math.max(currentTime, targetTime);
      const next = {
        ...current,
        logicalTimeMs: BigInt(nextTime),
        wallTimeAtLogicalTimeMs: BigInt(now),
        revision: current.revision + 1n,
      };
      if (await this.writeTestServiceClock(current, next)) return this.testServiceClockState(next, now);
    }
    throw new Error('Cassandra TestService clock changed too often while advancing');
  }

  async createTestServiceSleep(
    id: string,
    durationMs: number,
    now: number,
    unlockTimeSkipping: boolean,
  ): Promise<TestServiceSleepRegistration | undefined> {
    this.validateTestServiceNow(now);
    if (!id || !Number.isSafeInteger(durationMs) || durationMs < 0 || !Number.isSafeInteger(now + durationMs)) {
      throw new RangeError('Cassandra TestService sleep ID or duration is invalid');
    }
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.readTestServiceClock();
      if (!current || !current.enabled || unlockTimeSkipping && current.lockCount < 1) return undefined;
      const currentTime = this.testServiceCurrentTime(current, now);
      const lockCount = current.lockCount - Number(unlockTimeSkipping);
      if (unlockTimeSkipping) {
        const next = {
          ...current,
          lockCount,
          logicalTimeMs: BigInt(currentTime),
          wallTimeAtLogicalTimeMs: BigInt(now),
          revision: current.revision + 1n,
        };
        if (!await this.writeTestServiceClock(current, next)) continue;
      }
      const targetTime = currentTime + durationMs;
      await this.insertTestServiceSleep(id, targetTime);
      return { targetTime, state: { enabled: true, lockCount, currentTime } };
    }
    throw new Error('Cassandra TestService clock changed too often while creating a sleep');
  }

  async registerTestServiceSleep(
    id: string,
    targetTime: number,
    now: number,
  ): Promise<TestServiceTimeSkippingState | undefined> {
    this.validateTestServiceNow(now);
    if (!id || !Number.isSafeInteger(targetTime) || targetTime < 0) {
      throw new RangeError('Cassandra TestService sleep ID or target time is invalid');
    }
    const current = await this.readTestServiceClock();
    if (!current || !current.enabled) return undefined;
    await this.insertTestServiceSleep(id, targetTime);
    return this.testServiceClockState(current, now);
  }

  async removeTestServiceSleep(id: string): Promise<void> {
    if (!id) return;
    const selected = await this.host.connection.execute(`SELECT target_time FROM ts_test_service_sleeps_by_id
      WHERE bucket = ? AND sleep_id = ?`, [testServiceSleepBucket, id]);
    const target = selected.rows[0]?.target_time;
    if (target === undefined) return;
    const targetTime = cassandraInt64(target, 'TestService sleep target');
    // Rows of ts_test_service_sleeps_by_id are created with IF NOT EXISTS; keep every later write a
    // lightweight transaction as well so plain and Paxos writes never race on the same row.
    await this.host.connection.execute(`DELETE FROM ts_test_service_sleeps_by_id WHERE bucket = ? AND sleep_id = ?
      IF target_time = ?`, [testServiceSleepBucket, id, targetTime], this.host.connection.conditionalOptions());
    await this.host.connection.execute(`DELETE FROM ts_test_service_sleeps_by_time
      WHERE bucket = ? AND target_time = ? AND sleep_id = ?`, [testServiceSleepBucket, targetTime, id]);
  }

  async nextTestServiceSleepTarget(): Promise<number | undefined> {
    for (;;) {
      const result = await this.host.connection.execute(`SELECT target_time, sleep_id FROM ts_test_service_sleeps_by_time
        WHERE bucket = ? LIMIT 1`, [testServiceSleepBucket]);
      const row = result.rows[0] as { target_time?: unknown; sleep_id?: unknown } | undefined;
      if (!row || typeof row.sleep_id !== 'string') return undefined;
      const targetTime = cassandraInt64(row.target_time, 'TestService sleep target');
      const stored = await this.host.connection.execute(`SELECT target_time FROM ts_test_service_sleeps_by_id
        WHERE bucket = ? AND sleep_id = ?`, [testServiceSleepBucket, row.sleep_id]);
      if (stored.rows[0] && cassandraInt64(stored.rows[0].target_time, 'TestService sleep target') === targetTime) {
        return safeHistoryTaskNumber(targetTime, 'TestService sleep target');
      }
      await this.host.connection.execute(`DELETE FROM ts_test_service_sleeps_by_time
        WHERE bucket = ? AND target_time = ? AND sleep_id = ?`, [testServiceSleepBucket, targetTime, row.sleep_id]);
    }
  }

  private validateTestServiceNow(now: number): void {
    if (!Number.isSafeInteger(now) || now < 0) {
      throw new RangeError('Cassandra TestService wall time must be a non-negative safe integer');
    }
  }

  private async readTestServiceClock(): Promise<CassandraTestServiceClockRow | undefined> {
    const result = await this.host.connection.execute(`SELECT is_enabled, lock_count, logical_time_ms,
        wall_time_at_logical_time_ms, revision FROM ts_test_service_clock WHERE singleton_id = ?`, [testServiceClockId]);
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    const lockCount = Number(row.lock_count);
    if (typeof row.is_enabled !== 'boolean' || !Number.isSafeInteger(lockCount) || lockCount < 0 ||
      lockCount > 2_147_483_647) {
      throw new TypeError('Cassandra TestService clock row has invalid state');
    }
    const logicalTimeMs = cassandraInt64(row.logical_time_ms, 'TestService logical time');
    const wallTimeAtLogicalTimeMs = cassandraInt64(row.wall_time_at_logical_time_ms, 'TestService wall time');
    const revision = cassandraInt64(row.revision, 'TestService clock revision');
    if (logicalTimeMs < 0n || wallTimeAtLogicalTimeMs < 0n || revision < 1n) {
      throw new TypeError('Cassandra TestService clock row has invalid timestamps or revision');
    }
    return { enabled: row.is_enabled, lockCount, logicalTimeMs, wallTimeAtLogicalTimeMs, revision };
  }

  private testServiceCurrentTime(row: CassandraTestServiceClockRow, now: number): number {
    const logicalTime = safeHistoryTaskNumber(row.logicalTimeMs, 'TestService logical time');
    const wallTime = safeHistoryTaskNumber(row.wallTimeAtLogicalTimeMs, 'TestService wall time');
    const currentTime = logicalTime + (row.lockCount > 0 ? Math.max(0, now - wallTime) : 0);
    if (!Number.isSafeInteger(currentTime)) throw new RangeError('Cassandra TestService clock exceeds safe integer time');
    return currentTime;
  }

  private testServiceClockState(row: CassandraTestServiceClockRow, now: number): TestServiceTimeSkippingState {
    return {
      enabled: row.enabled,
      lockCount: row.lockCount,
      currentTime: this.testServiceCurrentTime(row, now),
    };
  }

  private async writeTestServiceClock(
    current: CassandraTestServiceClockRow,
    next: CassandraTestServiceClockRow,
  ): Promise<boolean> {
    const result = await this.host.connection.execute(`UPDATE ts_test_service_clock SET is_enabled = ?, lock_count = ?,
        logical_time_ms = ?, wall_time_at_logical_time_ms = ?, revision = ? WHERE singleton_id = ? IF revision = ?`, [
      next.enabled,
      next.lockCount,
      next.logicalTimeMs,
      next.wallTimeAtLogicalTimeMs,
      next.revision,
      testServiceClockId,
      current.revision,
    ], this.host.connection.conditionalOptions());
    return result.wasApplied();
  }

  private async insertTestServiceSleep(id: string, targetTime: number): Promise<void> {
    await this.host.connection.execute(`INSERT INTO ts_test_service_sleeps_by_time(bucket, target_time, sleep_id)
      VALUES (?, ?, ?)`, [testServiceSleepBucket, BigInt(targetTime), id]);
    const inserted = await this.host.connection.execute(`INSERT INTO ts_test_service_sleeps_by_id(bucket, sleep_id, target_time)
      VALUES (?, ?, ?) IF NOT EXISTS`, [testServiceSleepBucket, id, BigInt(targetTime)], this.host.connection.conditionalOptions());
    if (inserted.wasApplied()) return;
    const existing = await this.host.connection.execute(`SELECT target_time FROM ts_test_service_sleeps_by_id
      WHERE bucket = ? AND sleep_id = ?`, [testServiceSleepBucket, id]);
    const existingTarget = existing.rows[0]?.target_time;
    if (existingTarget !== undefined && cassandraInt64(existingTarget, 'TestService sleep target') === BigInt(targetTime)) {
      return;
    }
    await this.host.connection.execute(`DELETE FROM ts_test_service_sleeps_by_time
      WHERE bucket = ? AND target_time = ? AND sleep_id = ?`, [testServiceSleepBucket, BigInt(targetTime), id]);
    throw new Error(`Cassandra TestService sleep ${id} already exists with a different target`);
  }

  private async clearTestServiceSleeps(): Promise<void> {
    // A partition delete cannot be conditional, so LWT-managed by-ID rows are deleted one by one.
    let pageState: string | undefined;
    do {
      const page = await this.host.connection.execute(`SELECT sleep_id FROM ts_test_service_sleeps_by_id WHERE bucket = ?`,
        [testServiceSleepBucket], { fetchSize: 500, ...(pageState ? { pageState } : {}) });
      for (const row of page.rows) {
        if (typeof row.sleep_id !== 'string') continue;
        await this.host.connection.execute(`DELETE FROM ts_test_service_sleeps_by_id WHERE bucket = ? AND sleep_id = ? IF EXISTS`,
          [testServiceSleepBucket, row.sleep_id], this.host.connection.conditionalOptions());
      }
      pageState = page.pageState || undefined;
    } while (pageState);
    await this.host.connection.execute('DELETE FROM ts_test_service_sleeps_by_time WHERE bucket = ?', [testServiceSleepBucket]);
  }
}
