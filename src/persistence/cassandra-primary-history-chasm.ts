/**
 * CHASM operations that need the History shard: task leasing, renewal, completion and retry,
 * deletion and retention scheduling, transitions and update-with-start.
 *
 * Invariants: every write requires this host to own the execution's History shard
 * (requiredOwnedShardRangeId) and passes the range ID to the CHASM store as the fence; task leasing
 * walks owned shards round-robin (chasmTaskShardCursor).
 */
import type { ChasmTimeSkippingTarget } from './store.js';
import {
  type ChasmTaskRecord,
  HistoryShardOwnershipLostError,
  type ChasmExecutionKey,
  type ChasmTransitionCommit,
  type ChasmUpdateWithStartCommit,
  type ChasmUpdateWithStartCommitResult,
} from '../domain.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

const CHASM_TIME_SKIPPING_SHARD_QUERY_CONCURRENCY = 16;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryChasmHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'chasm' | 'namespaces' | 'localClusterName' | 'shardCoordinator' | 'historyShardCount'
  | 'withNamespaceReadLock' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryChasm {
  private chasmTaskShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryChasmHost) {}

  async getChasmTimeSkippingTarget(
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): Promise<ChasmTimeSkippingTarget> {
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(targetTime) || targetTime < now ||
      !Number.isSafeInteger(leaseNow) || !Number.isSafeInteger(leaseMs) || leaseMs < 1) {
      throw new Error('Cassandra CHASM time-skipping request is invalid');
    }
    if (taskTypeIds.length === 0) return { blocked: false };
    let nextTime: number | undefined;
    for (let firstShard = 1; firstShard <= this.host.historyShardCount; firstShard += CHASM_TIME_SKIPPING_SHARD_QUERY_CONCURRENCY) {
      const shardIds = Array.from({
        length: Math.min(CHASM_TIME_SKIPPING_SHARD_QUERY_CONCURRENCY, this.host.historyShardCount - firstShard + 1),
      }, (_, index) => firstShard + index);
      const results = await Promise.allSettled(shardIds.map(shard => this.host.chasm.getTimeSkippingTarget(
        shard, taskTypeIds, now, targetTime, leaseNow, leaseMs,
      )));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        if (result.value.blocked) return result.value;
        if (result.value.targetTime !== undefined && (nextTime === undefined || result.value.targetTime < nextTime)) {
          nextTime = result.value.targetTime;
        }
      }
    }
    return nextTime === undefined ? { blocked: false } : { blocked: false, targetTime: nextTime };
  }

  async leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    leaseNow = now,
  ): Promise<ChasmTaskRecord | undefined> {
    const shards = await this.host.shardCoordinator.ownedShardIds();
    if (shards.length === 0 || taskTypeIds.length === 0) return undefined;
    const first = this.chasmTaskShardCursor % shards.length;
    this.chasmTaskShardCursor = (first + 1) % shards.length;
    for (let offset = 0; offset < shards.length; offset += 1) {
      const shard = shards[(first + offset) % shards.length]!;
      const rangeId = await this.host.shardCoordinator.ownedShardRangeId(shard);
      if (rangeId === undefined) continue;
      try {
        const task = await this.host.chasm.leaseChasmTask(
          now,
          leaseMs,
          leaseOwner,
          taskTypeIds,
          shard,
          rangeId,
          (namespaceId, operation) => this.host.withNamespaceReadLock(namespaceId, async () => {
            await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
            return operation();
          }),
          leaseNow,
        );
        if (task) return task;
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError) continue;
        throw error;
      }
    }
    return undefined;
  }

  async renewChasmTaskLease(id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number): Promise<boolean> {
    const identity = await this.host.chasm.getChasmTaskIdentity(id);
    if (!identity) return false;
    return this.host.withNamespaceReadLock(identity.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(identity.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(identity.historyShardId);
      return this.host.chasm.renewChasmTaskLease(id, leaseOwner, attempt, now, leaseUntil, rangeId);
    });
  }

  async completeChasmTask(id: string, leaseOwner: string, attempt: number): Promise<boolean> {
    const identity = await this.host.chasm.getChasmTaskIdentity(id);
    if (!identity) return false;
    return this.host.withNamespaceReadLock(identity.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(identity.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(identity.historyShardId);
      return this.host.chasm.completeChasmTask(id, leaseOwner, attempt, rangeId);
    });
  }

  async retryChasmTask(id: string, leaseOwner: string, attempt: number, availableAt: number): Promise<boolean> {
    const identity = await this.host.chasm.getChasmTaskIdentity(id);
    if (!identity) return false;
    return this.host.withNamespaceReadLock(identity.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(identity.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(identity.historyShardId);
      return this.host.chasm.retryChasmTask(id, leaseOwner, attempt, availableAt, rangeId);
    });
  }

  async scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number): Promise<boolean> {
    const execution = await this.host.chasm.getChasmExecution(key);
    if (!execution) return false;
    return this.host.withNamespaceReadLock(key.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(execution.historyShardId);
      return this.host.chasm.scheduleChasmDeletion(key, taskTypeId, now, rangeId);
    });
  }

  async scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): Promise<number> {
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(limit) || limit < 1 ||
      !Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) {
      throw new RangeError('Cassandra CHASM retention request is invalid');
    }
    const batchSize = Math.min(1000, limit);
    const namespaces = (await this.host.namespaces.listNamespaces()).filter(namespace =>
      (namespace.state === 1 || namespace.state === 2) &&
      namespace.replicationConfig.activeClusterName === this.host.localClusterName);
    const shards = await this.host.shardCoordinator.ownedShardIds();
    let scheduled = 0;
    for (const shard of shards) {
      const rangeId = await this.host.shardCoordinator.ownedShardRangeId(shard);
      if (rangeId === undefined) continue;
      for (const namespace of namespaces) {
        if (scheduled >= batchSize) return scheduled;
        const retentionMs = namespace.retentionSeconds * 1000;
        if (!Number.isSafeInteger(retentionMs)) continue;
        const closeTimeBefore = now - retentionMs;
        const candidates = await this.host.chasm.listClosedExecutions(
          shard,
          namespace.id,
          closeTimeBefore,
          batchSize - scheduled,
        );
        for (const execution of candidates) {
          if (scheduled >= batchSize) return scheduled;
          try {
            // A run stays in the retention index until it is deleted: only a deletion written now is new work.
            const outcome = await this.host.withNamespaceReadLock(namespace.id, async () => {
              await this.host.namespaces.assertNamespaceCanProgress(namespace.id);
              return this.host.chasm.scheduleChasmDeletionOutcome({
                namespaceId: execution.namespaceId,
                archetypeId: execution.archetypeId,
                businessId: execution.businessId,
                runId: execution.runId,
              }, taskTypeId, now, rangeId);
            });
            if (outcome === 'scheduled') scheduled += 1;
          } catch (error) {
            if (error instanceof HistoryShardOwnershipLostError) break;
            throw error;
          }
        }
      }
    }
    return scheduled;
  }

  async deleteChasmExecution(taskId: string, leaseOwner: string, attempt: number, taskTypeId: number): Promise<boolean> {
    const identity = await this.host.chasm.getChasmTaskIdentity(taskId);
    if (!identity) return true;
    return this.host.withNamespaceReadLock(identity.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(identity.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(identity.historyShardId);
      return this.host.chasm.deleteChasmExecution(
        taskId,
        leaseOwner,
        attempt,
        taskTypeId,
        rangeId,
        namespaceId => this.host.namespaces.assertNamespaceCanProgress(namespaceId),
      );
    });
  }

  async commitChasmTransition(input: ChasmTransitionCommit): Promise<boolean> {
    return this.host.withNamespaceReadLock(input.record.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(input.record.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(input.record.historyShardId);
      return this.host.chasm.commitChasmTransition(input, rangeId);
    });
  }

  async commitChasmUpdateWithStart(input: ChasmUpdateWithStartCommit): Promise<ChasmUpdateWithStartCommitResult> {
    const record = 'start' in input ? input.start.record : input.update.record;
    return this.host.withNamespaceReadLock(record.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(record.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(record.historyShardId);
      return this.host.chasm.commitChasmUpdateWithStart(input, rangeId);
    });
  }
}
