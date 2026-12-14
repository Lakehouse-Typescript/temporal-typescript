/**
 * History shard leases for this process and the triggers that fence writes with them.
 *
 * Invariants:
 * - refreshHistoryShardLeases renews leases this process holds and claims expired ones in one
 *   IMMEDIATE transaction, then rebuilds historyShardLeases (shard ID to range ID).
 * - isHistoryShardOwner caches a positive answer until historyShardOwnerVerifiedUntil: no later
 *   than the earliest lease expiry seen and at most one second ahead. The cache is cleared whenever
 *   the lease map changes (refresh, refresh failure, release).
 * - history_shard_lease_valid (historyShardLeaseIsValid) accepts a shard row only if this process
 *   owns it, the lease is unexpired, and the range ID matches the one recorded at the last refresh
 *   (when one is recorded). createHistoryShardFencingTriggers adds BEFORE INSERT, UPDATE and DELETE
 *   triggers on every table with namespace_id, workflow_id and run_id that abort unless the row's
 *   shard passes that check, so writes stay fenced even if a caller skips the assert*Ownership
 *   checks.
 */
import { HistoryShardOwnershipLostError } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { HistoryShardLeaseRefreshLogger } from './history-shard-lease-logging.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteHistoryShardLeasesHost = Pick<SQLiteEventStoreHost,
  'db' | 'historyShardCount' | 'historyShardOwnerId' | 'archivedWorkflowBackfillComplete'
  | 'historyShardLeaseMs' | 'debugHistoryShardLeases' | 'statement' | 'runArchivedWorkflowBackfill'
>;

export class SQLiteHistoryShardLeases {
  readonly historyShardLeases = new Map<number, number>();
  private readonly refreshLogger = new HistoryShardLeaseRefreshLogger('history-shards');
  /**
   * Time until which `isHistoryShardOwner` may answer true without querying: every lease was verified as ours and
   * valid until at least then. No other host can claim a shard before its lease expires, and writes are fenced by
   * triggers regardless, so the answer cannot become wrong earlier. Cleared whenever the lease map changes.
   */
  private historyShardOwnerVerifiedUntil = 0;

  constructor(private readonly host: SQLiteHistoryShardLeasesHost) {}

  /** Expires this process's shard leases so a successor process can claim them without waiting. */
  releaseHistoryShardLeases(): void {
    try {
      this.host.statement('UPDATE history_shards SET lease_until = 0 WHERE owner_id = ?').run(this.host.historyShardOwnerId);
    } catch (error) {
      console.error(`[history-shards] lease release failed for host=${this.host.historyShardOwnerId}`, error);
    }
    this.historyShardLeases.clear();
    this.historyShardOwnerVerifiedUntil = 0;
  }

  isHistoryShardOwner(): boolean {
    if (this.historyShardLeases.size !== this.host.historyShardCount) return false;
    const now = Date.now();
    if (now < this.historyShardOwnerVerifiedUntil) return true;
    const row = this.host.statement(`SELECT COUNT(*) AS count, MIN(lease_until) AS earliest FROM history_shards
      WHERE history_shard_lease_valid(shard_id, range_id, owner_id, lease_until) = 1`)
      .get() as { count: number; earliest: number | null };
    if (row.count !== this.host.historyShardCount) {
      this.historyShardOwnerVerifiedUntil = 0;
      return false;
    }
    this.historyShardOwnerVerifiedUntil = Math.min(Number(row.earliest ?? 0), now + 1_000);
    return true;
  }

  isHistoryClusterLeader(): boolean {
    return this.isHistoryShardOwner();
  }

  hasOwnedHistoryShards(): boolean {
    return this.isHistoryShardOwner();
  }

  ownsHistoryShard(shardId: number): boolean {
    // isHistoryShardOwner verifies that every shard's lease, this one included, is ours and unexpired.
    return Number.isSafeInteger(shardId) && shardId >= 1 && shardId <= this.host.historyShardCount &&
      this.isHistoryShardOwner();
  }

  listOwnedHistoryShardIds(): number[] {
    return this.isHistoryShardOwner()
      ? Array.from({ length: this.host.historyShardCount }, (_, index) => index + 1)
      : [];
  }

  getHistoryShardOwnerAddress(_shardId: number): string | undefined {
    return undefined;
  }

  refreshHistoryShardLeases(): void {
    const now = Date.now();
    const leaseUntil = now + this.host.historyShardLeaseMs;
    const previouslyOwned = new Set(this.historyShardLeases.keys());
    this.historyShardOwnerVerifiedUntil = 0;
    const refresh = this.host.db.transaction(() => {
      const select = this.host.statement(`SELECT range_id, owner_id, lease_until FROM history_shards
        WHERE shard_id = ?`);
      const insert = this.host.statement(`INSERT OR IGNORE INTO history_shards(shard_id, range_id, owner_id, lease_until)
        VALUES (?, 1, ?, ?)`);
      const renew = this.host.statement(`UPDATE history_shards SET lease_until = ?
        WHERE shard_id = ? AND owner_id = ? AND range_id = ?`);
      const claim = this.host.statement(`UPDATE history_shards SET range_id = range_id + 1, owner_id = ?, lease_until = ?
        WHERE shard_id = ? AND owner_id = ? AND range_id = ? AND lease_until <= ?`);
      for (let shardId = 1; shardId <= this.host.historyShardCount; shardId++) {
        let row = select.get(shardId) as { range_id: number; owner_id: string; lease_until: number } | undefined;
        if (!row) {
          insert.run(shardId, this.host.historyShardOwnerId, leaseUntil);
          row = select.get(shardId) as { range_id: number; owner_id: string; lease_until: number } | undefined;
        } else if (row.owner_id === this.host.historyShardOwnerId) {
          const result = renew.run(leaseUntil, shardId, this.host.historyShardOwnerId, row.range_id);
          if (result.changes === 1) row = { ...row, lease_until: leaseUntil };
          else row = undefined;
        } else if (row.lease_until <= now) {
          const result = claim.run(this.host.historyShardOwnerId, leaseUntil, shardId, row.owner_id, row.range_id, now);
          if (result.changes === 1) row = { range_id: row.range_id + 1, owner_id: this.host.historyShardOwnerId, lease_until: leaseUntil };
          else row = select.get(shardId) as { range_id: number; owner_id: string; lease_until: number } | undefined;
        }
        if (row?.owner_id === this.host.historyShardOwnerId && row.lease_until > now) {
          this.historyShardLeases.set(shardId, row.range_id);
        } else {
          this.historyShardLeases.delete(shardId);
        }
      }
    });
    try {
      refresh.immediate();
      // A nested backfill can be rolled back with its outer async transaction.
      if (!this.host.db.inTransaction && !this.host.archivedWorkflowBackfillComplete &&
        this.historyShardLeases.size === this.host.historyShardCount) {
        this.host.runArchivedWorkflowBackfill();
      }
      this.refreshLogger.recovered(this.host.historyShardOwnerId);
      if (this.host.debugHistoryShardLeases) {
        const acquired = [...this.historyShardLeases.keys()].filter(shardId => !previouslyOwned.has(shardId));
        const released = [...previouslyOwned].filter(shardId => !this.historyShardLeases.has(shardId));
        if (acquired.length || released.length) {
          console.info(`[history-shards] host=${this.host.historyShardOwnerId} acquired=${acquired.join(',')} released=${released.join(',')}`);
        }
      }
    } catch (error) {
      this.historyShardLeases.clear();
      this.historyShardOwnerVerifiedUntil = 0;
      this.refreshLogger.failure(this.host.historyShardOwnerId, error);
    }
  }

  historyShardLeaseIsValid(shardId: number, rangeId: number, ownerId: string, leaseUntil: number): boolean {
    const expectedRangeId = this.historyShardLeases.get(shardId);
    return ownerId === this.host.historyShardOwnerId && leaseUntil > Date.now() &&
      (expectedRangeId === undefined || expectedRangeId === rangeId);
  }

  assertHistoryShardOwnership(shardId: number): void {
    const row = this.host.statement(`SELECT range_id, owner_id, lease_until FROM history_shards WHERE shard_id = ?`)
      .get(shardId) as { range_id: number; owner_id: string; lease_until: number } | undefined;
    if (!row || !this.historyShardLeaseIsValid(shardId, row.range_id, row.owner_id, row.lease_until)) {
      throw new HistoryShardOwnershipLostError(shardId, row?.owner_id);
    }
  }

  assertWorkflowShardOwnership(namespaceId: string, workflowId: string): void {
    this.assertHistoryShardOwnership(workflowHistoryShardId(namespaceId, workflowId, this.host.historyShardCount));
  }

  createHistoryShardFencingTriggers(): void {
    const tables = this.host.db.prepare(`SELECT name FROM sqlite_master WHERE type = 'table'
      AND name NOT LIKE 'sqlite_%'`).all() as Array<{ name: string }>;
    for (const { name } of tables) {
      const quotedName = `"${name.replaceAll('"', '""')}"`;
      const columns = this.host.db.prepare(`PRAGMA table_info(${quotedName})`).all() as Array<{ name: string }>;
      const names = new Set(columns.map(column => column.name));
      if (!['namespace_id', 'workflow_id', 'run_id'].every(column => names.has(column))) continue;
      const shardExpression = (rowAlias: 'NEW' | 'OLD'): string => names.has('history_shard_id')
        ? `${rowAlias}.history_shard_id`
        : `COALESCE(
            (SELECT history_shard_id FROM workflow_executions WHERE namespace_id = ${rowAlias}.namespace_id
              AND workflow_id = ${rowAlias}.workflow_id AND run_id = ${rowAlias}.run_id),
            (SELECT history_shard_id FROM archived_workflow_executions WHERE namespace_id = ${rowAlias}.namespace_id
              AND workflow_id = ${rowAlias}.workflow_id AND run_id = ${rowAlias}.run_id)
          )`;
      const owns = (expression: string): string => `(${expression}) IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM history_shards
        WHERE shard_id = (${expression})
          AND history_shard_lease_valid(shard_id, range_id, owner_id, lease_until) = 1
      )`;
      const insertName = `history_fence_${name}_insert`.replaceAll(/[^a-zA-Z0-9_]/g, '_');
      const updateName = `history_fence_${name}_update`.replaceAll(/[^a-zA-Z0-9_]/g, '_');
      const deleteName = `history_fence_${name}_delete`.replaceAll(/[^a-zA-Z0-9_]/g, '_');
      this.host.db.exec(`CREATE TRIGGER IF NOT EXISTS "${insertName}" BEFORE INSERT ON ${quotedName}
        WHEN ${owns(shardExpression('NEW'))}
        BEGIN SELECT RAISE(ABORT, 'History shard ownership lost'); END`);
      this.host.db.exec(`CREATE TRIGGER IF NOT EXISTS "${updateName}" BEFORE UPDATE ON ${quotedName}
        WHEN ${owns(shardExpression('OLD'))} OR ${owns(shardExpression('NEW'))}
        BEGIN SELECT RAISE(ABORT, 'History shard ownership lost'); END`);
      this.host.db.exec(`CREATE TRIGGER IF NOT EXISTS "${deleteName}" BEFORE DELETE ON ${quotedName}
        WHEN ${owns(shardExpression('OLD'))}
        BEGIN SELECT RAISE(ABORT, 'History shard ownership lost'); END`);
    }
  }
}
