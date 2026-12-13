/**
 * The workflow update admission index: which updates of a workflow are admitted, kept in step with
 * the update events in its history, and the reconciliation that repairs it.
 *
 * Invariants: admission rows are written before the history commit that admits them and removed
 * after the commit that resolves them (writeWorkflowUpdateAdmissionStatements,
 * deleteWorkflowUpdateAdmissionsAfterCommit), so a crash leaves at most a stale row that
 * reconciliation removes; reconcile never removes rows admitted after its snapshot. Reconcile and
 * the index version reads and writes require ownership of the shard concerned
 * (requiredOwnedShardRangeId).
 */
import { types } from 'cassandra-driver';
import { cassandraInt64, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import {
  type WorkflowUpdateAdmissionCursor,
  type WorkflowUpdateAdmissionPage,
  type WorkflowKey,
  type WorkflowUpdateAdmissionRecord,
  HistoryShardOwnershipLostError,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { workflowUpdateAdmissionChanges } from './workflow-update-admissions.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryUpdateAdmissionsHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'connection' | 'historyShardCount' | 'getWorkflow' | 'namespaces' | 'withWorkflowWriteLock' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryUpdateAdmissions {
  constructor(private readonly host: CassandraPrimaryUpdateAdmissionsHost) {}

  async listWorkflowUpdateAdmissions(
    shardId: number,
    pageSize: number,
    cursor?: WorkflowUpdateAdmissionCursor,
  ): Promise<WorkflowUpdateAdmissionPage> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('Workflow Update admission page size must be between 1 and 1000');
    }
    await this.host.requiredOwnedShardRangeId(shardId);
    const cursorClause = cursor
      ? 'AND (namespace_id, workflow_id, run_id, update_id) > (?, ?, ?, ?)'
      : '';
    const parameters: unknown[] = [shardId];
    if (cursor) parameters.push(
      types.Uuid.fromString(cursor.namespaceId), cursor.workflowId,
      types.Uuid.fromString(cursor.runId), cursor.updateId,
    );
    parameters.push(pageSize + 1);
    const result = await this.host.connection.execute(`SELECT namespace_id, workflow_id, run_id, update_id,
        admitted_event_id, admitted_at FROM ts_workflow_update_admissions_by_shard
      WHERE history_shard_id = ? ${cursorClause} LIMIT ?`, parameters, { fetchSize: pageSize + 1 });
    const rows = result.rows.slice(0, pageSize);
    const records = rows.map(row => {
      const admittedEventId = Number(cassandraInt64(row.admitted_event_id, 'admitted_event_id'));
      const admittedAt = Number(cassandraInt64(row.admitted_at, 'admitted_at'));
      if (!Number.isSafeInteger(admittedEventId) || admittedEventId < 1 ||
        !Number.isSafeInteger(admittedAt) || admittedAt < 0) {
        throw new TypeError('Cassandra Workflow Update admission contains an invalid event ID or time');
      }
      return {
        namespaceId: String(row.namespace_id),
        workflowId: String(row.workflow_id),
        runId: String(row.run_id),
        updateId: String(row.update_id),
        admittedEventId,
        admittedAt,
      };
    });
    const last = records.at(-1);
    return {
      records,
      ...(result.rows.length > pageSize && last ? { nextCursor: {
        namespaceId: last.namespaceId,
        workflowId: last.workflowId,
        runId: last.runId,
        updateId: last.updateId,
      } } : {}),
    };
  }

  async reconcileWorkflowUpdateAdmissions(
    key: WorkflowKey,
    expectedNextEventId: number,
    admissions: WorkflowUpdateAdmissionRecord[],
  ): Promise<boolean> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    for (const admission of admissions) {
      if (admission.namespaceId !== key.namespaceId || admission.workflowId !== key.workflowId ||
        admission.runId !== key.runId || !admission.updateId) {
        throw new TypeError('Workflow Update admission does not match its Workflow execution');
      }
    }
    return this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const workflow = await this.host.getWorkflow(key);
      if (!workflow || workflow.nextEventId !== expectedNextEventId) return false;
      // The admission index cannot join the guarded executions batch (different table), so the
      // reconcile is written non-destructively: upsert every admission pending in the History
      // snapshot and delete only rows admitted before that snapshot (admitted_event_id below
      // expectedNextEventId) that the snapshot no longer reports as pending. Rows admitted after the
      // snapshot, e.g. by a new shard owner racing with this rebuild, are never removed, so a race
      // can leave a stale row (ignored by readers, which re-read History) but never drop a live one.
      // Deleting individual rows instead of the whole run also avoids the same-batch tombstone that
      // would shadow the upserts.
      const pending = new Set(admissions.map(admission => admission.updateId));
      const statements: CassandraStatement[] = admissions.map(admission => this.workflowUpdateAdmissionInsertStatement(admission));
      for (const row of await this.readWorkflowUpdateAdmissionRows(key)) {
        if (!pending.has(row.updateId) && row.admittedEventId < BigInt(expectedNextEventId)) {
          statements.push(this.workflowUpdateAdmissionRowDeleteStatement(key, row.updateId));
        }
      }
      await this.writeWorkflowUpdateAdmissionStatements(statements);
      // Report success only if the shard was still owned once the index write landed.
      return commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, []);
    });
  }

  async getWorkflowUpdateAdmissionIndexVersion(shardId: number): Promise<number> {
    await this.host.requiredOwnedShardRangeId(shardId);
    const result = await this.host.connection.execute(`SELECT version FROM ts_workflow_update_admission_index_versions
      WHERE shard_id = ?`, [shardId]);
    return Number(result.rows[0]?.version ?? 0);
  }

  async setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): Promise<void> {
    if (!Number.isSafeInteger(version) || version < 1 || version > 2_147_483_647) {
      throw new RangeError('Workflow Update index version must be a positive 32-bit integer');
    }
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    const current = await this.getWorkflowUpdateAdmissionIndexVersion(shardId);
    if (current >= version) return;
    // The version row is in its own table, so ownership is asserted with a guard-only conditional
    // write first and the idempotent version write follows. Every reconcile completed before this
    // point, and later appends maintain the index themselves, so the marker is safe even if the
    // shard moves right after the assertion.
    const owned = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, []);
    if (!owned) throw new HistoryShardOwnershipLostError(shardId);
    await this.host.connection.execute(`INSERT INTO ts_workflow_update_admission_index_versions(shard_id, version)
      VALUES (?, ?)`, [shardId, version]);
  }

  workflowUpdateAdmissionInsertStatement(admission: WorkflowUpdateAdmissionRecord): CassandraStatement {
    const shardId = workflowHistoryShardId(admission.namespaceId, admission.workflowId, this.host.historyShardCount);
    return {
      query: `INSERT INTO ts_workflow_update_admissions_by_shard(
        history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        shardId,
        types.Uuid.fromString(admission.namespaceId),
        admission.workflowId,
        types.Uuid.fromString(admission.runId),
        admission.updateId,
        cassandraInt64(admission.admittedEventId, 'admitted_event_id'),
        cassandraInt64(admission.admittedAt, 'admitted_at'),
      ],
    };
  }

  private workflowUpdateAdmissionDeleteStatement(key: WorkflowKey): CassandraStatement {
    return {
      query: `DELETE FROM ts_workflow_update_admissions_by_shard
        WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`,
      parameters: [
        workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
        types.Uuid.fromString(key.namespaceId),
        key.workflowId,
        types.Uuid.fromString(key.runId),
      ],
    };
  }

  private workflowUpdateAdmissionRowDeleteStatement(key: WorkflowKey, updateId: string): CassandraStatement {
    return {
      query: `DELETE FROM ts_workflow_update_admissions_by_shard WHERE history_shard_id = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND update_id = ?`,
      parameters: [
        workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
        types.Uuid.fromString(key.namespaceId),
        key.workflowId,
        types.Uuid.fromString(key.runId),
        updateId,
      ],
    };
  }

  /**
   * Splits the admission-index mutations implied by appended History events around the guarded
   * shard commit. `ts_workflow_update_admissions_by_shard` is a different table from `executions`,
   * so it can never join the conditional (`IF range_id = ?`) shard batch: Cassandra rejects
   * conditional batches that span tables or partitions.
   *
   * Ordering and crash safety: History is the source of truth and every index reader
   * (Workflow Update recovery) re-reads History for each indexed update, so a stale index row is
   * harmless while a missing row would lose an admitted update across a shard move. Therefore
   * - upserts (newly admitted updates) are written idempotently BEFORE the guarded commit: if the
   *   commit then fails or the process crashes, the row merely points at an update that History does
   *   not contain and is ignored by readers;
   * - deletes (updates that completed, or the whole run when it closed) are written AFTER the
   *   guarded commit succeeds: a crash in between leaves a stale row, never a missing one.
   * Retrying an append re-issues the same idempotent upserts, and post-commit deletes are only
   * issued once the History they describe is durable, so retries converge.
   */
  workflowUpdateAdmissionPlan(key: WorkflowKey, events: readonly Uint8Array[]): {
    beforeCommit: CassandraStatement[];
    /** Groups written one after another, so a run-wide delete never shares a timestamp with upserts. */
    afterCommit: CassandraStatement[][];
  } {
    const changes = workflowUpdateAdmissionChanges(key, events);
    const upserts: CassandraStatement[] = [];
    const deletes: CassandraStatement[] = changes.clearWorkflow ? [this.workflowUpdateAdmissionDeleteStatement(key)] : [];
    for (const mutation of changes.mutations) {
      if (mutation.kind === 'upsert') upserts.push(this.workflowUpdateAdmissionInsertStatement(mutation.record));
      else deletes.push(this.workflowUpdateAdmissionRowDeleteStatement(key, mutation.updateId));
    }
    // A run-wide delete would shadow upserts written earlier (or in the same batch, which shares
    // one timestamp), so when the run closes the range delete is written first and any upserts
    // follow in a separate, later request.
    return changes.clearWorkflow
      ? { beforeCommit: [], afterCommit: [deletes, upserts] }
      : { beforeCommit: upserts, afterCommit: [deletes] };
  }

  /**
   * Writes admission-index statements for one Workflow run. All rows of a run share the
   * `history_shard_id` partition, so a multi-statement write is a single-partition logged batch.
   * A range delete and a write in the same batch share a timestamp and the tombstone would win,
   * so callers must never combine a run-wide delete with upserts in one call.
   */
  async writeWorkflowUpdateAdmissionStatements(statements: readonly CassandraStatement[]): Promise<void> {
    if (statements.length === 0) return;
    if (statements.length === 1) {
      await this.host.connection.execute(statements[0]!.query, statements[0]!.parameters ?? []);
      return;
    }
    await this.host.connection.batch(statements);
  }

  /** Removes a deleted run's admission rows after its guarded deletion committed (stale rows are tolerated). */
  async deleteWorkflowUpdateAdmissionsAfterCommit(key: WorkflowKey): Promise<void> {
    await this.writeWorkflowUpdateAdmissionStatements([this.workflowUpdateAdmissionDeleteStatement(key)]);
  }

  private async readWorkflowUpdateAdmissionRows(
    key: WorkflowKey,
  ): Promise<Array<{ updateId: string; admittedEventId: bigint }>> {
    const rows: Array<{ updateId: string; admittedEventId: bigint }> = [];
    let pageState: string | undefined;
    do {
      const page = await this.host.connection.execute(`SELECT update_id, admitted_event_id
        FROM ts_workflow_update_admissions_by_shard
        WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`, [
        workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
        types.Uuid.fromString(key.namespaceId),
        key.workflowId,
        types.Uuid.fromString(key.runId),
      ], { fetchSize: 500, ...(pageState ? { pageState } : {}) });
      for (const row of page.rows) {
        if (typeof row.update_id !== 'string') continue;
        rows.push({ updateId: row.update_id, admittedEventId: cassandraInt64(row.admitted_event_id, 'admitted_event_id') });
      }
      pageState = page.pageState ?? undefined;
    } while (pageState);
    return rows;
  }
}
