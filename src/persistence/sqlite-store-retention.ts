/**
 * Retention and deletion sweeps: deleting the data of namespaces whose deletion is due, deleting
 * workflows past their retention period, and scheduling CHASM executions for retention deletion.
 *
 * Invariants: every sweep returns immediately unless this process owns all History shards
 * (isHistoryShardOwner). Deletions run in a transaction, where the shard fence triggers reject rows
 * of shards this process no longer holds; CHASM retention scheduling also asserts each candidate's
 * shard lease.
 */
import { randomUUID } from 'node:crypto';
import type { WorkflowKey } from '../domain.js';
import type { WorkflowRetentionResult } from './store.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteRetentionStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'isHistoryShardOwner' | 'assertHistoryShardOwnership'
  | 'queueWorkflowVisibilityProjectionInsideTransaction'
  | 'queueWorkflowVisibilityProjectionBatchInsideTransaction' | 'insertChasmTaskInsideTransaction'
  | 'queueWorkflowExpirationReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteRetentionStore {
  constructor(private readonly host: SQLiteRetentionStoreHost) {}

  processDueNamespaceDeletions(now: number, limit: number): number {
    if (!this.host.isHistoryShardOwner()) return 0;
    return this.host.db.transaction(() => {
      const pending = this.host.db.prepare(`SELECT namespace_lifecycle.namespace_id, namespace_lifecycle.delete_delay_ms
        FROM namespace_lifecycle JOIN namespaces ON namespaces.id = namespace_lifecycle.namespace_id
        WHERE namespaces.state = 3 AND namespace_lifecycle.resources_deleted = 0
          AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = namespaces.id)
        ORDER BY namespace_lifecycle.namespace_id LIMIT ?`).all(limit) as Array<{ namespace_id: string; delete_delay_ms: number }>;
      const deleteExecutionBatch = this.host.db.prepare(`DELETE FROM workflow_executions WHERE rowid IN (
        SELECT rowid FROM workflow_executions WHERE namespace_id = ? ORDER BY workflow_id, run_id LIMIT 500
      )`);
      const hasExecutions = this.host.db.prepare('SELECT 1 FROM workflow_executions WHERE namespace_id = ? LIMIT 1');
      const deleteArchivedExecutionBatch = this.host.db.prepare(`DELETE FROM archived_workflow_executions WHERE rowid IN (
        SELECT rowid FROM archived_workflow_executions WHERE namespace_id = ? LIMIT 500
      )`);
      const hasArchivedExecutions = this.host.db.prepare('SELECT 1 FROM archived_workflow_executions WHERE namespace_id = ? LIMIT 1');
      const completeResources = this.host.db.prepare('UPDATE namespace_lifecycle SET resources_deleted = 1, delete_after = ? WHERE namespace_id = ?');
      let processed = 0;
      for (const row of pending) {
        this.host.queueWorkflowVisibilityProjectionBatchInsideTransaction(row.namespace_id, 500, now);
        deleteExecutionBatch.run(row.namespace_id);
        deleteArchivedExecutionBatch.run(row.namespace_id);
        if (hasExecutions.get(row.namespace_id) || hasArchivedExecutions.get(row.namespace_id)) {
          processed++;
          continue;
        }
        this.deleteNamespaceResources(row.namespace_id);
        const deleteAfter = Math.max(now, Date.now()) + row.delete_delay_ms;
        completeResources.run(deleteAfter, row.namespace_id);
        processed++;
      }
      return processed;
    })();
  }

  listDueNamespaceMatchingCleanups(now: number, limit: number): string[] {
    if (!this.host.isHistoryShardOwner()) return [];
    const rows = this.host.db.prepare(`SELECT namespace_lifecycle.namespace_id FROM namespace_lifecycle
      JOIN namespaces ON namespaces.id = namespace_lifecycle.namespace_id
      WHERE namespaces.state = 3 AND namespace_lifecycle.resources_deleted = 1
        AND namespace_lifecycle.delete_after IS NOT NULL AND namespace_lifecycle.delete_after <= ?
        AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = namespaces.id)
      ORDER BY namespace_lifecycle.delete_after, namespace_lifecycle.namespace_id LIMIT ?`)
      .all(now, limit) as Array<{ namespace_id: string }>;
    return rows.map(row => row.namespace_id);
  }

  finalizeNamespaceDeletion(namespaceId: string, now: number): boolean {
    if (!this.host.isHistoryShardOwner()) return false;
    return this.host.db.transaction(() => this.host.db.prepare(`DELETE FROM namespaces
      WHERE id = ? AND state = 3
        AND EXISTS (SELECT 1 FROM namespace_lifecycle AS lifecycle
          WHERE lifecycle.namespace_id = namespaces.id AND lifecycle.resources_deleted = 1
            AND lifecycle.delete_after IS NOT NULL AND lifecycle.delete_after <= ?)
        AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = namespaces.id)`)
      .run(namespaceId, now).changes === 1).immediate();
  }

  listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): WorkflowKey[] {
    if (!this.host.isHistoryShardOwner()) return [];
    const batchSize = Math.max(1, Math.min(1000, Math.floor(limit) || 1));
    const rows = this.host.db.prepare(`
      SELECT namespace_id, workflow_id, run_id FROM (
        SELECT executions.namespace_id, executions.workflow_id, executions.run_id, executions.close_time
        FROM workflow_executions AS executions
        JOIN namespaces ON namespaces.id = executions.namespace_id
        WHERE executions.status NOT IN ('running', 'paused') AND executions.close_time IS NOT NULL
          AND executions.close_time + namespaces.retention_seconds * 1000 <= ?
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?
          AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = executions.namespace_id
            AND replication_outbox.workflow_id = executions.workflow_id AND replication_outbox.run_id = executions.run_id)
          AND NOT EXISTS (SELECT 1 FROM callback_deliveries WHERE callback_deliveries.namespace_id = executions.namespace_id
            AND callback_deliveries.workflow_id = executions.workflow_id AND callback_deliveries.run_id = executions.run_id
            AND callback_deliveries.state NOT IN ('failed', 'succeeded'))
        UNION ALL
        SELECT archived.namespace_id, archived.workflow_id, archived.run_id, archived.close_time
        FROM archived_workflow_executions AS archived
        JOIN namespaces ON namespaces.id = archived.namespace_id
        LEFT JOIN workflow_executions AS executions ON executions.namespace_id = archived.namespace_id
          AND executions.workflow_id = archived.workflow_id AND executions.run_id = archived.run_id
        WHERE executions.run_id IS NULL AND archived.close_time IS NOT NULL
          AND archived.close_time + namespaces.retention_seconds * 1000 <= ?
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?
          AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = archived.namespace_id
            AND replication_outbox.workflow_id = archived.workflow_id AND replication_outbox.run_id = archived.run_id)
          AND NOT EXISTS (SELECT 1 FROM callback_deliveries WHERE callback_deliveries.namespace_id = archived.namespace_id
            AND callback_deliveries.workflow_id = archived.workflow_id AND callback_deliveries.run_id = archived.run_id
            AND callback_deliveries.state NOT IN ('failed', 'succeeded'))
      )
      ${afterKey ? `WHERE namespace_id > ? OR (namespace_id = ? AND workflow_id > ?)
        OR (namespace_id = ? AND workflow_id = ? AND run_id > ?)` : ''}
      ORDER BY namespace_id, workflow_id, run_id LIMIT ?
    `).all(
      now, this.host.localClusterName, now, this.host.localClusterName,
      ...(afterKey ? [afterKey.namespaceId, afterKey.namespaceId, afterKey.workflowId,
        afterKey.namespaceId, afterKey.workflowId, afterKey.runId] : []),
      batchSize,
    ) as Array<{
      namespace_id: string;
      workflow_id: string;
      run_id: string;
    }>;
    return rows.map(row => ({ namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id }));
  }

  processDueWorkflowRetention(now: number, limit: number, eligibleKeys?: WorkflowKey[]): WorkflowRetentionResult {
    if (!this.host.isHistoryShardOwner()) return { deletedExecutionCount: 0, expiredQueryIds: [] };
    return this.host.db.transaction(() => {
      const batchSize = Math.max(1, Math.min(1000, Math.floor(limit) || 1));
      const keyPredicate = (table: string): string => eligibleKeys === undefined ? '' : eligibleKeys.length === 0
        ? 'AND 0'
        : `AND (${eligibleKeys.map(() =>
          `(${table}.namespace_id = ? AND ${table}.workflow_id = ? AND ${table}.run_id = ?)`,
        ).join(' OR ')})`;
      const eligible = eligibleKeys === undefined
        ? undefined
        : new Set(eligibleKeys.map(key => `${key.namespaceId}\u0000${key.workflowId}\u0000${key.runId}`));
      const expiredCandidates = this.host.db.prepare(`
        SELECT namespace_id, workflow_id, run_id FROM (
          SELECT executions.namespace_id, executions.workflow_id, executions.run_id, executions.close_time
          FROM workflow_executions AS executions
          JOIN namespaces ON namespaces.id = executions.namespace_id
          WHERE executions.status NOT IN ('running', 'paused')
            AND executions.close_time IS NOT NULL
            AND executions.close_time + namespaces.retention_seconds * 1000 <= ?
            AND namespaces.state IN (1, 2)
            AND namespaces.active_cluster_name = ?
            AND NOT EXISTS (
              SELECT 1 FROM replication_outbox
              WHERE replication_outbox.namespace_id = executions.namespace_id
                AND replication_outbox.workflow_id = executions.workflow_id
                AND replication_outbox.run_id = executions.run_id
            )
            AND NOT EXISTS (
              SELECT 1 FROM callback_deliveries
              WHERE callback_deliveries.namespace_id = executions.namespace_id
                AND callback_deliveries.workflow_id = executions.workflow_id
                AND callback_deliveries.run_id = executions.run_id
                AND callback_deliveries.state NOT IN ('failed', 'succeeded')
            )
            ${keyPredicate('executions')}
          UNION ALL
          SELECT archived.namespace_id, archived.workflow_id, archived.run_id, archived.close_time
          FROM archived_workflow_executions AS archived
          JOIN namespaces ON namespaces.id = archived.namespace_id
          LEFT JOIN workflow_executions AS executions
            ON executions.namespace_id = archived.namespace_id
            AND executions.workflow_id = archived.workflow_id
            AND executions.run_id = archived.run_id
          WHERE executions.run_id IS NULL
            AND archived.close_time IS NOT NULL
            AND archived.close_time + namespaces.retention_seconds * 1000 <= ?
            AND namespaces.state IN (1, 2)
            AND namespaces.active_cluster_name = ?
            AND NOT EXISTS (
              SELECT 1 FROM replication_outbox
              WHERE replication_outbox.namespace_id = archived.namespace_id
                AND replication_outbox.workflow_id = archived.workflow_id
                AND replication_outbox.run_id = archived.run_id
            )
            AND NOT EXISTS (
              SELECT 1 FROM callback_deliveries
              WHERE callback_deliveries.namespace_id = archived.namespace_id
                AND callback_deliveries.workflow_id = archived.workflow_id
                AND callback_deliveries.run_id = archived.run_id
                AND callback_deliveries.state NOT IN ('failed', 'succeeded')
            )
            ${keyPredicate('archived')}
        ) ORDER BY close_time, namespace_id, workflow_id, run_id${eligibleKeys === undefined ? ' LIMIT ?' : ''}
      `).all(
        now, this.host.localClusterName, ...(eligibleKeys ?? []).flatMap(key => [key.namespaceId, key.workflowId, key.runId]),
        now, this.host.localClusterName, ...(eligibleKeys ?? []).flatMap(key => [key.namespaceId, key.workflowId, key.runId]),
        ...(eligibleKeys === undefined ? [batchSize] : []),
      ) as Array<{
        namespace_id: string;
        workflow_id: string;
        run_id: string;
      }>;
      const expired = eligible === undefined ? expiredCandidates : expiredCandidates.filter(execution =>
        eligible.has(`${execution.namespace_id}\u0000${execution.workflow_id}\u0000${execution.run_id}`));
      const expiredQueryIds: string[] = [];
      const pendingQueriesForExecution = this.host.db.prepare(`SELECT query_id FROM workflow_queries
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'pending'`);
      for (const execution of expired) {
        const key = {
          namespaceId: execution.namespace_id,
          workflowId: execution.workflow_id,
          runId: execution.run_id,
        };
        const pendingQueries = pendingQueriesForExecution.all(key.namespaceId, key.workflowId, key.runId) as Array<{ query_id: string }>;
        expiredQueryIds.push(...pendingQueries.map(query => query.query_id));
        this.host.queueWorkflowVisibilityProjectionInsideTransaction(key);
        this.host.db.prepare(`DELETE FROM workflow_executions
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId);
        this.host.db.prepare(`DELETE FROM archived_workflow_executions
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId);
        this.host.queueWorkflowExpirationReplicationInsideTransaction(key);
      }
      return { deletedExecutionCount: expired.length, expiredQueryIds };
    })();
  }

  scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): number {
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(limit) || limit < 1 ||
      !Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) {
      throw new Error('CHASM retention request is invalid');
    }
    if (!this.host.isHistoryShardOwner()) return 0;
    const batchSize = Math.max(1, Math.min(1000, Math.floor(limit)));
    return this.host.db.transaction(() => {
      const candidates = this.host.db.prepare(`SELECT executions.namespace_id, executions.archetype_id,
          executions.business_id, executions.run_id, executions.history_shard_id, executions.transition_count
        FROM chasm_executions AS executions
        JOIN namespaces ON namespaces.id = executions.namespace_id
        JOIN history_shards AS shard ON shard.shard_id = executions.history_shard_id
          AND history_shard_lease_valid(shard.shard_id, shard.range_id, shard.owner_id, shard.lease_until) = 1
        WHERE executions.state IN ('completed', 'failed') AND executions.close_time IS NOT NULL
          AND executions.close_time + namespaces.retention_seconds * 1000 <= ?
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?
          AND NOT EXISTS (SELECT 1 FROM replication_outbox
            WHERE replication_outbox.namespace_id = executions.namespace_id)
          AND NOT EXISTS (SELECT 1 FROM chasm_tasks AS deletion
            WHERE deletion.namespace_id = executions.namespace_id
              AND deletion.archetype_id = executions.archetype_id
              AND deletion.business_id = executions.business_id
              AND deletion.run_id = executions.run_id
              AND deletion.task_type_id = ? AND deletion.kind = 'system'
              AND deletion.state IN ('queued', 'leased'))
        ORDER BY executions.close_time, executions.namespace_id, executions.business_id,
          executions.archetype_id, executions.run_id LIMIT ?`)
        .all(now, this.host.localClusterName, taskTypeId, batchSize) as Array<{
          namespace_id: string;
          archetype_id: number;
          business_id: string;
          run_id: string;
          history_shard_id: number;
          transition_count: number;
        }>;
      let scheduled = 0;
      for (const candidate of candidates) {
        this.host.assertHistoryShardOwnership(candidate.history_shard_id);
        this.host.assertNamespaceCanProgress(candidate.namespace_id, candidate.business_id);
        const offset = this.host.db.prepare(`SELECT COALESCE(MAX(transition_offset) + 1, 0) AS next_offset
          FROM chasm_tasks WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?
            AND transition_count = ?`)
          .get(candidate.namespace_id, candidate.archetype_id, candidate.business_id,
            candidate.run_id, candidate.transition_count) as { next_offset: number };
        this.host.insertChasmTaskInsideTransaction({
          id: randomUUID(),
          namespaceId: candidate.namespace_id,
          archetypeId: candidate.archetype_id,
          businessId: candidate.business_id,
          runId: candidate.run_id,
          path: [],
          taskTypeId,
          kind: 'system',
          destination: 'chasm.delete-execution',
          scheduledTime: now,
          availableAt: now,
          transitionCount: candidate.transition_count,
          transitionOffset: offset.next_offset,
          state: 'queued',
          attempt: 0,
          data: new TextEncoder().encode('{}'),
          dataEncoding: 'json/plain',
        });
        scheduled++;
      }
      return scheduled;
    }).immediate();
  }

  private deleteNamespaceResources(namespaceId: string): void {
    this.host.db.prepare('DELETE FROM workflow_executions WHERE namespace_id = ?').run(namespaceId);
    this.host.db.prepare('DELETE FROM archived_workflow_executions WHERE namespace_id = ?').run(namespaceId);
    for (const table of [
      'schedules', 'batch_operations', 'worker_deployments', 'worker_heartbeats', 'worker_heartbeat_groups', 'workflow_rules',
      'task_queue_pollers', 'task_queue_metric_events',
      'custom_search_attributes', 'chasm_executions', 'task_queue_configs', 'task_queue_rate_limit_buckets',
      'task_queue_fairness_state', 'worker_configs', 'worker_build_id_compatibility',
      'worker_versioning_rules', 'worker_build_id_pollers',
    ]) {
      this.host.db.prepare(`DELETE FROM ${table} WHERE namespace_id = ?`).run(namespaceId);
    }
  }
}
