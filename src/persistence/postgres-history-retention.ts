/**
 * Retention and deletion sweeps: deleting the data of namespaces whose deletion is due, finding and
 * removing workflows past their retention period, and scheduling CHASM executions for retention
 * deletion.
 *
 * Invariants:
 * - Every sweep returns immediately unless this host is the History cluster leader
 *   (isHistoryClusterLeader).
 * - Deletion sweeps lock namespaces before lifecycle rows, matching finalization and avoiding lock-order deadlocks.
 * - Candidates are claimed with FOR UPDATE SKIP LOCKED so concurrent sweeps take disjoint rows.
 * - Expired workflows are deleted inside withActiveShardLeasesTransaction for their History shards;
 *   CHASM retention tasks are created in an owned-shard transaction for the execution's shard.
 */
import { randomUUID } from 'node:crypto';
import {
  NamespaceReplicationPendingError,
  NamespaceProgressStoppedError,
  type WorkflowKey,
  HistoryShardOwnershipLostError,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { compareStringsOrdinal } from '../string-order.js';
import { withPostgresTransaction } from './postgres.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresRetentionStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'workflowVisibilityOutboxEnabled' | 'coordinator' | 'pool'
  | 'isHistoryClusterLeader' | 'hasOwnedHistoryShards' | 'insertChasmTaskInsideTransaction'
  | 'queueWorkflowVisibilityProjectionInsideTransaction'
  | 'queueWorkflowExpirationReplicationInsideTransaction' | 'queueCassandraHistoryDeletionOutbox'
  | 'assertNamespaceCanProgress' | 'assertStarted'
>;

export class PostgresRetentionStore {
  constructor(private readonly host: PostgresRetentionStoreHost) {}

  async processDueNamespaceDeletions(now: number, limit: number): Promise<number> {
    this.host.assertStarted();
    if (!await this.host.isHistoryClusterLeader()) return 0;
    return withPostgresTransaction(this.host.pool, async client => {
      const pending = await client.query<{ namespace_id: string }>(`SELECT namespaces.id AS namespace_id
        FROM namespaces
        JOIN namespace_lifecycle AS lifecycle ON lifecycle.namespace_id = namespaces.id
        WHERE namespaces.state = 3 AND lifecycle.resources_deleted = false
          AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = namespaces.id)
        ORDER BY lifecycle.namespace_id LIMIT $1 FOR UPDATE OF namespaces SKIP LOCKED`, [limit]);
      let processed = 0;
      for (const { namespace_id: namespaceId } of pending.rows) {
        const lifecycle = await client.query<{ delete_delay_ms: string | number }>(`SELECT delete_delay_ms
          FROM namespace_lifecycle WHERE namespace_id = $1 AND resources_deleted = false FOR UPDATE`, [namespaceId]);
        if (!lifecycle.rowCount) continue;
        const live = await client.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
          FROM workflow_executions WHERE namespace_id = $1 ORDER BY workflow_id, run_id
          LIMIT 500 FOR UPDATE SKIP LOCKED`, [namespaceId]);
        if (this.host.workflowVisibilityOutboxEnabled && live.rows.length > 0) {
          const visibilityValues: unknown[] = [namespaceId, now];
          const visibilityRows = live.rows.map(workflow => {
            visibilityValues.push(workflow.workflow_id, workflow.run_id);
            const workflowParameter = visibilityValues.length - 1;
            const runParameter = visibilityValues.length;
            return `($1, $${workflowParameter}, $${runParameter}, 1, $2)`;
          }).join(', ');
          await client.query(`INSERT INTO workflow_visibility_projection_outbox(
              namespace_id, workflow_id, run_id, revision, available_at
            ) VALUES ${visibilityRows}
            ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
              revision = workflow_visibility_projection_outbox.revision + 1,
              available_at = EXCLUDED.available_at, lease_until = NULL, attempts = 0, last_error = NULL`,
          visibilityValues);
        }
        const archived = await client.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
          FROM archived_workflow_executions WHERE namespace_id = $1 ORDER BY workflow_id, run_id
          LIMIT 500 FOR UPDATE SKIP LOCKED`, [namespaceId]);
        const workflowKeys = new Map<string, WorkflowKey>();
        for (const workflow of [...live.rows, ...archived.rows]) {
          const key: WorkflowKey = {
            namespaceId,
            workflowId: workflow.workflow_id,
            runId: workflow.run_id,
          };
          workflowKeys.set(`${key.workflowId}\u0000${key.runId}`, key);
        }
        for (const key of workflowKeys.values()) await this.host.queueCassandraHistoryDeletionOutbox(client, key);
        for (const workflow of live.rows) {
          await client.query(`DELETE FROM workflow_executions
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [namespaceId, workflow.workflow_id, workflow.run_id]);
        }
        for (const workflow of archived.rows) {
          await client.query(`DELETE FROM archived_workflow_executions
            WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
          [namespaceId, workflow.workflow_id, workflow.run_id]);
        }
        const remaining = await client.query(`SELECT 1 FROM workflow_executions WHERE namespace_id = $1
          UNION ALL SELECT 1 FROM archived_workflow_executions WHERE namespace_id = $1 LIMIT 1`, [namespaceId]);
        if (remaining.rowCount) {
          processed++;
          continue;
        }
        for (const table of [
          'schedules', 'batch_operations', 'worker_deployments', 'worker_heartbeats', 'worker_heartbeat_groups', 'workflow_rules',
          'task_queue_pollers', 'task_queue_metric_events',
          'custom_search_attributes', 'chasm_executions', 'task_queue_configs', 'task_queue_rate_limit_buckets',
          'task_queue_fairness_state', 'worker_configs', 'worker_build_id_compatibility',
          'worker_versioning_rules', 'worker_build_id_pollers',
        ]) {
          await client.query(`DELETE FROM ${table} WHERE namespace_id = $1`, [namespaceId]);
        }
        const delayMs = Number(lifecycle.rows[0]!.delete_delay_ms);
        const deleteAfter = Math.max(now, Date.now()) + delayMs;
        await client.query(`UPDATE namespace_lifecycle SET resources_deleted = true, delete_after = $1
          WHERE namespace_id = $2`, [deleteAfter, namespaceId]);
        processed++;
      }
      return processed;
    });
  }

  async listDueNamespaceMatchingCleanups(now: number, limit: number): Promise<string[]> {
    this.host.assertStarted();
    if (!await this.host.isHistoryClusterLeader()) return [];
    const result = await this.host.pool.query<{ namespace_id: string }>(`SELECT lifecycle.namespace_id
      FROM namespace_lifecycle AS lifecycle
      JOIN namespaces ON namespaces.id = lifecycle.namespace_id
      WHERE namespaces.state = 3 AND lifecycle.resources_deleted = true
        AND lifecycle.delete_after IS NOT NULL AND lifecycle.delete_after <= $1
        AND NOT EXISTS (SELECT 1 FROM replication_outbox WHERE replication_outbox.namespace_id = namespaces.id)
      ORDER BY lifecycle.delete_after, lifecycle.namespace_id LIMIT $2`, [now, limit]);
    return result.rows.map(row => row.namespace_id);
  }

  async finalizeNamespaceDeletion(namespaceId: string, now: number): Promise<boolean> {
    this.host.assertStarted();
    if (!await this.host.isHistoryClusterLeader()) return false;
    return withPostgresTransaction(this.host.pool, async client => {
      const namespace = await client.query('SELECT id FROM namespaces WHERE id = $1 AND state = 3 FOR UPDATE', [namespaceId]);
      if (!namespace.rowCount) return false;
      const lifecycle = await client.query(`SELECT namespace_id FROM namespace_lifecycle
        WHERE namespace_id = $1 AND resources_deleted = true AND delete_after IS NOT NULL AND delete_after <= $2
        FOR UPDATE`, [namespaceId, now]);
      if (!lifecycle.rowCount) return false;
      const pending = await client.query('SELECT 1 FROM replication_outbox WHERE namespace_id = $1 LIMIT 1', [namespaceId]);
      if (pending.rowCount) return false;
      const deleted = await client.query('DELETE FROM namespaces WHERE id = $1 AND state = 3', [namespaceId]);
      return deleted.rowCount === 1;
    });
  }

  async listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): Promise<WorkflowKey[]> {
    this.host.assertStarted();
    if (!await this.host.isHistoryClusterLeader()) return [];
    const batchSize = Math.max(1, Math.min(1000, Math.floor(limit) || 1));
    const cursorPredicate = afterKey
      ? `WHERE namespace_id > $3 OR (namespace_id = $3 AND workflow_id > $4)
          OR (namespace_id = $3 AND workflow_id = $4 AND run_id > $5)`
      : '';
    const values: unknown[] = [now, this.host.localClusterName];
    if (afterKey) values.push(afterKey.namespaceId, afterKey.workflowId, afterKey.runId);
    values.push(batchSize);
    const result = await this.host.pool.query<{ namespace_id: string; workflow_id: string; run_id: string }>(`
      SELECT namespace_id, workflow_id, run_id FROM (
        SELECT executions.namespace_id, executions.workflow_id, executions.run_id, executions.close_time
        FROM workflow_executions AS executions
        JOIN namespaces ON namespaces.id = executions.namespace_id
        WHERE executions.status NOT IN ('running', 'paused') AND executions.close_time IS NOT NULL
          AND executions.close_time + namespaces.retention_seconds * 1000 <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2
          AND NOT EXISTS (SELECT 1 FROM replication_outbox AS outbox WHERE outbox.namespace_id = executions.namespace_id
            AND outbox.workflow_id = executions.workflow_id AND outbox.run_id = executions.run_id)
          AND NOT EXISTS (SELECT 1 FROM callback_deliveries AS callbacks WHERE callbacks.namespace_id = executions.namespace_id
            AND callbacks.workflow_id = executions.workflow_id AND callbacks.run_id = executions.run_id
            AND callbacks.state NOT IN ('failed', 'succeeded'))
        UNION ALL
        SELECT archived.namespace_id, archived.workflow_id, archived.run_id, archived.close_time
        FROM archived_workflow_executions AS archived
        JOIN namespaces ON namespaces.id = archived.namespace_id
        LEFT JOIN workflow_executions AS executions USING (namespace_id, workflow_id, run_id)
        WHERE executions.run_id IS NULL AND archived.close_time IS NOT NULL
          AND archived.close_time + namespaces.retention_seconds * 1000 <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2
          AND NOT EXISTS (SELECT 1 FROM replication_outbox AS outbox WHERE outbox.namespace_id = archived.namespace_id
            AND outbox.workflow_id = archived.workflow_id AND outbox.run_id = archived.run_id)
          AND NOT EXISTS (SELECT 1 FROM callback_deliveries AS callbacks WHERE callbacks.namespace_id = archived.namespace_id
            AND callbacks.workflow_id = archived.workflow_id AND callbacks.run_id = archived.run_id
            AND callbacks.state NOT IN ('failed', 'succeeded'))
      ) AS due
      ${cursorPredicate}
      ORDER BY namespace_id, workflow_id, run_id LIMIT $${values.length}
    `, values);
    return result.rows.map(row => ({ namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id }));
  }

  async processDueWorkflowRetention(now: number, limit: number, eligibleKeys?: WorkflowKey[]): Promise<{
    deletedExecutionCount: number;
    expiredQueryIds: string[];
  }> {
    this.host.assertStarted();
    if (!await this.host.isHistoryClusterLeader()) return { deletedExecutionCount: 0, expiredQueryIds: [] };
    const batchSize = Math.max(1, Math.min(1000, Math.floor(limit) || 1));
    if (eligibleKeys?.length === 0) return { deletedExecutionCount: 0, expiredQueryIds: [] };
    const keysToProcess = eligibleKeys ?? await this.listDueWorkflowRetention(now, batchSize);
    if (keysToProcess.length === 0) return { deletedExecutionCount: 0, expiredQueryIds: [] };
    const keyPredicate = (table: string): string =>
      `AND (${keysToProcess.map((_key, index) => {
        const namespace = 3 + index * 3;
        return `(${table}.namespace_id = $${namespace} AND ${table}.workflow_id = $${namespace + 1}` +
          ` AND ${table}.run_id = $${namespace + 2})`;
      }).join(' OR ')})`;
    const candidateValues = keysToProcess.flatMap(key => [key.namespaceId, key.workflowId, key.runId]);
    const activeValues = [now, this.host.localClusterName, ...candidateValues, batchSize];
    const candidateLimitParameter = activeValues.length;
    const shardIds = keysToProcess.map(key => workflowHistoryShardId(
      key.namespaceId, key.workflowId, this.host.historyShardCount,
    ));
    return this.host.coordinator.withActiveShardLeasesTransaction(shardIds, async client => {
      type ExpiredWorkflow = {
        namespace_id: string; workflow_id: string; run_id: string; close_time: string | number;
      };
      const active = await client.query<ExpiredWorkflow>(`SELECT
          executions.namespace_id, executions.workflow_id, executions.run_id, executions.close_time
        FROM workflow_executions AS executions
        JOIN namespaces ON namespaces.id = executions.namespace_id
        WHERE executions.status NOT IN ('running', 'paused') AND executions.close_time IS NOT NULL
          AND executions.close_time + namespaces.retention_seconds * 1000 <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2
          AND NOT EXISTS (SELECT 1 FROM replication_outbox AS outbox WHERE outbox.namespace_id = executions.namespace_id
            AND outbox.workflow_id = executions.workflow_id AND outbox.run_id = executions.run_id)
          AND NOT EXISTS (SELECT 1 FROM callback_deliveries AS callbacks
            WHERE callbacks.namespace_id = executions.namespace_id AND callbacks.workflow_id = executions.workflow_id
              AND callbacks.run_id = executions.run_id AND callbacks.state NOT IN ('failed', 'succeeded'))
          ${keyPredicate('executions')}
        ORDER BY executions.close_time, executions.namespace_id, executions.workflow_id, executions.run_id
        LIMIT $${candidateLimitParameter} FOR UPDATE OF executions SKIP LOCKED`, activeValues);
      const archivedValues = [now, this.host.localClusterName, ...candidateValues, batchSize];
      const archived = await client.query<ExpiredWorkflow>(`SELECT
          archived.namespace_id, archived.workflow_id, archived.run_id, archived.close_time
        FROM archived_workflow_executions AS archived
        JOIN namespaces ON namespaces.id = archived.namespace_id
        LEFT JOIN workflow_executions AS executions USING (namespace_id, workflow_id, run_id)
        WHERE executions.run_id IS NULL AND archived.close_time IS NOT NULL
          AND archived.close_time + namespaces.retention_seconds * 1000 <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2
          AND NOT EXISTS (SELECT 1 FROM replication_outbox AS outbox WHERE outbox.namespace_id = archived.namespace_id
            AND outbox.workflow_id = archived.workflow_id AND outbox.run_id = archived.run_id)
          AND NOT EXISTS (SELECT 1 FROM callback_deliveries AS callbacks
            WHERE callbacks.namespace_id = archived.namespace_id AND callbacks.workflow_id = archived.workflow_id
              AND callbacks.run_id = archived.run_id AND callbacks.state NOT IN ('failed', 'succeeded'))
          ${keyPredicate('archived')}
        ORDER BY archived.close_time, archived.namespace_id, archived.workflow_id, archived.run_id
        LIMIT $${candidateLimitParameter} FOR UPDATE OF archived SKIP LOCKED`, archivedValues);
      const eligible = eligibleKeys === undefined
        ? undefined
        : new Set(eligibleKeys.map(key => `${key.namespaceId}\u0000${key.workflowId}\u0000${key.runId}`));
      const expiredCandidates = [...active.rows, ...archived.rows]
        .sort((left, right) => Number(left.close_time) - Number(right.close_time) ||
          compareStringsOrdinal(left.namespace_id, right.namespace_id) ||
          compareStringsOrdinal(left.workflow_id, right.workflow_id) || compareStringsOrdinal(left.run_id, right.run_id))
        .slice(0, batchSize);
      const expired = eligible === undefined ? expiredCandidates : expiredCandidates.filter(execution =>
        eligible.has(`${execution.namespace_id}\u0000${execution.workflow_id}\u0000${execution.run_id}`));
      const expiredQueryIds: string[] = [];
      const checkedNamespaces = new Set<string>();
      for (const execution of expired) {
        if (!checkedNamespaces.has(execution.namespace_id)) {
          await this.host.assertNamespaceCanProgress(client, execution.namespace_id);
          checkedNamespaces.add(execution.namespace_id);
        }
        const queries = await client.query<{ query_id: string }>(`SELECT query_id FROM workflow_queries
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state = 'pending'`,
        [execution.namespace_id, execution.workflow_id, execution.run_id]);
        expiredQueryIds.push(...queries.rows.map(query => query.query_id));
        await this.host.queueWorkflowVisibilityProjectionInsideTransaction(client, {
          namespaceId: execution.namespace_id, workflowId: execution.workflow_id, runId: execution.run_id,
        });
        await this.host.queueCassandraHistoryDeletionOutbox(client, {
          namespaceId: execution.namespace_id, workflowId: execution.workflow_id, runId: execution.run_id,
        });
        await client.query(`DELETE FROM workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [execution.namespace_id, execution.workflow_id, execution.run_id]);
        await client.query(`DELETE FROM archived_workflow_executions
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [execution.namespace_id, execution.workflow_id, execution.run_id]);
        await this.host.queueWorkflowExpirationReplicationInsideTransaction(client, {
          namespaceId: execution.namespace_id, workflowId: execution.workflow_id, runId: execution.run_id,
        });
      }
      return { deletedExecutionCount: expired.length, expiredQueryIds };
    });
  }

  async scheduleChasmRetentionDeletions(now: number, limit: number, taskTypeId: number): Promise<number> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(limit) || limit < 1 ||
      !Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) {
      throw new Error('CHASM retention request is invalid');
    }
    if (!await this.host.hasOwnedHistoryShards()) return 0;
    const batchSize = Math.max(1, Math.min(1000, Math.floor(limit)));
    const candidates = await this.host.pool.query<{
      namespace_id: string;
      archetype_id: string | number;
      business_id: string;
      run_id: string;
      history_shard_id: string | number;
    }>(`SELECT executions.namespace_id, executions.archetype_id, executions.business_id,
        executions.run_id, executions.history_shard_id
      FROM chasm_executions AS executions
      JOIN namespaces ON namespaces.id = executions.namespace_id
      JOIN history_shards AS shard ON shard.shard_id = executions.history_shard_id
        AND shard.owner_id = $2 AND shard.lease_until > $1
      WHERE executions.state IN ('completed', 'failed') AND executions.close_time IS NOT NULL
        AND executions.close_time + namespaces.retention_seconds * 1000 <= $1
        AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $3
        AND NOT EXISTS (SELECT 1 FROM replication_outbox
          WHERE replication_outbox.namespace_id = executions.namespace_id)
        AND NOT EXISTS (SELECT 1 FROM chasm_tasks AS deletion
          WHERE deletion.namespace_id = executions.namespace_id
            AND deletion.archetype_id = executions.archetype_id
            AND deletion.business_id = executions.business_id
            AND deletion.run_id = executions.run_id
            AND deletion.task_type_id = $4 AND deletion.kind = 'system'
            AND deletion.state IN ('queued', 'leased'))
      ORDER BY executions.close_time, executions.namespace_id, executions.business_id,
        executions.archetype_id, executions.run_id LIMIT $5`,
    [now, this.host.coordinator.hostId, this.host.localClusterName, taskTypeId, batchSize]);
    let scheduled = 0;
    for (const candidate of candidates.rows) {
      const historyShardId = Number(candidate.history_shard_id);
      try {
        const created = await this.host.coordinator.withOwnedShardsTransaction([historyShardId], async client => {
          await this.host.assertNamespaceCanProgress(client, candidate.namespace_id);
          const execution = await client.query<{
            state: string;
            transition_count: string | number;
          }>(`SELECT executions.state, executions.transition_count
            FROM chasm_executions AS executions
            JOIN namespaces ON namespaces.id = executions.namespace_id
            WHERE executions.namespace_id = $1 AND executions.archetype_id = $2
              AND executions.business_id = $3 AND executions.run_id = $4
              AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $5
              AND executions.close_time + namespaces.retention_seconds * 1000 <= $6
            FOR UPDATE OF executions`, [candidate.namespace_id, candidate.archetype_id,
            candidate.business_id, candidate.run_id, this.host.localClusterName, now]);
          const row = execution.rows[0];
          if (!row || (row.state !== 'completed' && row.state !== 'failed')) return false;
          const existing = await client.query(`SELECT 1 FROM chasm_tasks
            WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
              AND task_type_id = $5 AND kind = 'system' AND state IN ('queued', 'leased') LIMIT 1`,
          [candidate.namespace_id, candidate.archetype_id, candidate.business_id, candidate.run_id, taskTypeId]);
          if (existing.rowCount) return false;
          const transitionCount = Number(row.transition_count);
          const offset = await client.query<{ next_offset: string | number }>(`SELECT COALESCE(MAX(transition_offset) + 1, 0) AS next_offset
            FROM chasm_tasks WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
              AND transition_count = $5`, [candidate.namespace_id, candidate.archetype_id,
            candidate.business_id, candidate.run_id, transitionCount]);
          await this.host.insertChasmTaskInsideTransaction(client, {
            id: randomUUID(),
            namespaceId: candidate.namespace_id,
            archetypeId: Number(candidate.archetype_id),
            businessId: candidate.business_id,
            runId: candidate.run_id,
            path: [],
            taskTypeId,
            kind: 'system',
            destination: 'chasm.delete-execution',
            scheduledTime: now,
            availableAt: now,
            transitionCount,
            transitionOffset: Number(offset.rows[0]?.next_offset ?? 0),
            state: 'queued',
            attempt: 0,
            data: new TextEncoder().encode('{}'),
            dataEncoding: 'json/plain',
          });
          return true;
        });
        if (created) scheduled++;
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError || error instanceof NamespaceProgressStoppedError ||
          error instanceof NamespaceReplicationPendingError) continue;
        throw error;
      }
    }
    return scheduled;
  }
}
