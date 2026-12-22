/**
 * The workflow update admission index: which updates of a workflow are admitted, kept in step with
 * the update events in its history.
 *
 * Invariants: applyWorkflowUpdateAdmissionChangesInsideTransaction runs on every history insert, on
 * the caller's fenced client; reconcile and the index version reads and writes run in owned-shard
 * transactions for the shard concerned.
 */
import type { PoolClient } from 'pg';
import type {
  WorkflowKey,
  WorkflowUpdateAdmissionCursor,
  WorkflowUpdateAdmissionPage,
  WorkflowUpdateAdmissionRecord,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { workflowUpdateAdmissionChanges, workflowUpdateAdmissionsFromHistory } from './workflow-update-admissions.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkflowUpdateAdmissionStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'coordinator' | 'withOwnedWorkflowTransaction' | 'assertStarted'
>;

function checkPageSize(pageSize: number): void {
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
    throw new RangeError('Workflow Update admission page size must be between 1 and 1000');
  }
}

export class PostgresWorkflowUpdateAdmissionStore {
  constructor(private readonly host: PostgresWorkflowUpdateAdmissionStoreHost) {}

  async listWorkflowUpdateAdmissions(
    shardId: number,
    pageSize: number,
    cursor?: WorkflowUpdateAdmissionCursor,
  ): Promise<WorkflowUpdateAdmissionPage> {
    this.host.assertStarted();
    checkPageSize(pageSize);
    return this.host.coordinator.withOwnedShardTransaction(shardId, client =>
      this.listWorkflowUpdateAdmissionsInsideTransaction(client, shardId, pageSize, cursor));
  }

  async prepareWorkflowUpdateRecoveryPage(
    shardId: number, pageSize: number,
  ): Promise<{ indexVersion: number; page?: WorkflowUpdateAdmissionPage }> {
    this.host.assertStarted();
    checkPageSize(pageSize);
    return this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      let indexVersion = await this.getIndexVersionInsideTransaction(client, shardId);
      if (indexVersion < 1) {
        // Workflow writes use this same shard lock. An empty shard has no open histories to rebuild.
        const open = await client.query(`SELECT 1 FROM workflow_executions
          WHERE history_shard_id = $1 AND status IN ('running', 'paused') LIMIT 1`, [shardId]);
        if (open.rows.length > 0) return { indexVersion };
        await this.setIndexVersionInsideTransaction(client, shardId, 1);
        indexVersion = 1;
      }
      return { indexVersion, page: await this.listWorkflowUpdateAdmissionsInsideTransaction(client, shardId, pageSize) };
    });
  }

  /** Returns the initialized versions of shards with no admission state to recover. */
  async prepareEmptyWorkflowUpdateRecoveryShards(shardIds: readonly number[]): Promise<Map<number, number>> {
    this.host.assertStarted();
    if (shardIds.length === 0) return new Map();
    if (shardIds.length > 32) throw new RangeError('At most 32 Workflow Update recovery shards may be prepared');
    const ids = [...new Set(shardIds)];
    return this.host.coordinator.withLocallyOwnedShardsTransaction(ids, async client => {
      const parameters = ids.map((_, index) => `$${index + 1}`).join(', ');
      const result = await client.query<{
        shard_id: number | string;
        version: number | string;
        has_open: number | string;
        has_admissions: number | string;
      }>(`SELECT shards.shard_id, COALESCE(versions.version, 0) AS version,
        CASE WHEN COALESCE(versions.version, 0) < 1 AND EXISTS (
          SELECT 1 FROM workflow_executions AS executions WHERE executions.history_shard_id = shards.shard_id
            AND executions.status IN ('running', 'paused')
        ) THEN 1 ELSE 0 END AS has_open,
        CASE WHEN EXISTS (SELECT 1 FROM workflow_update_admissions AS admissions
          WHERE admissions.history_shard_id = shards.shard_id) THEN 1 ELSE 0 END AS has_admissions
        FROM history_shards AS shards LEFT JOIN workflow_update_admission_index_versions AS versions
          ON versions.shard_id = shards.shard_id WHERE shards.shard_id IN (${parameters})`, ids);
      const ready = new Map<number, number>();
      const initialize: number[] = [];
      for (const row of result.rows) {
        if (Number(row.has_open) || Number(row.has_admissions)) continue;
        const id = Number(row.shard_id);
        const version = Number(row.version);
        ready.set(id, Math.max(1, version));
        if (version < 1) initialize.push(id);
      }
      if (initialize.length > 0) {
        const values = initialize.map((_, index) => `($${index + 1}, 1)`).join(', ');
        await client.query(`INSERT INTO workflow_update_admission_index_versions(shard_id, version) VALUES ${values}
          ON CONFLICT(shard_id) DO UPDATE SET version = GREATEST(
            workflow_update_admission_index_versions.version, EXCLUDED.version)`, initialize);
      }
      return ready;
    });
  }

  private async listWorkflowUpdateAdmissionsInsideTransaction(
    client: PoolClient, shardId: number, pageSize: number, cursor?: WorkflowUpdateAdmissionCursor,
  ): Promise<WorkflowUpdateAdmissionPage> {
    const values: Array<number | string> = [shardId];
    let cursorSql = '';
    if (cursor) {
      values.push(cursor.namespaceId, cursor.workflowId, cursor.runId, cursor.updateId);
      cursorSql = `AND (namespace_id, workflow_id, run_id, update_id) > ($2, $3, $4, $5)`;
    }
    values.push(pageSize + 1);
    const limit = `$${values.length}`;
    const result = await client.query<{
      namespace_id: string;
      workflow_id: string;
      run_id: string;
      update_id: string;
      admitted_event_id: string | number;
      admitted_at: string | number;
    }>(`SELECT namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
      FROM workflow_update_admissions WHERE history_shard_id = $1 ${cursorSql}
      ORDER BY namespace_id, workflow_id, run_id, update_id LIMIT ${limit}`, values);
    const hasMore = result.rows.length > pageSize;
    const rows = result.rows.slice(0, pageSize);
    const last = rows.at(-1);
    return {
      records: rows.map(row => ({
        namespaceId: row.namespace_id,
        workflowId: row.workflow_id,
        runId: row.run_id,
        updateId: row.update_id,
        admittedEventId: Number(row.admitted_event_id),
        admittedAt: Number(row.admitted_at),
      })),
      ...(hasMore && last ? { nextCursor: {
        namespaceId: last.namespace_id,
        workflowId: last.workflow_id,
        runId: last.run_id,
        updateId: last.update_id,
      } } : {}),
    };
  }

  async reconcileWorkflowUpdateAdmissions(
    key: WorkflowKey,
    expectedNextEventId: number,
    admissions: WorkflowUpdateAdmissionRecord[],
  ): Promise<boolean> {
    this.host.assertStarted();
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      const result = await client.query<{ next_event_id: string | number }>(`SELECT next_event_id
        FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (!result.rows[0] || Number(result.rows[0].next_event_id) !== expectedNextEventId) return false;
      await client.query(`DELETE FROM workflow_update_admissions
        WHERE history_shard_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4`, [
        workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
        key.namespaceId, key.workflowId, key.runId,
      ]);
      for (const admission of admissions) {
        if (admission.namespaceId !== key.namespaceId || admission.workflowId !== key.workflowId ||
          admission.runId !== key.runId || !admission.updateId) {
          throw new TypeError('Workflow Update admission does not match its Workflow execution');
        }
        await client.query(`INSERT INTO workflow_update_admissions(
          history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)`, [
          workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
          key.namespaceId, key.workflowId, key.runId, admission.updateId,
          admission.admittedEventId, admission.admittedAt,
        ]);
      }
      return true;
    });
  }

  async getWorkflowUpdateAdmissionIndexVersion(shardId: number): Promise<number> {
    this.host.assertStarted();
    return this.host.coordinator.withOwnedShardTransaction(shardId, client =>
      this.getIndexVersionInsideTransaction(client, shardId));
  }

  private async getIndexVersionInsideTransaction(client: PoolClient, shardId: number): Promise<number> {
    const result = await client.query<{ version: number }>(
      'SELECT version FROM workflow_update_admission_index_versions WHERE shard_id = $1', [shardId]);
    return Number(result.rows[0]?.version ?? 0);
  }

  async setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): Promise<void> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(version) || version < 1) throw new RangeError('Workflow Update index version must be positive');
    await this.host.coordinator.withOwnedShardTransaction(shardId, client =>
      this.setIndexVersionInsideTransaction(client, shardId, version));
  }

  private async setIndexVersionInsideTransaction(client: PoolClient, shardId: number, version: number): Promise<void> {
    await client.query(`INSERT INTO workflow_update_admission_index_versions(shard_id, version)
      VALUES ($1, $2) ON CONFLICT(shard_id) DO UPDATE SET version = GREATEST(
        workflow_update_admission_index_versions.version, EXCLUDED.version)`, [shardId, version]);
  }

  async applyWorkflowUpdateAdmissionChangesInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    events: readonly Uint8Array[],
  ): Promise<void> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const changes = workflowUpdateAdmissionChanges(key, events);
    if (changes.clearWorkflow) {
      await client.query(`DELETE FROM workflow_update_admissions
        WHERE history_shard_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4`, [
        shardId, key.namespaceId, key.workflowId, key.runId,
      ]);
    }
    for (const mutation of changes.mutations) {
      if (mutation.kind === 'upsert') {
        await client.query(`INSERT INTO workflow_update_admissions(
          history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT(history_shard_id, namespace_id, workflow_id, run_id, update_id) DO UPDATE SET
          admitted_event_id = EXCLUDED.admitted_event_id, admitted_at = EXCLUDED.admitted_at`, [
          shardId, key.namespaceId, key.workflowId, key.runId,
          mutation.record.updateId, mutation.record.admittedEventId, mutation.record.admittedAt,
        ]);
      } else {
        await client.query(`DELETE FROM workflow_update_admissions
          WHERE history_shard_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND update_id = $5`, [
          shardId, key.namespaceId, key.workflowId, key.runId, mutation.updateId,
        ]);
      }
    }
  }

  async replaceWorkflowUpdateAdmissionsInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    events: readonly Uint8Array[],
  ): Promise<void> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    await client.query(`DELETE FROM workflow_update_admissions
      WHERE history_shard_id = $1 AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4`, [
      shardId, key.namespaceId, key.workflowId, key.runId,
    ]);
    for (const admission of workflowUpdateAdmissionsFromHistory(key, events)) {
      await client.query(`INSERT INTO workflow_update_admissions(
        history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)`, [
        shardId, key.namespaceId, key.workflowId, key.runId,
        admission.updateId, admission.admittedEventId, admission.admittedAt,
      ]);
    }
  }
}
