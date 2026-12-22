/**
 * The workflow update admission index: which updates of a workflow are admitted, kept in step with
 * the update events in its history.
 *
 * Invariants: applyWorkflowUpdateAdmissionChangesInsideTransaction runs inside the history append's
 * transaction; reconcile and the index version reads and writes assert ownership of the shard
 * concerned first.
 */
import { workflowUpdateAdmissionChanges, workflowUpdateAdmissionsFromHistory } from './workflow-update-admissions.js';
import type { HistoryEventDecoder } from '../history/events.js';
import type {
  WorkflowKey,
  WorkflowUpdateAdmissionCursor,
  WorkflowUpdateAdmissionPage,
  WorkflowUpdateAdmissionRecord,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkflowUpdateAdmissionStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'historyShardCount' | 'statement' | 'assertHistoryShardOwnership' | 'assertWorkflowShardOwnership'
  | 'getWorkflow'
>;

export class SQLiteWorkflowUpdateAdmissionStore {
  constructor(private readonly host: SQLiteWorkflowUpdateAdmissionStoreHost) {}

  listWorkflowUpdateAdmissions(
    shardId: number,
    pageSize: number,
    cursor?: WorkflowUpdateAdmissionCursor,
  ): WorkflowUpdateAdmissionPage {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new RangeError('Workflow Update admission page size must be between 1 and 1000');
    }
    this.host.assertHistoryShardOwnership(shardId);
    const rows = cursor
      ? this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
          FROM workflow_update_admissions WHERE history_shard_id = ?
            AND (namespace_id, workflow_id, run_id, update_id) > (?, ?, ?, ?)
          ORDER BY namespace_id, workflow_id, run_id, update_id LIMIT ?`)
        .all(shardId, cursor.namespaceId, cursor.workflowId, cursor.runId, cursor.updateId, pageSize + 1) as Array<{
          namespace_id: string; workflow_id: string; run_id: string; update_id: string;
          admitted_event_id: number; admitted_at: number;
        }>
      : this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
          FROM workflow_update_admissions WHERE history_shard_id = ?
          ORDER BY namespace_id, workflow_id, run_id, update_id LIMIT ?`)
        .all(shardId, pageSize + 1) as Array<{
          namespace_id: string; workflow_id: string; run_id: string; update_id: string;
          admitted_event_id: number; admitted_at: number;
        }>;
    const hasMore = rows.length > pageSize;
    const pageRows = rows.slice(0, pageSize);
    const last = pageRows.at(-1);
    return {
      records: pageRows.map(row => ({
        namespaceId: row.namespace_id,
        workflowId: row.workflow_id,
        runId: row.run_id,
        updateId: row.update_id,
        admittedEventId: row.admitted_event_id,
        admittedAt: row.admitted_at,
      })),
      ...(hasMore && last ? { nextCursor: {
        namespaceId: last.namespace_id,
        workflowId: last.workflow_id,
        runId: last.run_id,
        updateId: last.update_id,
      } } : {}),
    };
  }

  reconcileWorkflowUpdateAdmissions(
    key: WorkflowKey,
    expectedNextEventId: number,
    admissions: WorkflowUpdateAdmissionRecord[],
  ): boolean {
    return this.host.db.transaction(() => {
      this.host.assertWorkflowShardOwnership(key.namespaceId, key.workflowId);
      const record = this.host.getWorkflow(key);
      if (!record || record.nextEventId !== expectedNextEventId) return false;
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      this.host.db.prepare(`DELETE FROM workflow_update_admissions
        WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(shardId, key.namespaceId, key.workflowId, key.runId);
      const insert = this.host.db.prepare(`INSERT INTO workflow_update_admissions(
          history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(history_shard_id, namespace_id, workflow_id, run_id, update_id) DO UPDATE SET
          admitted_event_id = excluded.admitted_event_id, admitted_at = excluded.admitted_at`);
      for (const admission of admissions) {
        if (admission.namespaceId !== key.namespaceId || admission.workflowId !== key.workflowId ||
          admission.runId !== key.runId || !admission.updateId) {
          throw new TypeError('Workflow Update admission does not match its Workflow execution');
        }
        insert.run(shardId, key.namespaceId, key.workflowId, key.runId,
          admission.updateId, admission.admittedEventId, admission.admittedAt);
      }
      return true;
    }).immediate();
  }

  getWorkflowUpdateAdmissionIndexVersion(shardId: number): number {
    const row = this.host.db.prepare(`SELECT version FROM workflow_update_admission_index_versions WHERE shard_id = ?`)
      .get(shardId) as { version: number } | undefined;
    return row?.version ?? 0;
  }

  setWorkflowUpdateAdmissionIndexVersion(shardId: number, version: number): void {
    if (!Number.isSafeInteger(version) || version < 1) throw new RangeError('Workflow Update index version must be positive');
    this.host.db.transaction(() => {
      this.host.assertHistoryShardOwnership(shardId);
      this.host.db.prepare(`INSERT INTO workflow_update_admission_index_versions(shard_id, version) VALUES (?, ?)
        ON CONFLICT(shard_id) DO UPDATE SET version = MAX(version, excluded.version)`)
        .run(shardId, version);
    }).immediate();
  }

  applyWorkflowUpdateAdmissionChangesInsideTransaction(
    key: WorkflowKey, events: Uint8Array[], decodeEvent?: HistoryEventDecoder,
  ): void {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const changes = workflowUpdateAdmissionChanges(key, events, decodeEvent);
    if (changes.clearWorkflow) {
      this.host.statement(`DELETE FROM workflow_update_admissions
        WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(shardId, key.namespaceId, key.workflowId, key.runId);
    }
    const insert = this.host.statement(`INSERT INTO workflow_update_admissions(
        history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(history_shard_id, namespace_id, workflow_id, run_id, update_id) DO UPDATE SET
        admitted_event_id = excluded.admitted_event_id, admitted_at = excluded.admitted_at`);
    const remove = this.host.statement(`DELETE FROM workflow_update_admissions
      WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND update_id = ?`);
    for (const mutation of changes.mutations) {
      if (mutation.kind === 'upsert') {
        insert.run(shardId, key.namespaceId, key.workflowId, key.runId,
          mutation.record.updateId, mutation.record.admittedEventId, mutation.record.admittedAt);
      } else {
        remove.run(shardId, key.namespaceId, key.workflowId, key.runId, mutation.updateId);
      }
    }
  }

  replaceWorkflowUpdateAdmissionsInsideTransaction(key: WorkflowKey, events: Uint8Array[]): void {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    this.host.db.prepare(`DELETE FROM workflow_update_admissions
      WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(shardId, key.namespaceId, key.workflowId, key.runId);
    const insert = this.host.db.prepare(`INSERT INTO workflow_update_admissions(
        history_shard_id, namespace_id, workflow_id, run_id, update_id, admitted_event_id, admitted_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?)`);
    for (const admission of workflowUpdateAdmissionsFromHistory(key, events)) {
      insert.run(shardId, key.namespaceId, key.workflowId, key.runId,
        admission.updateId, admission.admittedEventId, admission.admittedAt);
    }
  }
}
