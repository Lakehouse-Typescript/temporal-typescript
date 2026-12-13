/**
 * Persistence of batch operations: create, read, list, count, claim due operations and update.
 *
 * Invariants: mutations run in a transaction after assertNamespaceCanProgress.
 */
import type { BatchOperationRecord } from '../domain.js';
import type {
  BatchOperationCreationResult,
  BatchOperationListCursor,
  BatchOperationListPage,
  BatchOperationListPosition,
} from './store.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface BatchOperationRow {
  namespace_id: string;
  job_id: string;
  request_data: Buffer;
  executions_data: Buffer;
  progress_data: Buffer;
  operation_type: number;
  state: number;
  start_time: number;
  close_time: number | null;
  next_action_time: number | null;
  reason: string;
}

export const batchOperationRecord = (row: BatchOperationRow): BatchOperationRecord => ({
  namespaceId: row.namespace_id,
  jobId: row.job_id,
  requestData: new Uint8Array(row.request_data),
  executionsData: new Uint8Array(row.executions_data),
  progressData: new Uint8Array(row.progress_data),
  operationType: row.operation_type,
  state: row.state,
  startTime: row.start_time,
  closeTime: row.close_time,
  nextActionTime: row.next_action_time,
  reason: row.reason,
});

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteBatchOperationStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteBatchOperationStore {
  constructor(private readonly host: SQLiteBatchOperationStoreHost) {}

  createBatchOperation(operation: BatchOperationRecord, maxConcurrent?: number): BatchOperationCreationResult {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(operation.namespaceId);
      if (maxConcurrent !== undefined && operation.state === 1) {
        const active = this.host.db.prepare(`SELECT COUNT(*) AS count FROM batch_operations
          WHERE namespace_id = ? AND state = 1 AND operation_type <> 0`).get(operation.namespaceId) as { count: number };
        if (active.count >= maxConcurrent) return 'max-concurrent';
      }
      const result = this.host.db.prepare(`
        INSERT INTO batch_operations(namespace_id, job_id, request_data, executions_data, progress_data,
          operation_type, state, start_time, close_time, next_action_time, reason)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, job_id) DO NOTHING
      `).run(operation.namespaceId, operation.jobId, Buffer.from(operation.requestData), Buffer.from(operation.executionsData),
        Buffer.from(operation.progressData), operation.operationType, operation.state, operation.startTime,
        operation.closeTime, operation.nextActionTime, operation.reason);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(operation.namespaceId);
      return result.changes > 0 ? 'created' : 'already-exists';
    }).immediate();
  }

  getBatchOperation(namespaceId: string, jobId: string): BatchOperationRecord | undefined {
    const row = this.host.db.prepare('SELECT * FROM batch_operations WHERE namespace_id = ? AND job_id = ?')
      .get(namespaceId, jobId) as BatchOperationRow | undefined;
    return row ? batchOperationRecord(row) : undefined;
  }

  listBatchOperations(namespaceId: string, pageSize: number, offset: number): BatchOperationRecord[] {
    return (this.host.db.prepare(`SELECT * FROM batch_operations WHERE namespace_id = ? ORDER BY start_time DESC, job_id LIMIT ? OFFSET ?`)
      .all(namespaceId, pageSize, offset) as BatchOperationRow[]).map(batchOperationRecord);
  }

  listBatchOperationPage(
    namespaceId: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): BatchOperationListPage {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isSafeInteger(position.offset) || position.offset < 0 ||
      !Number.isSafeInteger(position.offset + pageSize) || typeof isVisible !== 'function') {
      throw new RangeError('Batch operation page size or visibility filter is invalid');
    }
    let cursor = position.after;
    let rowsToSkip = cursor ? 0 : position.offset;
    if (cursor) {
      if (!Number.isSafeInteger(cursor.startTime) || cursor.startTime < 0 || typeof cursor.jobId !== 'string' || !cursor.jobId) {
        throw new RangeError('Batch operation page cursor is invalid');
      }
    }

    const pageSizePerQuery = Math.min(1_000, pageSize) + 1;
    const records: BatchOperationRecord[] = [];
    let scannedOffset = position.offset;
    let nextOffset = position.offset;
    let nextCursor: BatchOperationListCursor | undefined;
    let hasMore = false;
    for (;;) {
      const rows = cursor
        ? this.host.db.prepare(`SELECT * FROM batch_operations WHERE namespace_id = ?
            AND (start_time < ? OR (start_time = ? AND job_id > ?))
            ORDER BY start_time DESC, job_id LIMIT ?`)
          .all(namespaceId, cursor.startTime, cursor.startTime, cursor.jobId, pageSizePerQuery) as BatchOperationRow[]
        : this.host.db.prepare(`SELECT * FROM batch_operations WHERE namespace_id = ?
            ORDER BY start_time DESC, job_id LIMIT ?`)
          .all(namespaceId, pageSizePerQuery) as BatchOperationRow[];
      if (!rows.length) break;
      for (const row of rows) {
        const rowCursor = { startTime: row.start_time, jobId: row.job_id };
        if (rowsToSkip > 0) {
          rowsToSkip--;
          cursor = rowCursor;
          continue;
        }
        const record = batchOperationRecord(row);
        if (isVisible(record.requestData)) {
          if (records.length === pageSize) {
            hasMore = true;
            break;
          }
          records.push(record);
          scannedOffset++;
          nextOffset = scannedOffset;
          nextCursor = rowCursor;
        } else {
          scannedOffset++;
        }
        cursor = rowCursor;
      }
      if (hasMore || rows.length < pageSizePerQuery) break;
    }
    if (hasMore && !Number.isSafeInteger(nextOffset)) throw new RangeError('Batch operation page offset is invalid');
    return {
      records,
      hasMore,
      nextOffset,
      ...(hasMore && nextCursor ? { nextCursor } : {}),
    };
  }

  countBatchOperations(namespaceId: string): number {
    const row = this.host.db.prepare('SELECT COUNT(*) AS count FROM batch_operations WHERE namespace_id = ?')
      .get(namespaceId) as { count: number };
    return row.count;
  }

  claimDueBatchOperations(now: number, pageSize: number, leaseMs: number): BatchOperationRecord[] {
    const claimUntil = now + leaseMs;
    return this.host.db.transaction(() => {
      const rows = this.host.db.prepare(`SELECT * FROM batch_operations
        WHERE state = 1 AND next_action_time IS NOT NULL AND next_action_time <= ?
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = batch_operations.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
        ORDER BY next_action_time, namespace_id, job_id LIMIT ?`).all(now, this.host.localClusterName, pageSize) as BatchOperationRow[];
      const update = this.host.db.prepare(`UPDATE batch_operations SET next_action_time = ?
        WHERE namespace_id = ? AND job_id = ? AND state = 1 AND next_action_time <= ?`);
      for (const row of rows) update.run(claimUntil, row.namespace_id, row.job_id, now);
      for (const namespaceId of new Set(rows.map(row => row.namespace_id))) {
        this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      }
      return rows.map(row => batchOperationRecord({ ...row, next_action_time: claimUntil }));
    })();
  }

  updateBatchOperation(operation: BatchOperationRecord, expectedState: number): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(operation.namespaceId);
      const result = this.host.db.prepare(`
        UPDATE batch_operations SET request_data = ?, executions_data = ?, progress_data = ?, operation_type = ?,
          state = ?, start_time = ?, close_time = ?, next_action_time = ?, reason = ?
        WHERE namespace_id = ? AND job_id = ? AND state = ?
      `).run(Buffer.from(operation.requestData), Buffer.from(operation.executionsData), Buffer.from(operation.progressData),
        operation.operationType, operation.state, operation.startTime, operation.closeTime, operation.nextActionTime,
        operation.reason, operation.namespaceId, operation.jobId, expectedState);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(operation.namespaceId);
      return result.changes > 0;
    })();
  }
}
