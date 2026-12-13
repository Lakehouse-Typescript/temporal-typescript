/**
 * Persistence of batch operations: create, read, list, count, claim due operations and update.
 *
 * Invariants: mutations run in their own transaction after assertNamespaceCanProgress;
 * claimDueBatchOperations takes rows with FOR UPDATE SKIP LOCKED. Not shard-fenced.
 */
import type { BatchOperationRecord } from '../domain.js';
import { withPostgresTransaction } from './postgres.js';
import type {
  BatchOperationCreationResult,
  BatchOperationListCursor,
  BatchOperationListPage,
  BatchOperationListPosition,
} from './store.js';
import { numberValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

export interface BatchOperationRow {
  namespace_id: string;
  job_id: string;
  request_data: Buffer;
  executions_data: Buffer;
  progress_data: Buffer;
  operation_type: string | number;
  state: string | number;
  start_time: string | number;
  close_time: string | number | null;
  next_action_time: string | number | null;
  reason: string;
}

export function batchOperationRecord(row: BatchOperationRow): BatchOperationRecord {
  return {
    namespaceId: row.namespace_id,
    jobId: row.job_id,
    requestData: new Uint8Array(row.request_data),
    executionsData: new Uint8Array(row.executions_data),
    progressData: new Uint8Array(row.progress_data),
    operationType: Number(row.operation_type),
    state: Number(row.state),
    startTime: Number(row.start_time),
    closeTime: numberValue(row.close_time),
    nextActionTime: numberValue(row.next_action_time),
    reason: row.reason,
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresBatchOperationStoreHost = Pick<PostgresHistoryStoreHost,
  'localClusterName' | 'pool' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
  | 'assertStarted'
>;

export class PostgresBatchOperationStore {
  constructor(private readonly host: PostgresBatchOperationStoreHost) {}

  async createBatchOperation(operation: BatchOperationRecord, maxConcurrent?: number): Promise<BatchOperationCreationResult> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const enforceConcurrencyLimit = maxConcurrent !== undefined && operation.state === 1;
      await this.host.assertNamespaceCanProgress(client, operation.namespaceId, enforceConcurrencyLimit);
      if (enforceConcurrencyLimit) {
        const active = await client.query<{ count: string | number }>(`SELECT COUNT(*) AS count FROM batch_operations
          WHERE namespace_id = $1 AND state = 1 AND operation_type <> 0`, [operation.namespaceId]);
        if (Number(active.rows[0]?.count ?? 0) >= maxConcurrent!) return 'max-concurrent';
      }
      const result = await client.query(`INSERT INTO batch_operations(
          namespace_id, job_id, request_data, executions_data, progress_data, operation_type,
          state, start_time, close_time, next_action_time, reason
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT(namespace_id, job_id) DO NOTHING`, [
        operation.namespaceId,
        operation.jobId,
        Buffer.from(operation.requestData),
        Buffer.from(operation.executionsData),
        Buffer.from(operation.progressData),
        operation.operationType,
        operation.state,
        operation.startTime,
        operation.closeTime,
        operation.nextActionTime,
        operation.reason,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, operation.namespaceId);
      return result.rowCount === 1 ? 'created' : 'already-exists';
    });
  }

  async getBatchOperation(namespaceId: string, jobId: string): Promise<BatchOperationRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<BatchOperationRow>(
      'SELECT * FROM batch_operations WHERE namespace_id = $1 AND job_id = $2', [namespaceId, jobId]);
    return result.rows[0] ? batchOperationRecord(result.rows[0]) : undefined;
  }

  async listBatchOperations(namespaceId: string, pageSize: number, offset: number): Promise<BatchOperationRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<BatchOperationRow>(`SELECT * FROM batch_operations
      WHERE namespace_id = $1 ORDER BY start_time DESC, job_id LIMIT $2 OFFSET $3`, [namespaceId, pageSize, offset]);
    return result.rows.map(batchOperationRecord);
  }

  async listBatchOperationPage(
    namespaceId: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): Promise<BatchOperationListPage> {
    this.host.assertStarted();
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
      const result = cursor
        ? await this.host.pool.query<BatchOperationRow>(`SELECT * FROM batch_operations WHERE namespace_id = $1
            AND (start_time < $2 OR (start_time = $2 AND job_id > $3))
            ORDER BY start_time DESC, job_id LIMIT $4`, [namespaceId, cursor.startTime, cursor.jobId, pageSizePerQuery])
        : await this.host.pool.query<BatchOperationRow>(`SELECT * FROM batch_operations WHERE namespace_id = $1
            ORDER BY start_time DESC, job_id LIMIT $2`, [namespaceId, pageSizePerQuery]);
      if (!result.rows.length) break;
      for (const row of result.rows) {
        const rowCursor = { startTime: Number(row.start_time), jobId: row.job_id };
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
      if (hasMore || result.rows.length < pageSizePerQuery) break;
    }
    if (hasMore && !Number.isSafeInteger(nextOffset)) throw new RangeError('Batch operation page offset is invalid');
    return {
      records,
      hasMore,
      nextOffset,
      ...(hasMore && nextCursor ? { nextCursor } : {}),
    };
  }

  async countBatchOperations(namespaceId: string): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM batch_operations WHERE namespace_id = $1', [namespaceId]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async claimDueBatchOperations(now: number, pageSize: number, leaseMs: number): Promise<BatchOperationRecord[]> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<BatchOperationRow & { due_time: string | number }>(`WITH due AS (
        SELECT operations.namespace_id, operations.job_id, operations.next_action_time AS due_time
        FROM batch_operations AS operations
        JOIN namespaces ON namespaces.id = operations.namespace_id
        WHERE operations.state = 1 AND operations.next_action_time IS NOT NULL AND operations.next_action_time <= $1
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $2
        ORDER BY operations.next_action_time, operations.namespace_id, operations.job_id
        LIMIT $3 FOR UPDATE OF operations SKIP LOCKED
      ), claimed AS (
        UPDATE batch_operations AS operations SET next_action_time = $4
        FROM due
        WHERE operations.namespace_id = due.namespace_id AND operations.job_id = due.job_id
          AND operations.state = 1 AND operations.next_action_time <= $1
        RETURNING operations.*
      )
      SELECT claimed.*, due.due_time FROM claimed JOIN due USING (namespace_id, job_id)
      ORDER BY due.due_time, claimed.namespace_id, claimed.job_id`,
      [now, this.host.localClusterName, pageSize, now + leaseMs]);
      for (const namespaceId of new Set(result.rows.map(row => row.namespace_id))) {
        await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      }
      return result.rows.map(batchOperationRecord);
    });
  }

  async updateBatchOperation(operation: BatchOperationRecord, expectedState: number): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, operation.namespaceId);
      const result = await client.query(`UPDATE batch_operations SET request_data = $1, executions_data = $2,
          progress_data = $3, operation_type = $4, state = $5, start_time = $6, close_time = $7,
          next_action_time = $8, reason = $9
        WHERE namespace_id = $10 AND job_id = $11 AND state = $12`, [
        Buffer.from(operation.requestData),
        Buffer.from(operation.executionsData),
        Buffer.from(operation.progressData),
        operation.operationType,
        operation.state,
        operation.startTime,
        operation.closeTime,
        operation.nextActionTime,
        operation.reason,
        operation.namespaceId,
        operation.jobId,
        expectedState,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, operation.namespaceId);
      return result.rowCount === 1;
    });
  }
}
