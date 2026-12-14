import { types } from 'cassandra-driver';
import { requireSafeInteger, requireCassandraShardId } from './cassandra-shared.js';
import {
  parseMatchingTaskSnapshotCursor,
  UndeliverableMatchingSnapshotError,
  type MatchingTaskSnapshot,
} from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { CassandraRowType } from './cassandra-row-types.js';
import { retryDelayMsWithJitter } from './retry-backoff.js';

export interface CassandraHistoryMatchingOutboxResult {
  processed: number;
  failures: number;
  scanned: number;
  nextTaskId: bigint;
  exhausted: boolean;
}

export type CassandraHistoryMatchingOutboxDispatcher = (snapshot: MatchingTaskSnapshot) => Promise<void>;

interface CassandraHistoryMatchingOutboxPayload {
  formatVersion: 1;
  revision: number;
  sentRevision: number;
  availableAt: number;
  attempts: number;
  lastError?: string;
  snapshot: MatchingTaskSnapshot;
}

interface CassandraHistoryMatchingOutboxRow {
  task_id: unknown;
  task_data: unknown;
  task_encoding: unknown;
}

interface CassandraHistoryMatchingOutboxItem {
  taskId: bigint;
  payloadBytes: Buffer;
  payload: CassandraHistoryMatchingOutboxPayload;
}

// The type is outside Temporal's task-category range; all outbox rows live in the History shard partition.
const matchingOutboxRowType = CassandraRowType.matchingOutbox;
const matchingOutboxNamespaceId = types.Uuid.fromString('10000000-9000-f000-f000-000000000000');
const matchingOutboxWorkflowId = '__typescript_matching_snapshot_outbox__';
const matchingOutboxRunId = types.Uuid.fromString('30000000-9000-f000-f000-000000000000');
const matchingOutboxVisibilityTime = new Date(Date.UTC(2000, 0, 1));
const matchingOutboxEncoding = 'json';

function positiveShardId(value: number): number {
  return requireCassandraShardId(value, 'Cassandra History Matching outbox shard ID must be a positive Cassandra int');
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra History Matching outbox ${field} is outside the safe integer range`);
}

function payloadBytes(payload: CassandraHistoryMatchingOutboxPayload): Buffer {
  return Buffer.from(JSON.stringify(payload), 'utf8');
}

function parsePayload(
  row: CassandraHistoryMatchingOutboxRow,
  shardId: number,
): CassandraHistoryMatchingOutboxItem {
  if (typeof row.task_encoding !== 'string' || row.task_encoding !== matchingOutboxEncoding ||
    !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra History Matching outbox row has an unsupported encoding or payload');
  }
  const taskId = cassandraInt64(row.task_id, 'Matching outbox task ID');
  if (taskId < 1n) throw new RangeError('Cassandra History Matching outbox task ID must be positive');
  const bytes = Buffer.from(row.task_data);
  let decoded: unknown;
  try {
    decoded = JSON.parse(bytes.toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra History Matching outbox payload is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra History Matching outbox payload is invalid');
  }
  const payload = decoded as CassandraHistoryMatchingOutboxPayload;
  const revision = safeNumber(payload.revision, 'snapshot revision');
  const sentRevision = payload.sentRevision === undefined
    ? 0 : safeNumber(payload.sentRevision, 'sent snapshot revision');
  const attempts = safeNumber(payload.attempts, 'retry count');
  const availableAt = safeNumber(payload.availableAt, 'availability time');
  const snapshot = payload.snapshot;
  if (payload.formatVersion !== 1 || revision < 1 || sentRevision < 0 || sentRevision > revision ||
    attempts < 0 || availableAt < 0 ||
    !snapshot || typeof snapshot !== 'object' || snapshot.historyShardId !== shardId ||
    snapshot.revision !== revision || snapshot.temporalTaskId !== taskId.toString()) {
    throw new TypeError('Cassandra History Matching outbox payload does not match its row key or shard');
  }
  payload.sentRevision = sentRevision;
  return { taskId, payloadBytes: bytes, payload };
}

function failureMessage(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error);
  return message.slice(0, 2_000);
}

function outboxRowKey(shardId: number, taskId: bigint): unknown[] {
  return [
    shardId,
    matchingOutboxRowType,
    matchingOutboxNamespaceId,
    matchingOutboxWorkflowId,
    matchingOutboxRunId,
    matchingOutboxVisibilityTime,
    taskId,
  ];
}

/** Stores Matching projection work in reserved rows of the History shard partition. */
export class CassandraHistoryMatchingOutboxStore {
  constructor(private readonly connection: CassandraConnection) {}

  statements(shard: number, snapshots: readonly MatchingTaskSnapshot[]): CassandraStatement[] {
    const safeShard = positiveShardId(shard);
    const latestByTaskId = new Map<string, MatchingTaskSnapshot>();
    for (const snapshot of snapshots) {
      if (!snapshot || !snapshot.id || !Number.isSafeInteger(snapshot.revision) || snapshot.revision < 1 ||
        snapshot.historyShardId !== safeShard || !snapshot.temporalTaskId ||
        !/^[1-9][0-9]*$/.test(snapshot.temporalTaskId)) {
        throw new TypeError('Cassandra History Matching outbox snapshot is incomplete or belongs to another shard');
      }
      const taskId = cassandraInt64(snapshot.temporalTaskId, 'Temporal task ID');
      if (taskId < 1n) throw new RangeError('Cassandra History Matching outbox task ID must be positive');
      const existing = latestByTaskId.get(taskId.toString());
      if (!existing || existing.revision < snapshot.revision) latestByTaskId.set(taskId.toString(), snapshot);
    }
    return [...latestByTaskId.values()].map(snapshot => {
      const taskId = cassandraInt64(snapshot.temporalTaskId, 'Temporal task ID');
      const payload = payloadBytes({
        formatVersion: 1,
        revision: snapshot.revision,
        sentRevision: 0,
        availableAt: Date.now(),
        attempts: 0,
        snapshot,
      });
      return {
        query: `INSERT INTO executions(
          shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        parameters: [
          ...outboxRowKey(safeShard, taskId),
          payload,
          matchingOutboxEncoding,
        ],
      };
    });
  }

  async listSnapshots(
    shardValue: number,
    afterTaskId: string,
    limit: number,
  ): Promise<MatchingTaskSnapshot[]> {
    const shardId = positiveShardId(shardValue);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 5_000) {
      throw new RangeError('Cassandra History Matching snapshot page size must be between 1 and 5000');
    }
    const cursor = parseMatchingTaskSnapshotCursor(afterTaskId);
    if (afterTaskId && !cursor) throw new TypeError('Cassandra History Matching snapshot cursor is invalid');
    const minimumTaskId = cursor?.temporalTaskId ?? '1';
    const page = await this.connection.execute(
      `SELECT task_id, task_data, task_encoding FROM executions WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id >= ?`,
      [
        shardId,
        matchingOutboxRowType,
        matchingOutboxNamespaceId,
        matchingOutboxWorkflowId,
        matchingOutboxRunId,
        matchingOutboxVisibilityTime,
        cassandraInt64(minimumTaskId, 'Matching snapshot cursor task ID'),
      ],
      { fetchSize: limit + 1 },
    );
    const snapshots = (page.rows as unknown as CassandraHistoryMatchingOutboxRow[])
      .map(row => parsePayload(row, shardId))
      .filter(item => {
        if (!cursor) return true;
        if (item.taskId !== BigInt(cursor.temporalTaskId)) return item.taskId > BigInt(cursor.temporalTaskId);
        return item.payload.snapshot.id > cursor.taskId;
      })
      .sort((left, right) => left.taskId < right.taskId ? -1 : left.taskId > right.taskId ? 1 :
        left.payload.snapshot.id < right.payload.snapshot.id ? -1 :
          left.payload.snapshot.id > right.payload.snapshot.id ? 1 : 0)
      .slice(0, limit)
      .map(item => item.payload.snapshot);
    return snapshots;
  }

  async hasCompletedSnapshot(shardValue: number, temporalTaskIdValue: bigint | string): Promise<boolean> {
    const shardId = positiveShardId(shardValue);
    const taskId = cassandraInt64(temporalTaskIdValue, 'Temporal task ID');
    if (taskId < 1n) throw new RangeError('Cassandra Temporal task ID must be positive');
    const result = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, outboxRowKey(shardId, taskId));
    const row = result.rows[0] as unknown as CassandraHistoryMatchingOutboxRow | undefined;
    if (!row) return false;
    return parsePayload(row, shardId).payload.snapshot.state === 'completed';
  }

  async hasNewerSnapshot(
    shardValue: number,
    temporalTaskIdValue: bigint | string,
    revision: number,
  ): Promise<boolean> {
    const shardId = positiveShardId(shardValue);
    const taskId = cassandraInt64(temporalTaskIdValue, 'Temporal task ID');
    if (taskId < 1n || !Number.isSafeInteger(revision) || revision < 1) {
      throw new RangeError('Cassandra Temporal task snapshot revision is invalid');
    }
    const result = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, outboxRowKey(shardId, taskId));
    const row = result.rows[0] as unknown as CassandraHistoryMatchingOutboxRow | undefined;
    if (!row) return false;
    return parsePayload(row, shardId).payload.snapshot.revision > revision;
  }

  async processShard(
    shardIdValue: number,
    rangeId: bigint,
    now: number,
    limit: number,
    dispatch: CassandraHistoryMatchingOutboxDispatcher,
    afterTaskId = 0n,
  ): Promise<CassandraHistoryMatchingOutboxResult> {
    const shardId = positiveShardId(shardIdValue);
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isFinite(new Date(now).getTime()) ||
      !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra History Matching outbox processing time and limit are invalid');
    }
    const cursorTaskId = cassandraInt64(afterTaskId, 'Matching outbox cursor task ID');
    if (cursorTaskId < 0n) throw new RangeError('Cassandra Matching outbox cursor task ID cannot be negative');
    const pageSize = Math.min(100, limit);
    const page = await this.connection.execute(
      `SELECT task_id, task_data, task_encoding FROM executions WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id > ? LIMIT ?`,
      [
        shardId,
        matchingOutboxRowType,
        matchingOutboxNamespaceId,
        matchingOutboxWorkflowId,
        matchingOutboxRunId,
        matchingOutboxVisibilityTime,
        cursorTaskId,
        pageSize,
      ],
      { fetchSize: pageSize },
    );
    const rows = page.rows as unknown as CassandraHistoryMatchingOutboxRow[];
    const result: CassandraHistoryMatchingOutboxResult = {
      processed: 0,
      failures: 0,
      scanned: rows.length,
      nextTaskId: cursorTaskId,
      exhausted: rows.length < pageSize,
    };
    for (const row of rows) {
      const taskId = cassandraInt64(row.task_id, 'Matching outbox task ID');
      result.nextTaskId = taskId;
      let item: CassandraHistoryMatchingOutboxItem;
      try {
        item = parsePayload(row, shardId);
      } catch (error) {
        result.failures += 1;
        console.error(JSON.stringify({
          level: 'error',
          component: 'cassandra-history-matching-outbox',
          message: 'Matching snapshot outbox row could not be decoded',
          shardId,
          taskId: taskId.toString(),
          error: error instanceof Error ? { name: error.name, message: error.message } : String(error),
        }));
        continue;
      }
      if (item.payload.sentRevision >= item.payload.revision || item.payload.availableAt > now) continue;
      try {
        await dispatch(item.payload.snapshot);
        const { lastError: _lastError, ...payloadWithoutLastError } = item.payload;
        const sentPayloadBytes = payloadBytes({
          ...payloadWithoutLastError,
          sentRevision: item.payload.revision,
          attempts: 0,
        });
        const sent = await commitCassandraHistoryShardBatch(this.connection, shardId, rangeId, [{
          query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
            AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
            IF task_data = ? AND task_encoding = ?`,
          parameters: [
            sentPayloadBytes,
            matchingOutboxEncoding,
            ...outboxRowKey(shardId, item.taskId),
            item.payloadBytes,
            matchingOutboxEncoding,
          ],
        }]);
        if (sent) result.processed += 1;
      } catch (error) {
        const undeliverable = error instanceof UndeliverableMatchingSnapshotError;
        const attempts = Math.min(2_147_483_647, item.payload.attempts + 1);
        // A revision Matching rejected as invalid is retired with its error; a later change writes a new revision.
        const retryPayload = payloadBytes(undeliverable
          ? { ...item.payload, sentRevision: item.payload.revision, attempts, lastError: failureMessage(error) }
          : {
            ...item.payload,
            attempts,
            availableAt: now + retryDelayMsWithJitter(attempts - 1, {
              initialIntervalMs: 1_000,
              maximumDelayMs: 300_000,
            }),
            lastError: failureMessage(error),
          });
        if (undeliverable) {
          console.error(`Matching rejected task ${item.payload.snapshot.id} revision ${item.payload.revision}; ` +
            'it will not be retried', error);
        }
        await commitCassandraHistoryShardBatch(this.connection, shardId, rangeId, [{
          query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
            AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
            IF task_data = ? AND task_encoding = ?`,
          parameters: [
            retryPayload,
            matchingOutboxEncoding,
            ...outboxRowKey(shardId, item.taskId),
            item.payloadBytes,
            matchingOutboxEncoding,
          ],
        }]);
        result.failures += 1;
      }
    }
    return result;
  }
}
