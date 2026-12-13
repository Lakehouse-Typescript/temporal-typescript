import { types } from 'cassandra-driver';
import type {
  InboundTaskQueueUserDataReplicationOutboxRecord,
  ReplicationOutboxClaimResult,
  ReplicationOutboxRecord,
  WorkflowKey,
} from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { CassandraRowType } from './cassandra-row-types.js';
import { compareStringsOrdinal } from '../string-order.js';

interface CassandraReplicationOutboxPayload {
  formatVersion: 1;
  peerClusterName: string;
  namespaceId: string;
  workflowId: string;
  runId: string;
  revision: number;
  snapshotSequence: number;
  attempts: number;
  availableAt: number;
  leaseUntil: number;
  snapshotJson: string;
  lastError?: string;
}

interface CassandraReplicationOutboxRow {
  task_id: unknown;
  task_data: unknown;
  task_encoding: unknown;
}

interface CassandraReplicationOutboxClaim {
  shardId: number;
  taskId: bigint;
  revision: number;
  payloadBytes: Buffer;
  payload: CassandraReplicationOutboxPayload;
}

export interface CassandraReplicationSnapshotInput {
  peerClusterName: string;
  namespaceId: string;
  workflowId: string;
  runId: string;
  revision: number;
  snapshotSequence: number;
  snapshot: unknown;
  availableAt?: number;
}

export interface CassandraReplicationSnapshotReceipt {
  sourceClusterName: string;
  failoverVersion: number;
  snapshotSequence: number;
}

interface CassandraReplicationSnapshotReceiptRow {
  task_data: unknown;
  task_encoding: unknown;
}

interface CassandraTaskQueueUserDataRow {
  namespace_id: unknown;
  workflow_id: unknown;
  task_data: unknown;
  task_encoding: unknown;
}

interface CassandraInboundTaskQueueUserDataPayload {
  formatVersion: 1;
  revision: number;
  dataBase64: string;
  attempts: number;
  availableAt: number;
  leaseUntil: number;
  lastError?: string;
}

interface CassandraInboundTaskQueueUserDataItem extends InboundTaskQueueUserDataReplicationOutboxRecord {
  availableAt: number;
  leaseUntil: number;
  payload: Buffer;
}

const replicationOutboxRowType = CassandraRowType.replicationOutbox;
const replicationReceiptRowType = CassandraRowType.replicationReceipt;
const taskQueueUserDataSourceRowType = CassandraRowType.taskQueueUserDataSource;
const inboundTaskQueueUserDataRowType = CassandraRowType.inboundTaskQueueUserData;
const replicationOutboxNamespaceId = types.Uuid.fromString('10000000-a000-f000-f000-000000000000');
const replicationOutboxWorkflowId = '__typescript_replication_outbox__';
const replicationOutboxRunId = types.Uuid.fromString('30000000-a000-f000-f000-000000000000');
const replicationReceiptRunId = types.Uuid.fromString('30000000-a000-f000-f000-000000000001');
const taskQueueUserDataSourceRunId = types.Uuid.fromString('30000000-a000-f000-f000-000000000002');
const inboundTaskQueueUserDataRunId = types.Uuid.fromString('30000000-a000-f000-f000-000000000003');
const replicationReceiptWorkflowIdPrefix = '__typescript_replication_receipt__';
const replicationOutboxVisibilityTime = new Date(Date.UTC(2000, 0, 1));
const replicationOutboxEncoding = 'json';
const namespaceOutboxScanConcurrency = 16;

function safeShardId(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new RangeError('Cassandra replication outbox History shard ID must be a positive Cassandra int');
  }
  return value;
}

function safeNumber(value: unknown, field: string, minimum = 0): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum) {
    throw new RangeError(`Cassandra replication outbox ${field} is invalid`);
  }
  return parsed;
}

function safeTime(value: number, field: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || !Number.isFinite(new Date(value).getTime())) {
    throw new RangeError(`Cassandra replication outbox ${field} must be a safe timestamp`);
  }
  return value;
}

function rowKey(shardValue: number, taskIdValue: bigint | string): unknown[] {
  return [
    safeShardId(shardValue),
    replicationOutboxRowType,
    replicationOutboxNamespaceId,
    replicationOutboxWorkflowId,
    replicationOutboxRunId,
    replicationOutboxVisibilityTime,
    cassandraInt64(taskIdValue, 'task ID'),
  ];
}

function receiptRowKey(
  shardValue: number,
  key: WorkflowKey,
  senderClusterName: string,
): unknown[] {
  if (!senderClusterName.trim()) throw new TypeError('Cassandra replication receipt sender must not be empty');
  const identity = Buffer.from(JSON.stringify([key.workflowId, key.runId, senderClusterName]), 'utf8')
    .toString('base64url');
  return [
    safeShardId(shardValue),
    replicationReceiptRowType,
    types.Uuid.fromString(key.namespaceId),
    `${replicationReceiptWorkflowIdPrefix}${identity}`,
    replicationReceiptRunId,
    replicationOutboxVisibilityTime,
    0n,
  ];
}

function taskQueueUserDataRowKey(
  shardValue: number,
  rowType: number,
  namespaceId: string,
  taskQueue: string,
  runId: types.Uuid,
): unknown[] {
  if (!taskQueue.trim()) throw new TypeError('Cassandra task queue user data queue name must not be empty');
  return [
    safeShardId(shardValue),
    rowType,
    types.Uuid.fromString(namespaceId),
    taskQueue,
    runId,
    replicationOutboxVisibilityTime,
    0n,
  ];
}

function taskQueueUserDataPayload(row: CassandraTaskQueueUserDataRow | undefined): {
  payload: Buffer;
  value: Record<string, unknown>;
} | undefined {
  if (!row) return undefined;
  if (row.task_encoding !== replicationOutboxEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra task queue user data row has an unsupported encoding or payload');
  }
  const payload = Buffer.from(row.task_data);
  let decoded: unknown;
  try {
    decoded = JSON.parse(payload.toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra task queue user data row is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra task queue user data payload must be an object');
  }
  return { payload, value: decoded as Record<string, unknown> };
}

function inboundTaskQueueUserDataPayload(
  value: Record<string, unknown>,
  payload: Buffer,
  row: CassandraTaskQueueUserDataRow,
): CassandraInboundTaskQueueUserDataItem {
  const revision = safeNumber(value.revision, 'inbound task queue user data revision', 1);
  const attempts = safeNumber(value.attempts, 'inbound task queue user data attempts');
  const availableAt = safeNumber(value.availableAt, 'inbound task queue user data availability');
  const leaseUntil = safeNumber(value.leaseUntil, 'inbound task queue user data lease');
  const namespaceId = String(row.namespace_id ?? '');
  const taskQueue = String(row.workflow_id ?? '');
  const dataBase64 = value.dataBase64;
  if (value.formatVersion !== 1 || !namespaceId || !taskQueue || typeof dataBase64 !== 'string' ||
    Buffer.from(dataBase64, 'base64').toString('base64') !== dataBase64 || revision < 1 || attempts < 0 ||
    availableAt < 0 || leaseUntil < 0 || typeof value.lastError === 'string' && value.lastError.length > 2_000) {
    throw new TypeError('Cassandra inbound task queue user data payload is invalid');
  }
  return {
    namespaceId,
    taskQueue,
    revision,
    dataBase64,
    attempts,
    availableAt,
    leaseUntil,
    payload,
  };
}

function encodeReceipt(receipt: CassandraReplicationSnapshotReceipt): Buffer {
  if (!receipt.sourceClusterName.trim() || !Number.isSafeInteger(receipt.failoverVersion) ||
    receipt.failoverVersion < 1 || !Number.isSafeInteger(receipt.snapshotSequence) || receipt.snapshotSequence < 0) {
    throw new TypeError('Cassandra replication snapshot receipt is invalid');
  }
  return Buffer.from(JSON.stringify({ formatVersion: 1, ...receipt }), 'utf8');
}

function decodeReceipt(row: CassandraReplicationSnapshotReceiptRow | undefined): {
  receipt: CassandraReplicationSnapshotReceipt;
  payload: Buffer;
} | undefined {
  if (!row) return undefined;
  if (row.task_encoding !== replicationOutboxEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra replication receipt has an unsupported encoding or payload');
  }
  const payload = Buffer.from(row.task_data);
  let value: unknown;
  try {
    value = JSON.parse(payload.toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra replication receipt is invalid JSON', { cause: error });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra replication receipt must be an object');
  }
  const decoded = value as Record<string, unknown>;
  if (decoded.formatVersion !== 1 || typeof decoded.sourceClusterName !== 'string' ||
    !Number.isSafeInteger(decoded.failoverVersion) || Number(decoded.failoverVersion) < 1 ||
    !Number.isSafeInteger(decoded.snapshotSequence) || Number(decoded.snapshotSequence) < 0) {
    throw new TypeError('Cassandra replication receipt fields are invalid');
  }
  return {
    payload,
    receipt: {
      sourceClusterName: decoded.sourceClusterName,
      failoverVersion: Number(decoded.failoverVersion),
      snapshotSequence: Number(decoded.snapshotSequence),
    },
  };
}

function payloadBytes(payload: CassandraReplicationOutboxPayload): Buffer {
  return Buffer.from(JSON.stringify(payload), 'utf8');
}

function decodeRow(row: CassandraReplicationOutboxRow, shardId: number): CassandraReplicationOutboxClaim {
  if (row.task_encoding !== replicationOutboxEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra replication outbox row has an unsupported encoding or payload');
  }
  const taskId = cassandraInt64(row.task_id, 'task ID');
  if (taskId < 1n) throw new RangeError('Cassandra replication outbox task ID must be positive');
  const bytes = Buffer.from(row.task_data);
  let decoded: unknown;
  try {
    decoded = JSON.parse(bytes.toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra replication outbox payload is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra replication outbox payload must be an object');
  }
  const value = decoded as Record<string, unknown>;
  const payload: CassandraReplicationOutboxPayload = {
    formatVersion: 1,
    peerClusterName: typeof value.peerClusterName === 'string' ? value.peerClusterName : '',
    namespaceId: typeof value.namespaceId === 'string' ? value.namespaceId : '',
    workflowId: typeof value.workflowId === 'string' ? value.workflowId : '',
    runId: typeof value.runId === 'string' ? value.runId : '',
    revision: safeNumber(value.revision, 'revision', 1),
    snapshotSequence: safeNumber(value.snapshotSequence, 'snapshot sequence', 1),
    attempts: safeNumber(value.attempts, 'attempt count'),
    availableAt: safeTime(safeNumber(value.availableAt, 'availability time'), 'availability time'),
    leaseUntil: safeTime(safeNumber(value.leaseUntil, 'lease time'), 'lease time'),
    snapshotJson: typeof value.snapshotJson === 'string' ? value.snapshotJson : '',
    ...(typeof value.lastError === 'string' ? { lastError: value.lastError } : {}),
  };
  if (value.formatVersion !== 1 || !payload.peerClusterName || !payload.namespaceId || !payload.workflowId ||
    !payload.runId || !payload.snapshotJson) {
    throw new TypeError('Cassandra replication outbox payload has incomplete fields');
  }
  try {
    JSON.parse(payload.snapshotJson);
  } catch (error) {
    throw new TypeError('Cassandra replication outbox snapshot JSON is invalid', { cause: error });
  }
  return { shardId, taskId, revision: payload.revision, payloadBytes: bytes, payload };
}

function validateInput(input: CassandraReplicationSnapshotInput): CassandraReplicationOutboxPayload {
  if (!input.peerClusterName.trim() || !input.namespaceId.trim() || !input.workflowId.trim() || !input.runId.trim()) {
    throw new TypeError('Cassandra replication snapshot identity fields must not be empty');
  }
  if (!Number.isSafeInteger(input.revision) || input.revision < 1 ||
    !Number.isSafeInteger(input.snapshotSequence) || input.snapshotSequence < 1) {
    throw new RangeError('Cassandra replication snapshot revisions must be positive safe integers');
  }
  const snapshotJson = JSON.stringify(input.snapshot);
  if (snapshotJson === undefined) throw new TypeError('Cassandra replication snapshot is not serializable');
  JSON.parse(snapshotJson);
  return {
    formatVersion: 1,
    peerClusterName: input.peerClusterName.trim(),
    namespaceId: input.namespaceId,
    workflowId: input.workflowId,
    runId: input.runId,
    revision: input.revision,
    snapshotSequence: input.snapshotSequence,
    attempts: 0,
    availableAt: safeTime(input.availableAt ?? Date.now(), 'availability time'),
    leaseUntil: 0,
    snapshotJson,
  };
}

function outboxRowValues(shardId: number, taskId: bigint, payload: CassandraReplicationOutboxPayload): unknown[] {
  return [
    ...rowKey(shardId, taskId),
    payloadBytes(payload),
    replicationOutboxEncoding,
  ];
}

function toRecord(id: number, claim: CassandraReplicationOutboxClaim): ReplicationOutboxRecord {
  return {
    id,
    peerClusterName: claim.payload.peerClusterName,
    namespaceId: claim.payload.namespaceId,
    workflowId: claim.payload.workflowId,
    runId: claim.payload.runId,
    revision: claim.payload.revision,
    snapshotSequence: claim.payload.snapshotSequence,
    attempts: claim.payload.attempts,
    snapshotJson: claim.payload.snapshotJson,
    leaseUntil: claim.payload.leaseUntil,
  };
}

export class CassandraHistoryReplicationOutboxStore {
  private readonly cursors = new Map<number, bigint>();
  private readonly claims = new Map<number, CassandraReplicationOutboxClaim>();
  private nextClaimId = 1;

  constructor(private readonly connection: CassandraConnection) {}

  async getTaskQueueUserDataSourceVersion(
    shardValue: number,
    namespaceId: string,
    taskQueue: string,
  ): Promise<{ sourceVersion: number; payload: Buffer } | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, taskQueueUserDataRowKey(
      shardValue, taskQueueUserDataSourceRowType, namespaceId, taskQueue, taskQueueUserDataSourceRunId,
    ));
    const row = result.rows[0] as unknown as CassandraTaskQueueUserDataRow | undefined;
    const decoded = taskQueueUserDataPayload(row);
    if (!decoded) return undefined;
    const sourceVersion = safeNumber(decoded.value.sourceVersion, 'task queue user data source version');
    if (decoded.value.formatVersion !== 1) throw new TypeError('Cassandra task queue user data source version is unsupported');
    return { sourceVersion, payload: decoded.payload };
  }

  taskQueueUserDataSourceStatement(
    shardValue: number,
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    expectedPayload?: Uint8Array,
  ): CassandraStatement {
    if (!Number.isSafeInteger(sourceVersion) || sourceVersion < 0) {
      throw new RangeError('Cassandra task queue user data source version is invalid');
    }
    const key = taskQueueUserDataRowKey(
      shardValue, taskQueueUserDataSourceRowType, namespaceId, taskQueue, taskQueueUserDataSourceRunId,
    );
    const payload = Buffer.from(JSON.stringify({ formatVersion: 1, sourceVersion }), 'utf8');
    return expectedPayload === undefined ? {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [...key, payload, replicationOutboxEncoding],
    } : {
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [payload, replicationOutboxEncoding, ...key, Buffer.from(expectedPayload), replicationOutboxEncoding],
    };
  }

  async getInboundTaskQueueUserData(
    shardValue: number,
    namespaceId: string,
    taskQueue: string,
  ): Promise<CassandraInboundTaskQueueUserDataItem | undefined> {
    const result = await this.connection.execute(`SELECT namespace_id, workflow_id, task_data, task_encoding
      FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`, taskQueueUserDataRowKey(
      shardValue, inboundTaskQueueUserDataRowType, namespaceId, taskQueue, inboundTaskQueueUserDataRunId,
    ));
    const row = result.rows[0] as unknown as CassandraTaskQueueUserDataRow | undefined;
    const decoded = taskQueueUserDataPayload(row);
    return decoded ? inboundTaskQueueUserDataPayload(decoded.value, decoded.payload, row!) : undefined;
  }

  inboundTaskQueueUserDataStatement(
    shardValue: number,
    namespaceId: string,
    taskQueue: string,
    dataBase64: string,
    availableAt: number,
    expectedPayload?: Uint8Array,
  ): CassandraStatement {
    if (!taskQueue.trim() || Buffer.from(dataBase64, 'base64').toString('base64') !== dataBase64) {
      throw new TypeError('Cassandra inbound task queue user data identity or payload is invalid');
    }
    const key = taskQueueUserDataRowKey(
      shardValue, inboundTaskQueueUserDataRowType, namespaceId, taskQueue, inboundTaskQueueUserDataRunId,
    );
    const current = expectedPayload === undefined ? undefined : taskQueueUserDataPayload({
      namespace_id: namespaceId,
      workflow_id: taskQueue,
      task_data: Buffer.from(expectedPayload),
      task_encoding: replicationOutboxEncoding,
    });
    const previousRevision = current
      ? safeNumber(current.value.revision, 'inbound task queue user data revision', 1) : 0;
    if (previousRevision >= Number.MAX_SAFE_INTEGER) throw new RangeError('Cassandra inbound task queue user data revision is exhausted');
    const payload = Buffer.from(JSON.stringify({
      formatVersion: 1,
      revision: previousRevision + 1,
      dataBase64,
      attempts: 0,
      availableAt: safeTime(availableAt, 'inbound task queue user data availability'),
      leaseUntil: 0,
    } satisfies CassandraInboundTaskQueueUserDataPayload), 'utf8');
    return expectedPayload === undefined ? {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [...key, payload, replicationOutboxEncoding],
    } : {
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [payload, replicationOutboxEncoding, ...key, Buffer.from(expectedPayload), replicationOutboxEncoding],
    };
  }

  async listInboundTaskQueueUserData(
    shardValue: number,
    nowValue: number,
    limit: number,
  ): Promise<CassandraInboundTaskQueueUserDataItem[]> {
    const shardId = safeShardId(shardValue);
    const now = safeTime(nowValue, 'inbound task queue user data claim time');
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError('Cassandra inbound task queue user data limit is invalid');
    // The lane is clustered by namespace and task queue, not by availability: the earliest-due rows can sit on
    // any page, so the whole lane is read, keeping only the earliest `bound` due rows between pages.
    const bound = Math.min(500, limit);
    const byAvailability = (left: CassandraInboundTaskQueueUserDataItem, right: CassandraInboundTaskQueueUserDataItem) =>
      left.availableAt - right.availableAt || compareStringsOrdinal(left.namespaceId, right.namespaceId) ||
      compareStringsOrdinal(left.taskQueue, right.taskQueue);
    let due: CassandraInboundTaskQueueUserDataItem[] = [];
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT namespace_id, workflow_id, task_data, task_encoding
        FROM executions WHERE shard_id = ? AND type = ?`, [shardId, inboundTaskQueueUserDataRowType], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows as unknown as CassandraTaskQueueUserDataRow[]) {
        const decoded = taskQueueUserDataPayload(row)!;
        const item = inboundTaskQueueUserDataPayload(decoded.value, decoded.payload, row);
        if (item.availableAt <= now && item.leaseUntil <= now) due.push(item);
      }
      if (due.length > bound) due = due.sort(byAvailability).slice(0, bound);
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return due.sort(byAvailability).slice(0, bound);
  }

  inboundTaskQueueUserDataLeaseStatement(
    shardValue: number,
    item: CassandraInboundTaskQueueUserDataItem,
    leaseUntilValue: number,
  ): CassandraStatement {
    const key = taskQueueUserDataRowKey(
      shardValue, inboundTaskQueueUserDataRowType, item.namespaceId, item.taskQueue, inboundTaskQueueUserDataRunId,
    );
    const payload = Buffer.from(JSON.stringify({
      formatVersion: 1,
      revision: item.revision,
      dataBase64: item.dataBase64,
      attempts: item.attempts,
      availableAt: item.availableAt,
      leaseUntil: safeTime(leaseUntilValue, 'inbound task queue user data lease expiration'),
    } satisfies CassandraInboundTaskQueueUserDataPayload), 'utf8');
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [payload, replicationOutboxEncoding, ...key, item.payload, replicationOutboxEncoding],
    };
  }

  inboundTaskQueueUserDataCompleteStatement(
    shardValue: number,
    item: CassandraInboundTaskQueueUserDataItem,
  ): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
      parameters: [
        ...taskQueueUserDataRowKey(shardValue, inboundTaskQueueUserDataRowType,
          item.namespaceId, item.taskQueue, inboundTaskQueueUserDataRunId),
        item.payload,
        replicationOutboxEncoding,
      ],
    };
  }

  inboundTaskQueueUserDataRetryStatement(
    shardValue: number,
    item: CassandraInboundTaskQueueUserDataItem,
    availableAtValue: number,
    error: string,
  ): CassandraStatement {
    if (item.attempts >= Number.MAX_SAFE_INTEGER) throw new RangeError('Cassandra inbound task queue retry count is exhausted');
    const payload = Buffer.from(JSON.stringify({
      formatVersion: 1,
      revision: item.revision,
      dataBase64: item.dataBase64,
      attempts: item.attempts + 1,
      availableAt: safeTime(availableAtValue, 'inbound task queue user data retry time'),
      leaseUntil: 0,
      lastError: error.slice(0, 2_000),
    } satisfies CassandraInboundTaskQueueUserDataPayload), 'utf8');
    const key = taskQueueUserDataRowKey(
      shardValue, inboundTaskQueueUserDataRowType, item.namespaceId, item.taskQueue, inboundTaskQueueUserDataRunId,
    );
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [payload, replicationOutboxEncoding, ...key, item.payload, replicationOutboxEncoding],
    };
  }

  async getSnapshotReceipt(
    shardValue: number,
    key: WorkflowKey,
    senderClusterName: string,
  ): Promise<{ receipt: CassandraReplicationSnapshotReceipt; payload: Buffer } | undefined> {
    const row = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, receiptRowKey(shardValue, key, senderClusterName));
    return decodeReceipt(row.rows[0] as unknown as CassandraReplicationSnapshotReceiptRow | undefined);
  }

  snapshotReceiptStatement(
    shardValue: number,
    key: WorkflowKey,
    receipt: CassandraReplicationSnapshotReceipt,
    expectedPayload?: Uint8Array,
  ): CassandraStatement {
    const rowKeyValues = receiptRowKey(shardValue, key, receipt.sourceClusterName);
    const payload = encodeReceipt(receipt);
    return expectedPayload === undefined ? {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [...rowKeyValues, payload, replicationOutboxEncoding],
    } : {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
      parameters: [payload, replicationOutboxEncoding, ...rowKeyValues,
        Buffer.from(expectedPayload), replicationOutboxEncoding],
    };
  }

  insertStatement(
    shardValue: number,
    taskIdValue: bigint,
    input: CassandraReplicationSnapshotInput,
  ): CassandraStatement {
    const shardId = safeShardId(shardValue);
    const taskId = cassandraInt64(taskIdValue, 'task ID');
    if (taskId < 1n) throw new RangeError('Cassandra replication outbox task ID must be positive');
    const payload = validateInput(input);
    const values = outboxRowValues(shardId, taskId, payload);
    return {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: values,
    };
  }

  async hasPendingForNamespace(
    namespaceIdValue: string,
    historyShardCount: number,
    namespaceSnapshotOnly = false,
  ): Promise<boolean> {
    const namespaceId = types.Uuid.fromString(namespaceIdValue).toString();
    if (!Number.isSafeInteger(historyShardCount) || historyShardCount < 1) {
      throw new RangeError('Cassandra replication outbox History shard count is invalid');
    }
    const hasPendingOnShard = async (shardId: number): Promise<boolean> => {
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ?`, rowKey(shardId, 0n).slice(0, 6), {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        for (const row of page.rows as unknown as CassandraReplicationOutboxRow[]) {
          const payload = decodeRow(row, shardId).payload;
          const isNamespaceSnapshot = payload.workflowId === '__namespace__' &&
            payload.runId === '00000000-0000-0000-0000-000000000000';
          if (payload.namespaceId === namespaceId &&
            (!namespaceSnapshotOnly || isNamespaceSnapshot)) return true;
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
      return false;
    };
    for (let firstShard = 1; firstShard <= historyShardCount; firstShard += namespaceOutboxScanConcurrency) {
      const shardIds = Array.from({ length: Math.min(namespaceOutboxScanConcurrency, historyShardCount - firstShard + 1) },
        (_, index) => firstShard + index);
      const results = await Promise.allSettled(shardIds.map(hasPendingOnShard));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        if (result.value) return true;
      }
    }
    return false;
  }

  hasPendingNamespaceSnapshot(namespaceId: string, historyShardCount: number): Promise<boolean> {
    return this.hasPendingForNamespace(namespaceId, historyShardCount, true);
  }

  async claim(
    shardValue: number,
    rangeId: bigint,
    nowValue: number,
    leaseMsValue: number,
  ): Promise<ReplicationOutboxClaimResult> {
    const shardId = safeShardId(shardValue);
    const now = safeTime(nowValue, 'claim time');
    if (!Number.isSafeInteger(leaseMsValue) || leaseMsValue < 1) {
      throw new RangeError('Cassandra replication outbox lease duration must be positive');
    }
    const cursor = this.cursors.get(shardId) ?? 0n;
    const result = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id > ? LIMIT 100`, [
      ...rowKey(shardId, 1n).slice(0, 6),
      cassandraInt64(cursor, 'task cursor'),
    ], { fetchSize: 100 });
    const rows = result.rows as unknown as CassandraReplicationOutboxRow[];
    if (!rows.length) {
      this.cursors.set(shardId, 0n);
      return { failures: 0 };
    }
    let lastTaskId = cursor;
    let failures = 0;
    for (const row of rows) {
      const taskId = cassandraInt64(row.task_id, 'task ID');
      lastTaskId = taskId;
      let item: CassandraReplicationOutboxClaim;
      try {
        item = decodeRow(row, shardId);
      } catch (error) {
        failures += 1;
        console.error(JSON.stringify({
          level: 'error',
          component: 'cassandra-history-replication-outbox',
          message: 'Replication outbox row could not be decoded',
          shardId,
          taskId: taskId.toString(),
          error: error instanceof Error ? { name: error.name, message: error.message } : String(error),
        }));
        continue;
      }
      if (item.payload.availableAt > now || item.payload.leaseUntil > now) continue;
      const leasePayload: CassandraReplicationOutboxPayload = {
        ...item.payload,
        leaseUntil: safeTime(now + leaseMsValue, 'lease expiration'),
      };
      const leaseBytes = payloadBytes(leasePayload);
      const applied = await commitCassandraHistoryShardBatch(this.connection, shardId, rangeId, [{
        query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
          AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
          IF task_data = ? AND task_encoding = ?`,
        parameters: [leaseBytes, replicationOutboxEncoding, ...rowKey(shardId, item.taskId),
          item.payloadBytes, replicationOutboxEncoding],
      }]);
      if (!applied) continue;
      const claimed: CassandraReplicationOutboxClaim = {
        ...item,
        payloadBytes: leaseBytes,
        payload: leasePayload,
      };
      const id = this.allocateClaimId();
      this.claims.set(id, claimed);
      this.cursors.set(shardId, lastTaskId);
      return { item: toRecord(id, claimed), failures };
    }
    this.cursors.set(shardId, lastTaskId);
    if (rows.length < 100) this.cursors.set(shardId, 0n);
    return { failures };
  }

  async complete(
    id: number,
    revision: number,
    leaseUntil: number,
    rangeIdForShard: (shardId: number) => Promise<bigint>,
  ): Promise<boolean> {
    const claim = this.claims.get(id);
    if (!claim || claim.revision !== revision || claim.payload.leaseUntil !== leaseUntil) return false;
    const rangeId = await rangeIdForShard(claim.shardId);
    const applied = await commitCassandraHistoryShardBatch(this.connection, claim.shardId, rangeId, [{
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
      parameters: [...rowKey(claim.shardId, claim.taskId), claim.payloadBytes, replicationOutboxEncoding],
    }]);
    this.claims.delete(id);
    return applied;
  }

  async retry(
    id: number,
    revision: number,
    leaseUntil: number,
    availableAtValue: number,
    error: string,
    rangeIdForShard: (shardId: number) => Promise<bigint>,
  ): Promise<boolean> {
    const claim = this.claims.get(id);
    if (!claim || claim.revision !== revision || claim.payload.leaseUntil !== leaseUntil) return false;
    const availableAt = safeTime(availableAtValue, 'retry time');
    const attempts = safeNumber(claim.payload.attempts + 1, 'attempt count');
    const retryPayload: CassandraReplicationOutboxPayload = {
      ...claim.payload,
      attempts,
      availableAt,
      leaseUntil: 0,
      lastError: error.slice(0, 2_000),
    };
    const retryBytes = payloadBytes(retryPayload);
    const rangeId = await rangeIdForShard(claim.shardId);
    const applied = await commitCassandraHistoryShardBatch(this.connection, claim.shardId, rangeId, [{
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [retryBytes, replicationOutboxEncoding, ...rowKey(claim.shardId, claim.taskId),
        claim.payloadBytes, replicationOutboxEncoding],
    }]);
    this.claims.delete(id);
    return applied;
  }

  private allocateClaimId(): number {
    for (;;) {
      const id = this.nextClaimId;
      this.nextClaimId = id >= Number.MAX_SAFE_INTEGER ? 1 : id + 1;
      if (!this.claims.has(id)) return id;
    }
  }
}
