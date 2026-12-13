import { types } from 'cassandra-driver';
import { copyCassandraBlob, requireSafeInteger, requireCassandraShardId } from './cassandra-shared.js';
import type { WorkflowKey } from '../domain.js';
import type { WorkflowQueryRecord } from './store.js';
import { compareStringsOrdinal } from '../string-order.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { CASSANDRA_WORKFLOW_QUERY_ENCODING, CassandraRowType, cassandraForeignRowEncodings } from './cassandra-row-types.js';

export interface CassandraStoredWorkflowQuery extends WorkflowQueryRecord {
  historyShardId: number;
  namespaceId: string;
  workflowId: string;
  runId: string;
  taskQueue: string;
  createdAt: number;
  outboxTaskId: bigint;
}

export interface CassandraWorkflowQueryOutboxResult {
  processed: number;
  failures: number;
  scanned: number;
}

interface CassandraWorkflowQueryRow {
  query_id: unknown;
  history_shard_id: unknown;
  namespace_id: unknown;
  workflow_id: unknown;
  run_id: unknown;
  task_queue: unknown;
  query_data: unknown;
  result_data: unknown;
  state: unknown;
  expires_at: unknown;
  created_at: unknown;
  outbox_task_id: unknown;
}

interface CassandraWorkflowQueryOutboxRow {
  namespace_id: unknown;
  workflow_id: unknown;
  run_id: unknown;
  visibility_ts: unknown;
  task_id: unknown;
  task_data: unknown;
  task_encoding: unknown;
}

interface CassandraWorkflowQueryStateRow {
  task_data: unknown;
  task_encoding: unknown;
}

interface CassandraWorkflowQueryOutboxPayload {
  formatVersion: 1;
  queryId: string;
  state: 'completed' | 'expired';
  resultDataBase64?: string;
  createdAt: number;
}

interface CassandraWorkflowQueryStatePayload {
  formatVersion: 1;
  queryId: string;
  state: 'pending' | 'completed' | 'expired';
  resultDataBase64?: string;
  createdAt: number;
}

interface CassandraWorkflowQueryOutboxItem extends CassandraWorkflowQueryOutboxPayload {
  /** The row type the item was read from: the current outbox type or the legacy one it drains. */
  rowType: number;
  historyShardId: number;
  namespaceId: string;
  workflowId: string;
  runId: string;
  outboxTaskId: bigint;
  payloadBytes: Buffer;
}

// Terminal outbox rows are written under their own row type. Rows written before it existed sit
// under the legacy type shared with Activity pause rows (see cassandra-row-types.ts); they are still
// read and delivered, and pause rows there are recognized by their encoding and skipped.
const workflowQueryOutboxType = CassandraRowType.workflowQueryOutboxV2;
const legacyWorkflowQueryOutboxType = CassandraRowType.workflowQueryOutbox;
const workflowQueryOutboxTypes = [workflowQueryOutboxType, legacyWorkflowQueryOutboxType] as const;
const foreignOutboxEncodings = new Map<number, ReadonlySet<string>>([
  [workflowQueryOutboxType, cassandraForeignRowEncodings('workflowQueryOutboxV2')],
  [legacyWorkflowQueryOutboxType, cassandraForeignRowEncodings('workflowQueryOutbox')],
]);

function isForeignOutboxRow(rowType: number, row: { task_encoding: unknown }): boolean {
  return foreignOutboxEncodings.get(rowType)?.has(String(row.task_encoding)) === true;
}
const workflowQueryStateType = CassandraRowType.workflowQueryState;
const workflowQueryOutboxVisibilityTime = new Date(Date.UTC(2000, 0, 1));
const workflowQueryOutboxEncoding = CASSANDRA_WORKFLOW_QUERY_ENCODING;
const workflowQueryNamespaceBucketCount = 64;
const workflowQueryListLookupChunkSize = 32;
const workflowQueryListReadConcurrency = 8;

/** Stable bucket of a query ID in ts_workflow_queries_by_namespace_bucket (FNV-1a). */
export function workflowQueryNamespaceBucket(queryId: string): number {
  let hash = 0x811c9dc5;
  for (const byte of Buffer.from(queryId, 'utf8')) {
    hash ^= byte;
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash % workflowQueryNamespaceBucketCount;
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Workflow Query ${field} is outside the safe integer range`);
}

function uuidString(value: unknown, field: string): string {
  if (typeof value === 'string') {
    try {
      return types.Uuid.fromString(value).toString();
    } catch {
      throw new TypeError(`Cassandra Workflow Query ${field} is not a UUID`);
    }
  }
  if (value instanceof types.Uuid) return value.toString();
  throw new TypeError(`Cassandra Workflow Query ${field} is not a UUID`);
}

function bytes(value: unknown, field: string): Uint8Array {
  return copyCassandraBlob(value, `Cassandra Workflow Query ${field} is not a blob`);
}

function positiveShardId(value: number): number {
  return requireCassandraShardId(value, 'Cassandra Workflow Query History shard ID must be a positive Cassandra int');
}

function queryRecord(row: CassandraWorkflowQueryRow): CassandraStoredWorkflowQuery {
  const queryId = row.query_id;
  const workflowId = row.workflow_id;
  const taskQueue = row.task_queue;
  const state = row.state;
  if (typeof queryId !== 'string' || !queryId || typeof workflowId !== 'string' ||
    typeof taskQueue !== 'string' ||
    state !== 'pending' && state !== 'completed' && state !== 'expired') {
    throw new TypeError('Cassandra Workflow Query row has invalid identity, task queue, or state');
  }
  const resultData = row.result_data === null || row.result_data === undefined
    ? undefined : bytes(row.result_data, 'result data');
  const historyShardId = positiveShardId(safeNumber(row.history_shard_id, 'History shard ID'));
  const outboxTaskId = cassandraInt64(row.outbox_task_id, 'outbox task ID');
  if (outboxTaskId < 1n) throw new RangeError('Cassandra Workflow Query outbox task ID must be positive');
  return {
    queryId,
    queryData: bytes(row.query_data, 'query data'),
    ...(resultData === undefined ? {} : { resultData }),
    state,
    expiresAt: safeNumber(row.expires_at, 'expiration time'),
    historyShardId,
    namespaceId: uuidString(row.namespace_id, 'namespace ID'),
    workflowId,
    runId: uuidString(row.run_id, 'run ID'),
    taskQueue,
    createdAt: safeNumber(row.created_at, 'creation time'),
    outboxTaskId,
  };
}

function queryOutboxKey(record: Pick<CassandraStoredWorkflowQuery,
  'historyShardId' | 'namespaceId' | 'workflowId' | 'runId' | 'outboxTaskId'>, rowType: number = workflowQueryOutboxType): unknown[] {
  return [
    positiveShardId(record.historyShardId),
    rowType,
    types.Uuid.fromString(record.namespaceId),
    record.workflowId,
    types.Uuid.fromString(record.runId),
    workflowQueryOutboxVisibilityTime,
    cassandraInt64(record.outboxTaskId, 'outbox task ID'),
  ];
}

function queryStateKey(record: Pick<CassandraStoredWorkflowQuery,
  'historyShardId' | 'namespaceId' | 'workflowId' | 'runId' | 'outboxTaskId'>): unknown[] {
  return [
    positiveShardId(record.historyShardId),
    workflowQueryStateType,
    types.Uuid.fromString(record.namespaceId),
    record.workflowId,
    types.Uuid.fromString(record.runId),
    workflowQueryOutboxVisibilityTime,
    cassandraInt64(record.outboxTaskId, 'query state task ID'),
  ];
}

function queryStatePayload(
  record: Pick<CassandraStoredWorkflowQuery, 'queryId' | 'createdAt'>,
  state: CassandraWorkflowQueryStatePayload['state'],
  resultData?: Uint8Array,
): Buffer {
  return Buffer.from(JSON.stringify({
    formatVersion: 1,
    queryId: record.queryId,
    state,
    ...(resultData === undefined ? {} : { resultDataBase64: Buffer.from(resultData).toString('base64') }),
    createdAt: record.createdAt,
  } satisfies CassandraWorkflowQueryStatePayload), 'utf8');
}

function parseStatePayload(
  row: CassandraWorkflowQueryStateRow,
  record: CassandraStoredWorkflowQuery,
): CassandraWorkflowQueryStatePayload {
  if (row.task_encoding !== workflowQueryOutboxEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra Workflow Query state row has an invalid encoding or payload');
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.from(row.task_data).toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Workflow Query state payload is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Workflow Query state payload is invalid');
  }
  const payload = decoded as CassandraWorkflowQueryStatePayload;
  if (payload.formatVersion !== 1 || payload.queryId !== record.queryId ||
    payload.state !== 'pending' && payload.state !== 'completed' && payload.state !== 'expired' ||
    payload.createdAt !== record.createdAt ||
    payload.state === 'completed' && typeof payload.resultDataBase64 !== 'string' ||
    payload.state !== 'completed' && payload.resultDataBase64 !== undefined) {
    throw new TypeError('Cassandra Workflow Query state payload does not match its query record');
  }
  if (payload.resultDataBase64 !== undefined) {
    const resultData = Buffer.from(payload.resultDataBase64, 'base64');
    if (resultData.toString('base64') !== payload.resultDataBase64) {
      throw new TypeError('Cassandra Workflow Query state result is not canonical base64');
    }
  }
  return payload;
}

function parseOutboxRow(
  row: CassandraWorkflowQueryOutboxRow,
  shardValue: number,
  rowType: number,
): CassandraWorkflowQueryOutboxItem {
  const historyShardId = positiveShardId(shardValue);
  if (!(row.visibility_ts instanceof Date) || row.visibility_ts.getTime() !== workflowQueryOutboxVisibilityTime.getTime() ||
    row.task_encoding !== workflowQueryOutboxEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra Workflow Query outbox row has an invalid key, encoding, or payload');
  }
  const namespaceId = uuidString(row.namespace_id, 'namespace ID');
  const workflowId = row.workflow_id;
  if (typeof workflowId !== 'string') throw new TypeError('Cassandra Workflow Query outbox workflow ID is invalid');
  const runId = uuidString(row.run_id, 'run ID');
  const outboxTaskId = cassandraInt64(row.task_id, 'outbox task ID');
  if (outboxTaskId < 1n) throw new RangeError('Cassandra Workflow Query outbox task ID must be positive');
  const payloadBytes = Buffer.from(row.task_data);
  let decoded: unknown;
  try {
    decoded = JSON.parse(payloadBytes.toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Workflow Query outbox payload is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Workflow Query outbox payload is invalid');
  }
  const payload = decoded as CassandraWorkflowQueryOutboxPayload;
  if (payload.formatVersion !== 1 || typeof payload.queryId !== 'string' || !payload.queryId ||
    payload.state !== 'completed' && payload.state !== 'expired' ||
    !Number.isSafeInteger(payload.createdAt) || payload.createdAt < 0 ||
    payload.state === 'completed' && typeof payload.resultDataBase64 !== 'string' ||
    payload.state === 'expired' && payload.resultDataBase64 !== undefined) {
    throw new TypeError('Cassandra Workflow Query outbox payload has invalid fields');
  }
  if (payload.resultDataBase64 !== undefined) {
    const resultData = Buffer.from(payload.resultDataBase64, 'base64');
    if (resultData.toString('base64') !== payload.resultDataBase64) {
      throw new TypeError('Cassandra Workflow Query outbox result is not canonical base64');
    }
  }
  return { ...payload, rowType, historyShardId, namespaceId, workflowId, runId, outboxTaskId, payloadBytes };
}

function sameBytes(left: Uint8Array, right: Uint8Array): boolean {
  return Buffer.from(left).equals(Buffer.from(right));
}

function workflowQueryWithTerminalState(
  record: CassandraStoredWorkflowQuery,
  state: 'completed' | 'expired',
  resultDataBase64?: string,
): CassandraStoredWorkflowQuery {
  const { resultData: _resultData, ...pending } = record;
  return {
    ...pending,
    state,
    ...(resultDataBase64 === undefined ? {} : {
      resultData: new Uint8Array(Buffer.from(resultDataBase64, 'base64')),
    }),
  };
}

function workflowQueryExecutionPartitionKey(record: CassandraStoredWorkflowQuery): string {
  return JSON.stringify([record.historyShardId, record.namespaceId, record.workflowId, record.runId]);
}

interface CassandraWorkflowQueryReadBatch {
  first: CassandraStoredWorkflowQuery;
  records: CassandraStoredWorkflowQuery[];
}

type CassandraWorkflowQueryOutboxPageEntry =
  | { outboxRow: CassandraWorkflowQueryOutboxRow; parsed: true; item: CassandraWorkflowQueryOutboxItem }
  | { outboxRow: CassandraWorkflowQueryOutboxRow; parsed: false; error: unknown };

function workflowQueryReadBatches(records: readonly CassandraStoredWorkflowQuery[]): CassandraWorkflowQueryReadBatch[] {
  const partitions = new Map<string, CassandraStoredWorkflowQuery[]>();
  for (const record of records) {
    const key = workflowQueryExecutionPartitionKey(record);
    const partition = partitions.get(key) ?? [];
    partition.push(record);
    partitions.set(key, partition);
  }

  const batches: CassandraWorkflowQueryReadBatch[] = [];
  for (const partition of partitions.values()) {
    for (let offset = 0; offset < partition.length; offset += workflowQueryListLookupChunkSize) {
      const batch = partition.slice(offset, offset + workflowQueryListLookupChunkSize);
      batches.push({ first: batch[0]!, records: batch });
    }
  }
  return batches;
}

function workflowQueriesByTaskId(
  records: readonly CassandraStoredWorkflowQuery[],
): Map<string, CassandraStoredWorkflowQuery[]> {
  const byTaskId = new Map<string, CassandraStoredWorkflowQuery[]>();
  for (const record of records) {
    const taskId = record.outboxTaskId.toString();
    const matching = byTaskId.get(taskId) ?? [];
    matching.push(record);
    byTaskId.set(taskId, matching);
  }
  return byTaskId;
}

function requireMatchingQueryOutbox(
  item: CassandraWorkflowQueryOutboxItem,
  record: CassandraStoredWorkflowQuery,
): void {
  if (item.queryId !== record.queryId || item.createdAt !== record.createdAt ||
    item.namespaceId !== record.namespaceId || item.workflowId !== record.workflowId || item.runId !== record.runId ||
    item.outboxTaskId !== record.outboxTaskId) {
    throw new TypeError('Cassandra Workflow Query outbox does not match its query record');
  }
}

/** Persists Workflow Query requests and terminal-result projection work. */
export class CassandraWorkflowQueryStore {
  constructor(private readonly connection: CassandraConnection) {}

  async get(queryId: string): Promise<CassandraStoredWorkflowQuery | undefined> {
    if (!queryId) return undefined;
    const result = await this.connection.execute(`SELECT query_id, history_shard_id, namespace_id, workflow_id, run_id,
        task_queue, query_data, result_data, state, expires_at, created_at, outbox_task_id
      FROM ts_workflow_queries_by_id WHERE query_id = ?`, [queryId]);
    const row = result.rows[0] as unknown as CassandraWorkflowQueryRow | undefined;
    if (!row) return undefined;
    const record = queryRecord(row);
    const state = await this.getState(record);
    if (state && state.state !== 'pending') return workflowQueryWithTerminalState(record, state.state, state.resultDataBase64);
    if (record.state !== 'pending') return record;
    const terminal = await this.getTerminalOutbox(record);
    return terminal ? workflowQueryWithTerminalState(record, terminal.state, terminal.resultDataBase64) : record;
  }

  private async getRecordsById(
    queryIds: readonly string[],
  ): Promise<{ records: Map<string, CassandraStoredWorkflowQuery>; errors: Map<string, unknown> }> {
    const records = new Map<string, CassandraStoredWorkflowQuery>();
    const errors = new Map<string, unknown>();
    for (let offset = 0; offset < queryIds.length; offset += workflowQueryListLookupChunkSize) {
      const batch = [...new Set(queryIds.slice(offset, offset + workflowQueryListLookupChunkSize))];
      let selected: types.ResultSet;
      try {
        selected = await this.connection.execute(`SELECT query_id, history_shard_id, namespace_id, workflow_id, run_id,
            task_queue, query_data, result_data, state, expires_at, created_at, outbox_task_id
          FROM ts_workflow_queries_by_id WHERE query_id IN ?`, [batch], { fetchSize: batch.length + 1 });
      } catch (error) {
        for (const queryId of batch) errors.set(queryId, error);
        continue;
      }
      for (const row of selected.rows as unknown as CassandraWorkflowQueryRow[]) {
        if (typeof row.query_id !== 'string') continue;
        try {
          records.set(row.query_id, queryRecord(row));
        } catch (error) {
          errors.set(row.query_id, error);
        }
      }
    }
    return { records, errors };
  }

  async getMany(queryIds: readonly string[]): Promise<CassandraStoredWorkflowQuery[]> {
    const ids = queryIds.filter(Boolean);
    if (ids.length === 0) return [];
    const baseRows = await this.getRecordsById(ids);
    const loadedRecords = [...new Set(baseRows.records.values())];
    let stateByRecord = new Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryStatePayload>();
    let stateReadFailed = false;
    try {
      stateByRecord = await this.getStates(loadedRecords);
    } catch {
      stateReadFailed = true;
    }

    const needsOutbox = stateReadFailed ? [] : loadedRecords.filter(record => {
      const state = stateByRecord.get(record);
      return record.state === 'pending' && (!state || state.state === 'pending');
    });
    const needsOutboxSet = new Set(needsOutbox);
    let outboxByRecord = new Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryOutboxItem>();
    let outboxReadFailed = false;
    try {
      outboxByRecord = await this.getTerminalOutboxes(needsOutbox);
    } catch {
      outboxReadFailed = true;
    }

    const records: CassandraStoredWorkflowQuery[] = [];
    for (const queryId of ids) {
      const baseRecord = baseRows.records.get(queryId);
      if (baseRows.errors.has(queryId) || stateReadFailed ||
        outboxReadFailed && baseRecord !== undefined && needsOutboxSet.has(baseRecord)) {
        const record = await this.get(queryId);
        if (record) records.push(record);
        continue;
      }
      if (!baseRecord) continue;
      const record = baseRecord;
      const state = stateByRecord.get(record);
      if (state && state.state !== 'pending') {
        records.push(workflowQueryWithTerminalState(record, state.state, state.resultDataBase64));
      } else if (record.state !== 'pending') {
        records.push(record);
      } else {
        const terminal = outboxByRecord.get(record);
        records.push(terminal
          ? workflowQueryWithTerminalState(record, terminal.state, terminal.resultDataBase64)
          : record);
      }
    }
    return records;
  }

  async list(key: WorkflowKey, shardValue: number): Promise<CassandraStoredWorkflowQuery[]> {
    const records: CassandraStoredWorkflowQuery[] = [];
    let lastRecord: CassandraStoredWorkflowQuery | undefined;
    let recordsAreSorted = true;
    let pageState: Buffer | undefined;
    const historyShardId = positiveShardId(shardValue);
    do {
      const page = await this.connection.execute(`SELECT query_id, created_at FROM ts_workflow_queries_by_workflow
        WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`, [
        historyShardId,
        types.Uuid.fromString(key.namespaceId),
        key.workflowId,
        types.Uuid.fromString(key.runId),
      ], { fetchSize: 200, ...(pageState ? { pageState } : {}) });
      const rows = page.rows as unknown as Array<{ query_id: unknown; created_at: unknown }>;
      for (let offset = 0; offset < rows.length; offset += workflowQueryListLookupChunkSize) {
        const indexBatch = rows.slice(offset, offset + workflowQueryListLookupChunkSize);
        const queryIds = [...new Set(indexBatch.flatMap(entry =>
          typeof entry.query_id === 'string' && entry.query_id ? [entry.query_id] : []))];
        if (queryIds.length === 0) continue;

        const queryRows = await this.connection.execute(`SELECT query_id, history_shard_id, namespace_id, workflow_id, run_id,
            task_queue, query_data, result_data, state, expires_at, created_at, outbox_task_id
          FROM ts_workflow_queries_by_id WHERE query_id IN ?`, [queryIds], { fetchSize: queryIds.length + 1 });
        const recordById = new Map<string, CassandraStoredWorkflowQuery>();
        for (const row of queryRows.rows as unknown as CassandraWorkflowQueryRow[]) {
          const record = queryRecord(row);
          recordById.set(record.queryId, record);
        }

        const indexedRecords = indexBatch.flatMap(entry =>
          typeof entry.query_id === 'string' ? [recordById.get(entry.query_id)].filter(
            (record): record is CassandraStoredWorkflowQuery => record !== undefined,
          ) : []);
        if (indexedRecords.length === 0) continue;

        const stateByRecord = await this.getStates(indexedRecords);
        const needsOutbox = indexedRecords.filter(record =>
          record.state === 'pending' && stateByRecord.get(record)?.state !== 'completed' &&
          stateByRecord.get(record)?.state !== 'expired');
        const outboxByRecord = await this.getTerminalOutboxes(needsOutbox);

        for (const record of indexedRecords) {
          const state = stateByRecord.get(record);
          const hydrated = state && state.state !== 'pending'
            ? workflowQueryWithTerminalState(record, state.state, state.resultDataBase64)
            : record.state !== 'pending'
              ? record
              : (() => {
                const terminal = outboxByRecord.get(record);
                return terminal
                  ? workflowQueryWithTerminalState(record, terminal.state, terminal.resultDataBase64)
                  : record;
              })();
          if (lastRecord && (lastRecord.createdAt > hydrated.createdAt ||
            lastRecord.createdAt === hydrated.createdAt &&
            compareStringsOrdinal(lastRecord.queryId, hydrated.queryId) > 0)) {
            recordsAreSorted = false;
          }
          records.push(hydrated);
          lastRecord = hydrated;
        }
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);

    if (!recordsAreSorted) {
      records.sort((left, right) => left.createdAt - right.createdAt || compareStringsOrdinal(left.queryId, right.queryId));
    }
    return records;
  }

  async create(input: {
    key: WorkflowKey;
    historyShardId: number;
    taskQueue: string;
    queryId: string;
    queryData: Uint8Array;
    expiresAt: number;
    createdAt: number;
    outboxTaskId: bigint;
  }): Promise<CassandraStoredWorkflowQuery> {
    const historyShardId = positiveShardId(input.historyShardId);
    const outboxTaskId = cassandraInt64(input.outboxTaskId, 'outbox task ID');
    if (!input.queryId || !(input.queryData instanceof Uint8Array) || !input.taskQueue || outboxTaskId < 1n ||
      !Number.isSafeInteger(input.expiresAt) || input.expiresAt < 0 ||
      !Number.isSafeInteger(input.createdAt) || input.createdAt < 0) {
      throw new TypeError('Cassandra Workflow Query creation fields are invalid');
    }
    // Index the query under its namespace first (idempotent). If the by-ID insert below loses to an
    // existing query, the index row is a stale hint that namespace cleanup verifies before deleting.
    await this.connection.execute(`INSERT INTO ts_workflow_queries_by_namespace_bucket(namespace_id, bucket, query_id)
      VALUES (?, ?, ?)`, [
      types.Uuid.fromString(input.key.namespaceId), workflowQueryNamespaceBucket(input.queryId), input.queryId,
    ]);
    const inserted = await this.connection.execute(`INSERT INTO ts_workflow_queries_by_id(
        query_id, history_shard_id, namespace_id, workflow_id, run_id, task_queue, query_data, result_data,
        state, expires_at, created_at, outbox_task_id
      ) VALUES (?, ?, ?, ?, ?, ?, ?, null, 'pending', ?, ?, ?) IF NOT EXISTS`, [
      input.queryId,
      historyShardId,
      types.Uuid.fromString(input.key.namespaceId),
      input.key.workflowId,
      types.Uuid.fromString(input.key.runId),
      input.taskQueue,
      Buffer.from(input.queryData),
      BigInt(input.expiresAt),
      BigInt(input.createdAt),
      outboxTaskId,
    ], this.connection.conditionalOptions());
    let record: CassandraStoredWorkflowQuery | undefined;
    if (inserted.wasApplied()) {
      record = {
        queryId: input.queryId,
        historyShardId,
        namespaceId: types.Uuid.fromString(input.key.namespaceId).toString(),
        workflowId: input.key.workflowId,
        runId: types.Uuid.fromString(input.key.runId).toString(),
        taskQueue: input.taskQueue,
        queryData: Uint8Array.from(input.queryData),
        state: 'pending',
        expiresAt: input.expiresAt,
        createdAt: input.createdAt,
        outboxTaskId,
      };
    } else {
      record = await this.get(input.queryId);
      if (!record || record.namespaceId !== types.Uuid.fromString(input.key.namespaceId).toString() ||
        record.workflowId !== input.key.workflowId || record.runId !== types.Uuid.fromString(input.key.runId).toString() ||
        record.taskQueue !== input.taskQueue || !sameBytes(record.queryData, input.queryData)) {
        throw new Error(`Cassandra Workflow Query ${input.queryId} already exists with different request data`);
      }
    }
    await this.connection.execute(`INSERT INTO ts_workflow_queries_by_workflow(
        history_shard_id, namespace_id, workflow_id, run_id, created_at, query_id
      ) VALUES (?, ?, ?, ?, ?, ?)`, [
      record.historyShardId,
      types.Uuid.fromString(record.namespaceId),
      record.workflowId,
      types.Uuid.fromString(record.runId),
      BigInt(record.createdAt),
      record.queryId,
    ]);
    return record;
  }

  /**
   * Deletes every Workflow Query of a namespace through the namespace index (keyed reads only).
   * Each by-ID row is deleted with `IF namespace_id = ?`, which both keeps all writes to that
   * LWT-managed table conditional and ignores index rows that point at another namespace's query.
   */
  async deleteNamespaceQueries(namespaceIdValue: string): Promise<void> {
    const namespaceId = types.Uuid.fromString(namespaceIdValue);
    for (let bucket = 0; bucket < workflowQueryNamespaceBucketCount; bucket++) {
      let pageState: string | undefined;
      do {
        const page = await this.connection.execute(`SELECT query_id FROM ts_workflow_queries_by_namespace_bucket
          WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket], {
          fetchSize: 200, ...(pageState ? { pageState } : {}),
        });
        const queryIds = [...new Set(page.rows.flatMap(row =>
          typeof row.query_id === 'string' && row.query_id ? [row.query_id] : []))];
        for (let offset = 0; offset < queryIds.length; offset += workflowQueryListLookupChunkSize) {
          const batch = queryIds.slice(offset, offset + workflowQueryListLookupChunkSize);
          const selected = await this.connection.execute(`SELECT query_id, namespace_id, history_shard_id, workflow_id, run_id
            FROM ts_workflow_queries_by_id WHERE query_id IN ?`, [batch], { fetchSize: batch.length + 1 });
          const queryById = new Map<string, Record<string, unknown>>();
          for (const query of selected.rows) {
            if (typeof query.query_id === 'string') queryById.set(query.query_id, query);
          }

          for (const queryId of batch) {
            const query = queryById.get(queryId);
            if (!query || String(query.namespace_id) !== namespaceId.toString()) continue;
            if (typeof query.workflow_id === 'string' && query.history_shard_id != null && query.run_id != null) {
              await this.connection.execute(`DELETE FROM ts_workflow_queries_by_workflow
                WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`, [
                query.history_shard_id, namespaceId, query.workflow_id, query.run_id,
              ]);
            }
            // Remove the recoverable secondary key before deleting the by-ID row that supplies
            // its workflow key, so a retry after interruption can finish the cleanup.
            await this.connection.execute(`DELETE FROM ts_workflow_queries_by_id WHERE query_id = ? IF namespace_id = ?`,
              [queryId, namespaceId], this.connection.conditionalOptions());
          }
        }
        pageState = page.pageState ?? undefined;
      } while (pageState);
      await this.connection.execute(`DELETE FROM ts_workflow_queries_by_namespace_bucket
        WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket]);
    }
  }

  pendingStateStatement(record: CassandraStoredWorkflowQuery): CassandraStatement {
    return {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [
        ...queryStateKey(record),
        queryStatePayload(record, 'pending'),
        workflowQueryOutboxEncoding,
      ],
    };
  }

  pendingStateGuardStatement(record: CassandraStoredWorkflowQuery): CassandraStatement {
    const pendingPayload = queryStatePayload(record, 'pending');
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [
        pendingPayload,
        workflowQueryOutboxEncoding,
        ...queryStateKey(record),
        pendingPayload,
        workflowQueryOutboxEncoding,
      ],
    };
  }

  async ensurePendingState(record: CassandraStoredWorkflowQuery, rangeId: bigint): Promise<boolean> {
    const current = await this.getState(record);
    if (current) return current.state === 'pending';
    if (await this.getTerminalOutbox(record)) return false;
    await commitCassandraHistoryShardBatch(
      this.connection,
      record.historyShardId,
      rangeId,
      [this.pendingStateStatement(record)],
    );
    return (await this.getState(record))?.state === 'pending';
  }

  terminalStatements(
    record: CassandraStoredWorkflowQuery,
    state: 'completed' | 'expired',
    resultData?: Uint8Array,
  ): CassandraStatement[] {
    if (state === 'completed' && !(resultData instanceof Uint8Array) ||
      state === 'expired' && resultData !== undefined) {
      throw new TypeError('Cassandra Workflow Query terminal result does not match its state');
    }
    const payload: CassandraWorkflowQueryOutboxPayload = {
      formatVersion: 1,
      queryId: record.queryId,
      state,
      ...(resultData === undefined ? {} : { resultDataBase64: Buffer.from(resultData).toString('base64') }),
      createdAt: record.createdAt,
    };
    const outbox: CassandraStatement = {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [
        ...queryOutboxKey(record),
        Buffer.from(JSON.stringify(payload), 'utf8'),
        workflowQueryOutboxEncoding,
      ],
    };
    const pendingPayload = queryStatePayload(record, 'pending');
    const nextPayload = queryStatePayload(record, state, resultData);
    const transition: CassandraStatement = {
      query: `UPDATE executions SET task_data = ?, task_encoding = ? WHERE shard_id = ? AND type = ?
        AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND visibility_ts = ? AND task_id = ?
        IF task_data = ? AND task_encoding = ?`,
      parameters: [
        nextPayload,
        workflowQueryOutboxEncoding,
        ...queryStateKey(record),
        pendingPayload,
        workflowQueryOutboxEncoding,
      ],
    };
    return [transition, outbox];
  }

  private async getState(
    record: CassandraStoredWorkflowQuery,
  ): Promise<CassandraWorkflowQueryStatePayload | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, queryStateKey(record));
    const row = result.rows[0] as unknown as CassandraWorkflowQueryStateRow | undefined;
    return row ? parseStatePayload(row, record) : undefined;
  }

  private async getStates(
    records: readonly CassandraStoredWorkflowQuery[],
  ): Promise<Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryStatePayload>> {
    const states = new Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryStatePayload>();
    const batches = workflowQueryReadBatches(records);
    for (let offset = 0; offset < batches.length; offset += workflowQueryListReadConcurrency) {
      await Promise.all(batches.slice(offset, offset + workflowQueryListReadConcurrency).map(async ({ first, records: batch }) => {
        const byTaskId = workflowQueriesByTaskId(batch);
        const taskIds = [...byTaskId.keys()].map(taskId => BigInt(taskId));
        const result = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ? AND task_id IN ?`, [
          first.historyShardId,
          workflowQueryStateType,
          types.Uuid.fromString(first.namespaceId),
          first.workflowId,
          types.Uuid.fromString(first.runId),
          workflowQueryOutboxVisibilityTime,
          taskIds,
        ], { fetchSize: taskIds.length + 1 });
        for (const rowValue of result.rows) {
          const row = rowValue as unknown as CassandraWorkflowQueryStateRow & { task_id: unknown };
          const taskId = cassandraInt64(row.task_id, 'query state task ID').toString();
          for (const record of byTaskId.get(taskId) ?? []) states.set(record, parseStatePayload(row, record));
        }
      }));
    }
    return states;
  }

  private async getTerminalOutboxes(
    records: readonly CassandraStoredWorkflowQuery[],
  ): Promise<Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryOutboxItem>> {
    const outboxes = new Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryOutboxItem>();
    for (const rowType of workflowQueryOutboxTypes) {
      const unresolved = records.filter(record => !outboxes.has(record));
      const batches = workflowQueryReadBatches(unresolved);
      for (let offset = 0; offset < batches.length; offset += workflowQueryListReadConcurrency) {
        await Promise.all(batches.slice(offset, offset + workflowQueryListReadConcurrency).map(async ({ first, records: batch }) => {
          const byTaskId = workflowQueriesByTaskId(batch);
          const taskIds = [...byTaskId.keys()].map(taskId => BigInt(taskId));
          const result = await this.connection.execute(`SELECT namespace_id, workflow_id, run_id, visibility_ts, task_id,
              task_data, task_encoding FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
                AND run_id = ? AND visibility_ts = ? AND task_id IN ?`, [
            first.historyShardId,
            rowType,
            types.Uuid.fromString(first.namespaceId),
            first.workflowId,
            types.Uuid.fromString(first.runId),
            workflowQueryOutboxVisibilityTime,
            taskIds,
          ], { fetchSize: taskIds.length + 1 });
          for (const rowValue of result.rows) {
            const row = rowValue as unknown as CassandraWorkflowQueryOutboxRow;
            if (isForeignOutboxRow(rowType, row)) continue;
            const item = parseOutboxRow(row, first.historyShardId, rowType);
            for (const record of byTaskId.get(item.outboxTaskId.toString()) ?? []) {
              requireMatchingQueryOutbox(item, record);
              outboxes.set(record, item);
            }
          }
        }));
      }
    }
    return outboxes;
  }

  async terminalOutbox(
    record: CassandraStoredWorkflowQuery,
  ): Promise<CassandraWorkflowQueryOutboxItem | undefined> {
    for (const rowType of workflowQueryOutboxTypes) {
      const result = await this.connection.execute(`SELECT namespace_id, workflow_id, run_id, visibility_ts, task_id,
          task_data, task_encoding FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
            AND run_id = ? AND visibility_ts = ? AND task_id = ?`, queryOutboxKey(record, rowType));
      const row = result.rows[0] as unknown as CassandraWorkflowQueryOutboxRow | undefined;
      if (row && !isForeignOutboxRow(rowType, row)) return parseOutboxRow(row, record.historyShardId, rowType);
    }
    return undefined;
  }

  async processShard(
    shardValue: number,
    rangeId: bigint,
    limit: number,
  ): Promise<CassandraWorkflowQueryOutboxResult> {
    const shardId = positiveShardId(shardValue);
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError('Workflow Query outbox limit must be positive');
    const result: CassandraWorkflowQueryOutboxResult = { processed: 0, failures: 0, scanned: 0 };
    for (const rowType of workflowQueryOutboxTypes) {
      if (result.scanned >= limit) break;
      await this.processShardRows(shardId, rowType, rangeId, limit, result);
    }
    return result;
  }

  private async processShardRows(
    shardId: number,
    rowType: number,
    rangeId: bigint,
    limit: number,
    result: CassandraWorkflowQueryOutboxResult,
  ): Promise<void> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT namespace_id, workflow_id, run_id, visibility_ts, task_id,
          task_data, task_encoding FROM executions WHERE shard_id = ? AND type = ?`,
      [shardId, rowType], {
        fetchSize: Math.min(100, limit - result.scanned),
        ...(pageState ? { pageState } : {}),
      });
      const entries: CassandraWorkflowQueryOutboxPageEntry[] = [];
      for (const unvalidatedRow of page.rows) {
        const outboxRow = unvalidatedRow as unknown as CassandraWorkflowQueryOutboxRow;
        // The legacy row type is shared with Activity pause rows (see cassandra-row-types.ts);
        // those are distinguished by task_encoding and are not part of this outbox.
        if (isForeignOutboxRow(rowType, outboxRow)) continue;
        result.scanned += 1;
        try {
          entries.push({ outboxRow, parsed: true, item: parseOutboxRow(outboxRow, shardId, rowType) });
        } catch (error) {
          entries.push({ outboxRow, parsed: false, error });
        }
        if (result.scanned >= limit) break;
      }

      const queryIds = [...new Set(entries.flatMap(entry => entry.parsed ? [entry.item.queryId] : []))];
      const baseRows = await this.getRecordsById(queryIds);
      const loadedRecords = [...new Set(baseRows.records.values())];
      let stateByRecord = new Map<CassandraStoredWorkflowQuery, CassandraWorkflowQueryStatePayload>();
      let stateReadFailed = false;
      try {
        stateByRecord = await this.getStates(loadedRecords);
      } catch {
        stateReadFailed = true;
      }

      for (const entry of entries) {
        const outboxRow = entry.outboxRow;
        let item: CassandraWorkflowQueryOutboxItem | undefined;
        try {
          if (!entry.parsed) throw entry.error;
          item = entry.item;
          let record = baseRows.records.get(item.queryId);
          if (baseRows.errors.has(item.queryId) || stateReadFailed) record = await this.get(item.queryId);
          else if (record?.state === 'pending' && stateByRecord.get(record)?.state === undefined) {
            await this.getTerminalOutbox(record);
          } else if (record?.state === 'pending' && stateByRecord.get(record)?.state === 'pending') {
            await this.getTerminalOutbox(record);
          }
          if (record) {
            await this.connection.execute(`UPDATE ts_workflow_queries_by_id SET state = ?, result_data = ?
              WHERE query_id = ? IF state = 'pending'`, [
              item.state,
              item.resultDataBase64 === undefined ? null : Buffer.from(item.resultDataBase64, 'base64'),
              record.queryId,
            ], this.connection.conditionalOptions());
            await this.connection.execute(`DELETE FROM ts_workflow_queries_by_workflow
              WHERE history_shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
                AND created_at = ? AND query_id = ?`, [
              record.historyShardId,
              types.Uuid.fromString(record.namespaceId),
              record.workflowId,
              types.Uuid.fromString(record.runId),
              BigInt(record.createdAt),
              record.queryId,
            ]);
          }
          const deleted = await commitCassandraHistoryShardBatch(this.connection, shardId, rangeId, [{
            query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
              AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
            parameters: [
              ...queryOutboxKey(item, item.rowType),
              item.payloadBytes,
              workflowQueryOutboxEncoding,
            ],
          }]);
          if (deleted) result.processed += 1;
        } catch (error) {
          result.failures += 1;
          console.error(JSON.stringify({
            level: 'error',
            component: 'cassandra-workflow-query-outbox',
            message: 'Workflow Query outbox item processing failed',
            shardId,
            taskId: String(outboxRow.task_id),
            queryId: item?.queryId,
            error: error instanceof Error ? { name: error.name, message: error.message } : String(error),
          }));
        }
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState && result.scanned < limit);
  }

  private async getTerminalOutbox(
    record: CassandraStoredWorkflowQuery,
  ): Promise<CassandraWorkflowQueryOutboxItem | undefined> {
    const item = await this.terminalOutbox(record);
    if (item) requireMatchingQueryOutbox(item, record);
    return item;
  }
}
