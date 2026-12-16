import { types } from 'cassandra-driver';
import { parseCassandraUuid, requireSafeInteger } from './cassandra-shared.js';
import type {
  ChasmExecutionFilter,
  ChasmExecutionKey,
  ChasmExecutionListEntry,
  ChasmExecutionPage,
  ChasmExecutionPageCursor,
  ChasmExecutionRecord,
  ChasmExecutionReplicationSnapshot,
  ChasmNodeRecord,
  ChasmNamespaceReplicationSnapshot,
  ChasmReplicationBusinessKey,
  ChasmTaskClaim,
  ChasmTaskRecord,
  ChasmTransitionCommit,
  ChasmUpdateRequestRecord,
  ChasmUpdateWithStartCommit,
  ChasmUpdateWithStartCommitResult,
  ChasmVisibilitySnapshot,
} from '../domain.js';
import type { ChasmTimeSkippingTarget } from './store.js';
import { NamespaceProgressStoppedError } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import {
  compareExecutions,
  matchesFilter,
  validateExecution,
  validateNode,
  validateTask,
  validateTaskPayload,
  validateVisibility,
} from './cassandra-chasm-shared.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { CassandraHistoryTaskIdAllocator } from './cassandra-history-task-ids.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import {
  CASSANDRA_CURRENT_EXECUTION_RUN_ID,
  CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP,
  CASSANDRA_EXECUTION_TASK_ID,
  CassandraWorkflowMutableStateStore,
  emptyCassandraWorkflowMutableStateMaps,
  type CassandraCurrentExecutionRecord,
  type CassandraWorkflowCurrentExecutionKey,
  type CassandraWorkflowExecutionKey,
  type CassandraWorkflowExecutionRecord,
  type CassandraWorkflowMutableStateSnapshot,
} from './cassandra-workflows.js';
import { CassandraRowType } from './cassandra-row-types.js';
import { compareStringsOrdinal } from '../string-order.js';

// These row types share Temporal's shard-partitioned executions table so LWT
// batches can fence a shard and commit CHASM state plus task rows together.
const CHASM_EXECUTION_ROW_TYPE = CassandraRowType.chasmExecution;
const CHASM_CURRENT_EXECUTION_ROW_TYPE = CassandraRowType.chasmCurrentExecution;
const CHASM_TASK_ID_ROW_TYPE = CassandraRowType.chasmTaskId;
const CHASM_TASK_EXECUTION_ROW_TYPE = CassandraRowType.chasmTaskExecution;
const CHASM_TASK_DISPATCH_ROW_TYPE = CassandraRowType.chasmTaskDispatch;
const CHASM_UPDATE_REQUEST_ROW_TYPE = CassandraRowType.chasmUpdateRequest;
const CHASM_DELETION_INDEX_ROW_TYPE = CassandraRowType.chasmDeletionIndex;
const CHASM_RETENTION_ROW_TYPE = CassandraRowType.chasmRetention;
const CHASM_CREATE_REQUEST_ROW_TYPE = CassandraRowType.chasmCreateRequest;
const CHASM_TASK_SENTINEL_NAMESPACE = types.Uuid.fromString('10000000-a000-f000-f000-000000000000');
const CHASM_TASK_SENTINEL_WORKFLOW = '20000000-a000-f000-f000-000000000000';
const CHASM_TASK_SENTINEL_RUN = types.Uuid.fromString('30000000-a000-f000-f000-000000000000');
const CHASM_WORKFLOW_PREFIX = '__ts_chasm__:';
const JSON_ENCODING = 'json/plain';
const MAX_CASSANDRA_INT64 = (1n << 63n) - 1n;
const CHASM_NAMESPACE_SNAPSHOT_SHARD_SCAN_CONCURRENCY = 16;
const CHASM_NAMESPACE_SNAPSHOT_BUSINESS_CONCURRENCY = 2;
const CHASM_EXECUTION_READ_CONCURRENCY = 2;
const CHASM_EXECUTION_SNAPSHOT_TASK_CONCURRENCY = 4;
const STATE_CODES: Record<ChasmExecutionRecord['state'], number> = {
  running: 1,
  paused: 2,
  completed: 3,
  failed: 4,
};

async function mapLimit<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T) => Promise<R>,
): Promise<R[]> {
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new RangeError('Cassandra CHASM concurrency limit must be a positive safe integer');
  }
  const results = new Array<R>(values.length);
  let cursor = 0;
  let failed = false;
  let failure: unknown;
  const worker = async (): Promise<void> => {
    while (!failed) {
      const index = cursor++;
      if (index >= values.length) return;
      try {
        results[index] = await operation(values[index]!);
      } catch (error) {
        if (!failed) failure = error;
        failed = true;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(values.length, concurrency) }, () => worker()));
  if (failed) throw failure;
  return results;
}

async function forEachLimitCount(
  count: number,
  concurrency: number,
  operation: (index: number) => Promise<void>,
): Promise<void> {
  if (!Number.isSafeInteger(count) || count < 0 || !Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new RangeError('Cassandra CHASM iteration count or concurrency limit is invalid');
  }
  let cursor = 0;
  let failed = false;
  let failure: unknown;
  const worker = async (): Promise<void> => {
    while (!failed) {
      const index = cursor++;
      if (index >= count) return;
      try {
        await operation(index);
      } catch (error) {
        if (!failed) failure = error;
        failed = true;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(count, concurrency) }, () => worker()));
  if (failed) throw failure;
}

interface ExecutionEnvelope {
  version: 1;
  record: Record<string, unknown>;
  visibility: Record<string, unknown>;
}

interface StoredTaskRow {
  task: ChasmTaskRecord;
  data: Buffer;
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra CHASM ${field} is outside the safe integer range`);
}

function text(value: unknown, field: string): string {
  if (typeof value !== 'string') throw new TypeError(`Cassandra CHASM ${field} must be text`);
  return value;
}

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra CHASM ${field} must be a UUID`, { cause: true });
}

function uuidText(value: unknown, field: string): string {
  if (typeof value !== 'string' && (!value || typeof value !== 'object' || !('toString' in value))) {
    throw new TypeError(`Cassandra CHASM ${field} must be a UUID`);
  }
  return uuid(String(value), field).toString();
}

function jsonBytes(value: unknown, field: string): Buffer {
  const encoded = JSON.stringify(value);
  if (encoded === undefined) throw new TypeError(`Cassandra CHASM ${field} is not JSON serializable`);
  return Buffer.from(encoded, 'utf8');
}

function parseJson(value: unknown, field: string): Record<string, unknown> {
  if (!(value instanceof Uint8Array) && typeof value !== 'string') {
    throw new TypeError(`Cassandra CHASM ${field} must be JSON bytes`);
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(typeof value === 'string' ? value : Buffer.from(value).toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError(`Cassandra CHASM ${field} contains invalid JSON`, { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError(`Cassandra CHASM ${field} must contain a JSON object`);
  }
  return decoded as Record<string, unknown>;
}

function bytesFromBase64(value: unknown, field: string): Uint8Array | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new TypeError(`Cassandra CHASM ${field} must be base64 text`);
  const buffer = Buffer.from(value, 'base64');
  if (buffer.toString('base64') !== value) throw new TypeError(`Cassandra CHASM ${field} contains invalid base64`);
  return Uint8Array.from(buffer);
}

function encodeRecord(record: ChasmExecutionRecord): Record<string, unknown> {
  return {
    namespaceId: record.namespaceId,
    businessId: record.businessId,
    archetypeId: record.archetypeId,
    runId: record.runId,
    historyShardId: record.historyShardId,
    createRequestId: record.createRequestId,
    state: record.state,
    transitionCount: record.transitionCount,
    startTime: record.startTime,
    lastUpdateTime: record.lastUpdateTime,
    ...(record.closeTime === undefined ? {} : { closeTime: record.closeTime }),
    ...(record.data === undefined ? {} : { dataBase64: Buffer.from(record.data).toString('base64') }),
    dataEncoding: record.dataEncoding,
  };
}

function decodeRecord(value: Record<string, unknown>, shardCount: number): ChasmExecutionRecord {
  const state = text(value.state, 'execution state');
  if (!Object.hasOwn(STATE_CODES, state)) throw new TypeError('Cassandra CHASM execution state is invalid');
  const closeTime = value.closeTime === undefined || value.closeTime === null
    ? undefined : safeNumber(value.closeTime, 'execution close time');
  const data = bytesFromBase64(value.dataBase64, 'execution data');
  const record: ChasmExecutionRecord = {
    namespaceId: uuidText(value.namespaceId, 'namespace ID'),
    businessId: text(value.businessId, 'business ID'),
    archetypeId: safeNumber(value.archetypeId, 'archetype ID'),
    runId: uuidText(value.runId, 'run ID'),
    historyShardId: safeNumber(value.historyShardId, 'History shard ID'),
    createRequestId: text(value.createRequestId, 'create request ID'),
    state: state as ChasmExecutionRecord['state'],
    transitionCount: safeNumber(value.transitionCount, 'transition count'),
    startTime: safeNumber(value.startTime, 'execution start time'),
    lastUpdateTime: safeNumber(value.lastUpdateTime, 'last update time'),
    ...(closeTime === undefined ? {} : { closeTime }),
    ...(data === undefined ? {} : { data }),
    dataEncoding: text(value.dataEncoding, 'execution data encoding'),
  };
  validateExecution(record, record.transitionCount, shardCount);
  return record;
}

function encodeVisibility(visibility?: ChasmVisibilitySnapshot): Record<string, unknown> {
  if (!visibility) return { searchAttributes: {}, searchAttributeTypes: {} };
  return {
    searchAttributes: visibility.searchAttributes,
    searchAttributeTypes: visibility.searchAttributeTypes,
    ...(visibility.memo === undefined ? {} : { memoBase64: Buffer.from(visibility.memo).toString('base64') }),
  };
}

function decodeVisibility(value: unknown): ChasmVisibilitySnapshot {
  const object = value && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
  const searchAttributes = object.searchAttributes;
  const searchAttributeTypes = object.searchAttributeTypes;
  if (!searchAttributes || typeof searchAttributes !== 'object' || Array.isArray(searchAttributes) ||
    !searchAttributeTypes || typeof searchAttributeTypes !== 'object' || Array.isArray(searchAttributeTypes)) {
    throw new TypeError('Cassandra CHASM visibility snapshot is invalid');
  }
  const memo = bytesFromBase64(object.memoBase64, 'visibility memo');
  const snapshot: ChasmVisibilitySnapshot = {
    searchAttributes: searchAttributes as Record<string, unknown>,
    searchAttributeTypes: searchAttributeTypes as Record<string, number>,
    ...(memo === undefined ? {} : { memo }),
  };
  validateVisibility(snapshot);
  return snapshot;
}

function encodeEnvelope(record: ChasmExecutionRecord, visibility?: ChasmVisibilitySnapshot): Uint8Array {
  const envelope: ExecutionEnvelope = { version: 1, record: encodeRecord(record), visibility: encodeVisibility(visibility) };
  return jsonBytes(envelope, 'execution envelope');
}

function decodeEnvelope(data: Uint8Array, encoding: string, shardCount: number): { record: ChasmExecutionRecord; visibility: ChasmVisibilitySnapshot } {
  if (encoding !== JSON_ENCODING) throw new TypeError(`Cassandra CHASM execution encoding ${encoding} is unsupported`);
  const envelope = parseJson(data, 'execution envelope');
  if (envelope.version !== 1 || !envelope.record || typeof envelope.record !== 'object' ||
    !envelope.visibility || typeof envelope.visibility !== 'object') {
    throw new TypeError('Cassandra CHASM execution envelope is invalid');
  }
  return {
    record: decodeRecord(envelope.record as Record<string, unknown>, shardCount),
    visibility: decodeVisibility(envelope.visibility),
  };
}

function encodeNode(node: ChasmNodeRecord): Buffer {
  return jsonBytes({
    ...node,
    metadataBase64: Buffer.from(node.metadata).toString('base64'),
    ...(node.data === undefined ? {} : { dataBase64: Buffer.from(node.data).toString('base64') }),
    metadata: undefined,
    data: undefined,
  }, 'node');
}

function decodeNode(data: Uint8Array): ChasmNodeRecord {
  const value = parseJson(data, 'node');
  const kind = text(value.kind, 'node kind');
  if (!['component', 'data', 'collection', 'pointer'].includes(kind)) {
    throw new TypeError('Cassandra CHASM node kind is invalid');
  }
  const node: ChasmNodeRecord = {
    namespaceId: uuidText(value.namespaceId, 'node namespace ID'),
    businessId: text(value.businessId, 'node business ID'),
    archetypeId: safeNumber(value.archetypeId, 'node archetype ID'),
    runId: uuidText(value.runId, 'node run ID'),
    path: Array.isArray(value.path) && value.path.every(segment => typeof segment === 'string')
      ? value.path as string[] : (() => { throw new TypeError('Cassandra CHASM node path is invalid'); })(),
    typeId: safeNumber(value.typeId, 'node type ID'),
    kind: kind as ChasmNodeRecord['kind'],
    initialTransitionCount: safeNumber(value.initialTransitionCount, 'node initial transition count'),
    lastUpdateTransitionCount: safeNumber(value.lastUpdateTransitionCount, 'node last update transition count'),
    metadata: bytesFromBase64(value.metadataBase64, 'node metadata') ?? new Uint8Array(),
    metadataEncoding: text(value.metadataEncoding, 'node metadata encoding'),
    ...(bytesFromBase64(value.dataBase64, 'node data') === undefined
      ? {} : { data: bytesFromBase64(value.dataBase64, 'node data')! }),
    dataEncoding: text(value.dataEncoding, 'node data encoding'),
  };
  return node;
}

function encodeTask(task: ChasmTaskRecord): Buffer {
  return jsonBytes({
    ...task,
    ...(task.data === undefined ? {} : { dataBase64: Buffer.from(task.data).toString('base64') }),
    data: undefined,
  }, 'task');
}

function decodeTask(data: Uint8Array): ChasmTaskRecord {
  const value = parseJson(data, 'task');
  const taskData = bytesFromBase64(value.dataBase64, 'task data');
  const kind = text(value.kind, 'task kind');
  const state = text(value.state, 'task state');
  if (!['pure', 'side-effect', 'system'].includes(kind) || !['queued', 'leased', 'completed'].includes(state)) {
    throw new TypeError('Cassandra CHASM task kind or state is invalid');
  }
  const task: ChasmTaskRecord = {
    id: text(value.id, 'task ID'),
    namespaceId: uuidText(value.namespaceId, 'task namespace ID'),
    businessId: text(value.businessId, 'task business ID'),
    archetypeId: safeNumber(value.archetypeId, 'task archetype ID'),
    runId: uuidText(value.runId, 'task run ID'),
    path: Array.isArray(value.path) && value.path.every(segment => typeof segment === 'string')
      ? value.path as string[] : (() => { throw new TypeError('Cassandra CHASM task path is invalid'); })(),
    taskTypeId: safeNumber(value.taskTypeId, 'task type ID'),
    kind: kind as ChasmTaskRecord['kind'],
    destination: text(value.destination, 'task destination'),
    ...(value.scheduledTime === undefined ? {} : { scheduledTime: safeNumber(value.scheduledTime, 'task scheduled time') }),
    availableAt: safeNumber(value.availableAt, 'task availability time'),
    transitionCount: safeNumber(value.transitionCount, 'task transition count'),
    transitionOffset: safeNumber(value.transitionOffset, 'task transition offset'),
    state: state as ChasmTaskRecord['state'],
    attempt: safeNumber(value.attempt, 'task attempt'),
    ...(taskData === undefined ? {} : { data: taskData }),
    dataEncoding: text(value.dataEncoding, 'task data encoding'),
    ...(value.leaseOwner === undefined ? {} : { leaseOwner: text(value.leaseOwner, 'task lease owner') }),
    ...(value.leaseUntil === undefined ? {} : { leaseUntil: safeNumber(value.leaseUntil, 'task lease expiration') }),
  };
  if (!task.id || !task.destination || !task.dataEncoding || task.state === 'leased' &&
    (!task.leaseOwner || task.leaseUntil === undefined) || task.state !== 'leased' &&
    (task.leaseOwner !== undefined || task.leaseUntil !== undefined)) {
    throw new TypeError('Cassandra CHASM task payload is incomplete');
  }
  validateTaskPayload(task);
  return task;
}

function taskLocator(shard: number, taskId: bigint): string {
  return `chasm:${shard}:${Buffer.from(taskId.toString()).toString('base64url')}`;
}

function parseTaskLocator(value: string): { shardId: number; taskId: bigint } | undefined {
  const match = /^chasm:([1-9][0-9]*):([A-Za-z0-9_-]+)$/.exec(value);
  if (!match) return undefined;
  const shardId = Number(match[1]);
  let decoded: string;
  try {
    decoded = Buffer.from(match[2]!, 'base64url').toString('utf8');
  } catch {
    return undefined;
  }
  if (Buffer.from(decoded).toString('base64url') !== match[2] || !/^[1-9][0-9]*$/.test(decoded)) return undefined;
  const taskId = BigInt(decoded);
  if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > 2_147_483_647 || taskId < 1n ||
    taskId > MAX_CASSANDRA_INT64) return undefined;
  return { shardId, taskId };
}

function archetypePrefix(archetypeId: number): string {
  if (!Number.isSafeInteger(archetypeId) || archetypeId <= 0 || archetypeId > 0xffff_ffff) {
    throw new RangeError('Cassandra CHASM archetype ID must be a positive uint32');
  }
  return `${CHASM_WORKFLOW_PREFIX}${archetypeId.toString().padStart(10, '0')}:`;
}

function workflowId(key: Pick<ChasmExecutionKey, 'businessId' | 'archetypeId'>): string {
  if (!key.businessId) throw new TypeError('Cassandra CHASM business ID must not be empty');
  return `${archetypePrefix(key.archetypeId)}${Buffer.from(key.businessId, 'utf8').toString('base64url')}`;
}

function businessIdFromWorkflowId(value: string, archetypeId: number): string {
  const prefix = archetypePrefix(archetypeId);
  if (!value.startsWith(prefix)) throw new TypeError('Cassandra CHASM execution workflow ID has an unexpected archetype');
  const encoded = value.slice(prefix.length);
  if (!encoded || !/^[A-Za-z0-9_-]+$/.test(encoded)) throw new TypeError('Cassandra CHASM business ID is malformed');
  const businessId = Buffer.from(encoded, 'base64url').toString('utf8');
  if (!businessId || workflowId({ businessId, archetypeId }) !== value) {
    throw new TypeError('Cassandra CHASM business ID is not canonical base64url');
  }
  return businessId;
}

function requestWorkflowId(key: Pick<ChasmExecutionKey, 'businessId' | 'archetypeId'>, requestId: string): string {
  if (!requestId) throw new TypeError('Cassandra CHASM UpdateWithStart request ID must not be empty');
  return `${workflowId(key)}:request:${Buffer.from(requestId, 'utf8').toString('base64url')}`;
}

function currentKey(key: Pick<ChasmExecutionKey, 'namespaceId' | 'businessId' | 'archetypeId'>, shardId: number): CassandraWorkflowCurrentExecutionKey {
  return {
    shardId,
    namespaceId: key.namespaceId,
    workflowId: workflowId(key),
    rowType: CHASM_EXECUTION_ROW_TYPE,
    currentRowType: CHASM_CURRENT_EXECUTION_ROW_TYPE,
  };
}

function executionKey(key: ChasmExecutionKey, shardId: number): CassandraWorkflowExecutionKey {
  return { ...currentKey(key, shardId), runId: uuid(key.runId, 'run ID').toString() };
}

function taskTypeKey(taskTypeId: number): string {
  if (!Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) {
    throw new RangeError('Cassandra CHASM task type ID must be a positive uint32');
  }
  return taskTypeId.toString().padStart(10, '0');
}

function executionSnapshot(
  record: ChasmExecutionRecord,
  visibility: ChasmVisibilitySnapshot | undefined,
  nodes: readonly ChasmNodeRecord[],
): CassandraWorkflowMutableStateSnapshot {
  const maps = emptyCassandraWorkflowMutableStateMaps();
  const chasmNodes = new Map<string, Uint8Array>();
  for (const node of nodes) chasmNodes.set(JSON.stringify(node.path), encodeNode(node));
  maps.chasmNodes = { values: chasmNodes, encoding: JSON_ENCODING };
  const transitionCount = cassandraInt64(BigInt(record.transitionCount), 'transition count');
  return {
    ...executionKey(record, record.historyShardId),
    currentRowType: CHASM_CURRENT_EXECUTION_ROW_TYPE,
    executionInfo: { data: encodeEnvelope(record, visibility), encoding: JSON_ENCODING },
    executionState: { data: record.data ? Uint8Array.from(record.data) : new Uint8Array(), encoding: record.dataEncoding },
    nextEventId: transitionCount + 1n,
    databaseRecordVersion: transitionCount,
    workflowLastWriteVersion: transitionCount,
    workflowState: STATE_CODES[record.state],
    maps,
  };
}

function currentExecutionMatches(current: CassandraCurrentExecutionRecord, record: ChasmExecutionRecord): boolean {
  return current.runId === record.runId && current.workflowLastWriteVersion === BigInt(record.transitionCount) &&
    current.workflowState === STATE_CODES[record.state] && current.executionState.encoding === record.dataEncoding &&
    Buffer.from(current.executionState.data).equals(Buffer.from(record.data ?? new Uint8Array()));
}

function snapshotEnvelope(snapshot: CassandraWorkflowExecutionRecord, shardCount: number): {
  record: ChasmExecutionRecord;
  visibility: ChasmVisibilitySnapshot;
  nodes: ChasmNodeRecord[];
} {
  const envelope = decodeEnvelope(snapshot.executionInfo.data, snapshot.executionInfo.encoding, shardCount);
  if (envelope.record.namespaceId !== snapshot.namespaceId || envelope.record.runId !== snapshot.runId ||
    snapshot.rowType !== CHASM_EXECUTION_ROW_TYPE || snapshot.workflowId !== workflowId(envelope.record) ||
    snapshot.shardId !== envelope.record.historyShardId ||
    snapshot.databaseRecordVersion !== BigInt(envelope.record.transitionCount) ||
    snapshot.nextEventId !== BigInt(envelope.record.transitionCount) + 1n ||
    snapshot.executionState.encoding !== envelope.record.dataEncoding ||
    !Buffer.from(snapshot.executionState.data).equals(Buffer.from(envelope.record.data ?? new Uint8Array()))) {
    throw new TypeError('Cassandra CHASM execution row does not match its stored identity');
  }
  const nodes = [...snapshot.maps.chasmNodes.values].map(([pathJson, value]) => {
    let path: unknown;
    try {
      path = JSON.parse(pathJson) as unknown;
    } catch (error) {
      throw new TypeError('Cassandra CHASM node path contains invalid JSON', { cause: error });
    }
    if (!Array.isArray(path) || path.some(segment => typeof segment !== 'string')) {
      throw new TypeError('Cassandra CHASM node path must contain strings');
    }
    const node = decodeNode(value);
    if (JSON.stringify(node.path) !== pathJson) throw new TypeError('Cassandra CHASM node path index is inconsistent');
    validateNode(envelope.record, node, node.lastUpdateTransitionCount);
    return node;
  });
  return { ...envelope, nodes };
}

function taskIdKey(shard: number, taskId: bigint): unknown[] {
  return [shard, CHASM_TASK_ID_ROW_TYPE, CHASM_TASK_SENTINEL_NAMESPACE, CHASM_TASK_SENTINEL_WORKFLOW,
    CHASM_TASK_SENTINEL_RUN, CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, taskId];
}

function taskExecutionKey(task: ChasmTaskRecord, shard: number, taskId: bigint): unknown[] {
  return [shard, CHASM_TASK_EXECUTION_ROW_TYPE, uuid(task.namespaceId, 'task namespace ID'),
    workflowId(task), uuid(task.runId, 'task run ID'), CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, taskId];
}

function taskDispatchKey(task: ChasmTaskRecord, shard: number, taskId: bigint, availableAt = task.state === 'leased'
  ? task.leaseUntil! : task.availableAt): unknown[] {
  const date = new Date(availableAt);
  if (!Number.isSafeInteger(availableAt) || !Number.isFinite(date.getTime())) {
    throw new RangeError('Cassandra CHASM task dispatch time is invalid');
  }
  return [shard, CHASM_TASK_DISPATCH_ROW_TYPE, CHASM_TASK_SENTINEL_NAMESPACE,
    taskTypeKey(task.taskTypeId), CHASM_TASK_SENTINEL_RUN, date, taskId];
}

function insertRow(key: unknown[], data: Uint8Array): CassandraStatement {
  return {
    query: `INSERT INTO executions(
      shard_id, type, namespace_id, workflow_id, run_id, task_data, task_encoding, visibility_ts, task_id
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
    parameters: [...key.slice(0, 5), Buffer.from(data), JSON_ENCODING, ...key.slice(5)],
  };
}

function deleteRow(key: unknown[]): CassandraStatement {
  return {
    query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ? AND task_id = ? IF EXISTS`,
    parameters: key,
  };
}

function deleteNamespaceRow(key: unknown[]): CassandraStatement {
  return {
    query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
    parameters: key,
  };
}

function taskRows(task: ChasmTaskRecord, shard: number, taskId: bigint): CassandraStatement[] {
  const canonical = insertRow(taskIdKey(shard, taskId), encodeTask(task));
  const locator = Buffer.from(task.id, 'utf8');
  return [canonical, insertRow(taskExecutionKey(task, shard, taskId), locator),
    insertRow(taskDispatchKey(task, shard, taskId), locator)];
}

function updateRequestKey(key: ChasmExecutionKey, requestId: string, shard: number): unknown[] {
  return [shard, CHASM_UPDATE_REQUEST_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'), requestWorkflowId(key, requestId),
    CASSANDRA_CURRENT_EXECUTION_RUN_ID, CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, BigInt(key.archetypeId)];
}

function createRequestKey(key: ChasmExecutionKey, requestId: string, shard: number): unknown[] {
  return [shard, CHASM_CREATE_REQUEST_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'), requestWorkflowId(key, requestId),
    CASSANDRA_CURRENT_EXECUTION_RUN_ID, CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, BigInt(key.archetypeId)];
}

function updateRequestStatement(
  key: ChasmExecutionKey,
  requestId: string,
  shard: number,
  runId: string,
  created: boolean,
): CassandraStatement {
  return insertRow(updateRequestKey(key, requestId, shard), jsonBytes({ runId, created }, 'UpdateWithStart request'));
}

function createRequestStatement(record: ChasmExecutionRecord): CassandraStatement {
  return insertRow(createRequestKey(record, record.createRequestId, record.historyShardId),
    jsonBytes({ runId: record.runId, created: false }, 'create request'));
}

function deletionIndexKey(key: ChasmExecutionKey, taskTypeId: number, shard: number): unknown[] {
  return [shard, CHASM_DELETION_INDEX_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'), workflowId(key),
    uuid(key.runId, 'run ID'), CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, BigInt(taskTypeId)];
}

function closeTimeSortKey(closeTime: number): string {
  if (!Number.isSafeInteger(closeTime)) throw new RangeError('Cassandra CHASM close time must be a safe integer');
  return (BigInt(closeTime) + (1n << 63n)).toString(16).padStart(16, '0');
}

function retentionWorkflowId(record: ChasmExecutionRecord): string {
  if (record.closeTime === undefined) throw new TypeError('A Cassandra CHASM retention index needs a close time');
  return `__ts_chasm_retention__:${closeTimeSortKey(record.closeTime)}:${taskTypeKey(record.archetypeId)}:` +
    Buffer.from(record.businessId, 'utf8').toString('base64url');
}

function retentionIndexKey(record: ChasmExecutionRecord): unknown[] {
  return [record.historyShardId, CHASM_RETENTION_ROW_TYPE, uuid(record.namespaceId, 'namespace ID'),
    retentionWorkflowId(record), uuid(record.runId, 'run ID'), CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP,
    CASSANDRA_EXECUTION_TASK_ID];
}

function retentionIndexStatement(record: ChasmExecutionRecord): CassandraStatement | undefined {
  return record.closeTime === undefined ? undefined :
    insertRow(retentionIndexKey(record), jsonBytes(encodeRecord(record), 'retention index'));
}

function executionReadColumns(): string {
  return `execution, execution_encoding, execution_state, execution_state_encoding, db_record_version,
    next_event_id, workflow_last_write_version, workflow_state, chasm_node_map, chasm_node_map_encoding`;
}

function pageToken(value: Buffer | undefined): Buffer | undefined {
  return value?.length ? Buffer.from(value) : undefined;
}

async function readPages<T>(connection: CassandraConnection, query: string, parameters: readonly unknown[], pageSize = 500): Promise<T[]> {
  const rows: T[] = [];
  for await (const row of iteratePages<T>(connection, query, parameters, pageSize)) rows.push(row);
  return rows;
}

async function* iteratePages<T>(
  connection: CassandraConnection,
  query: string,
  parameters: readonly unknown[],
  pageSize = 500,
): AsyncGenerator<T> {
  let state: Buffer | undefined;
  do {
    const page = await connection.execute(query, parameters, { fetchSize: pageSize, ...(state ? { pageState: state } : {}) });
    for (const row of page.rows as unknown as T[]) yield row;
    state = pageToken(page.pageState ? Buffer.from(page.pageState, 'hex') : undefined);
  } while (state);
}

function validatePage(pageSize: number, offset: number): void {
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000 ||
    !Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(offset + pageSize)) {
    throw new RangeError('Cassandra CHASM execution page size or offset is invalid');
  }
}

function retainChasmExecution(
  heap: ChasmExecutionListEntry[],
  candidate: ChasmExecutionListEntry,
  limit: number,
  compare: (left: ChasmExecutionListEntry, right: ChasmExecutionListEntry) => number,
): void {
  const siftDown = (start: number): void => {
    let parent = start;
    for (;;) {
      const left = parent * 2 + 1;
      const right = left + 1;
      let worst = parent;
      if (left < heap.length && compare(heap[left]!, heap[worst]!) > 0) worst = left;
      if (right < heap.length && compare(heap[right]!, heap[worst]!) > 0) worst = right;
      if (worst === parent) return;
      [heap[parent], heap[worst]] = [heap[worst]!, heap[parent]!];
      parent = worst;
    }
  };

  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compare(heap[parent]!, heap[child]!) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
  } else if (compare(candidate, heap[0]!) < 0) {
    heap[0] = candidate;
    siftDown(0);
  }
}

export class CassandraChasmStore {
  private readonly mutableState: CassandraWorkflowMutableStateStore;

  constructor(
    private readonly connection: CassandraConnection,
    private readonly historyShardCount: () => number,
    private readonly taskIds: CassandraHistoryTaskIdAllocator,
    private readonly replicationMarkerStatements: (
      key: ChasmExecutionKey,
      shardId: number,
      rangeId: bigint,
    ) => Promise<CassandraStatement[]> = async () => [],
  ) {
    this.mutableState = new CassandraWorkflowMutableStateStore(connection);
  }

  async buildReplicationSnapshot(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): Promise<ChasmNamespaceReplicationSnapshot> {
    return this.buildReplicationSnapshotAttempt(namespaceId, businessId, archetypeId, 0);
  }

  private async buildReplicationSnapshotAttempt(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    attempt: number,
  ): Promise<ChasmNamespaceReplicationSnapshot> {
    const baseKey: ChasmExecutionKey = { namespaceId, businessId, archetypeId, runId: '' };
    const shard = this.keyShard(baseKey);
    const current = await this.mutableState.getCurrentExecution(currentKey(baseKey, shard));
    const states = await this.mutableState.getWorkflowExecutionStatesByWorkflow(currentKey(baseKey, shard));
    const requests = await this.readUpdateRequests(baseKey);
    const runIds = new Set(states.map(state => state.runId));
    if (requests.some(request => !runIds.has(request.runId))) {
      throw new TypeError('Cassandra CHASM update request references a missing execution');
    }
    const executions = await mapLimit(states, CHASM_EXECUTION_READ_CONCURRENCY, async state => {
      const key = { ...baseKey, runId: state.runId };
      const stored = await this.mutableState.getWorkflowExecution(executionKey(key, shard));
      if (!stored) throw new Error('Cassandra CHASM execution disappeared while building a replication snapshot');
      const envelope = snapshotEnvelope(stored, this.historyShardCount());
      const tasks = (await this.listChasmTasks(key)).filter(task => task.state !== 'completed').map(task => {
        const { leaseOwner: _leaseOwner, leaseUntil: _leaseUntil, ...queued } = task;
        return { ...queued, state: 'queued' as const };
      });
      return {
        record: envelope.record,
        nodes: envelope.nodes,
        tasks,
        current: current?.runId === state.runId,
        visibility: envelope.visibility,
        updateRequests: requests.filter(request => request.runId === state.runId),
      } satisfies ChasmExecutionReplicationSnapshot;
    });
    if (current && !executions.some(execution => execution.current)) {
      throw new TypeError('Cassandra CHASM current execution pointer references a missing execution');
    }
    executions.sort((left, right) => left.record.startTime - right.record.startTime ||
      compareStringsOrdinal(left.record.runId, right.record.runId));
    const [currentAfter, statesAfter, requestsAfter] = await Promise.all([
      this.mutableState.getCurrentExecution(currentKey(baseKey, shard)),
      this.mutableState.getWorkflowExecutionStatesByWorkflow(currentKey(baseKey, shard)),
      this.readUpdateRequests(baseKey),
    ]);
    let consistent = current?.runId === currentAfter?.runId &&
      states.map(state => state.runId).sort().join('\n') === statesAfter.map(state => state.runId).sort().join('\n') &&
      JSON.stringify(requests) === JSON.stringify(requestsAfter);
    for (const execution of executions) {
      const key = { ...baseKey, runId: execution.record.runId };
      const recordAfter = await this.getChasmExecution(key);
      const tasksAfter = (await this.listChasmTasks(key)).filter(task => task.state !== 'completed').map(task => {
        const { leaseOwner: _leaseOwner, leaseUntil: _leaseUntil, ...queued } = task;
        return { ...queued, state: 'queued' as const };
      });
      if (recordAfter?.transitionCount !== execution.record.transitionCount ||
        JSON.stringify(tasksAfter) !== JSON.stringify(execution.tasks)) consistent = false;
    }
    if (!consistent) {
      if (attempt >= 2) throw new Error('Cassandra CHASM state changed while building its replication snapshot');
      return this.buildReplicationSnapshotAttempt(namespaceId, businessId, archetypeId, attempt + 1);
    }
    return { executions };
  }

  async listNamespaceReplicationSnapshot(namespaceId: string): Promise<ChasmNamespaceReplicationSnapshot> {
    const businesses = await this.listNamespaceBusinessKeys(namespaceId);
    const snapshots = await mapLimit(businesses, CHASM_NAMESPACE_SNAPSHOT_BUSINESS_CONCURRENCY,
      ({ businessId, archetypeId }) => this.buildReplicationSnapshot(namespaceId, businessId, archetypeId));
    return { executions: snapshots.flatMap(snapshot => snapshot.executions) };
  }

  async listNamespaceBusinessKeys(namespaceId: string): Promise<ChasmReplicationBusinessKey[]> {
    const businesses = new Map<string, ChasmReplicationBusinessKey>();
    const shardCount = this.historyShardCount();
    await forEachLimitCount(shardCount, CHASM_NAMESPACE_SNAPSHOT_SHARD_SCAN_CONCURRENCY, async shardIndex => {
      const shard = shardIndex + 1;
      let state: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT workflow_id FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ?`, [
          shard, CHASM_EXECUTION_ROW_TYPE, uuid(namespaceId, 'namespace ID'),
        ], { fetchSize: 500, ...(state ? { pageState: state } : {}) });
        for (const row of page.rows as unknown as Array<Record<string, unknown>>) {
          const storedWorkflowId = text(row.workflow_id, 'execution workflow ID');
          const match = /^__ts_chasm__:([0-9]{10}):([A-Za-z0-9_-]+)$/.exec(storedWorkflowId);
          if (!match) throw new TypeError('Cassandra CHASM execution workflow ID is malformed');
          const archetypeId = Number(match[1]);
          if (!Number.isSafeInteger(archetypeId) || archetypeId <= 0 || archetypeId > 0xffff_ffff) {
            throw new TypeError('Cassandra CHASM archetype ID is invalid');
          }
          let businessId: string;
          try {
            businessId = Buffer.from(match[2]!, 'base64url').toString('utf8');
          } catch (error) {
            throw new TypeError('Cassandra CHASM business ID is malformed', { cause: error });
          }
          if (!businessId || Buffer.from(businessId, 'utf8').toString('base64url') !== match[2]) {
            throw new TypeError('Cassandra CHASM business ID is not canonical base64url');
          }
          businesses.set(JSON.stringify([archetypeId, businessId]), { businessId, archetypeId });
        }
        state = pageToken(page.pageState ? Buffer.from(page.pageState, 'hex') : undefined);
      } while (state);
    });
    return [...businesses.values()].sort((left, right) => left.archetypeId - right.archetypeId ||
      compareStringsOrdinal(left.businessId, right.businessId));
  }

  async deleteNamespaceExecutionData(namespaceId: string, shard: number, rangeId: bigint): Promise<void> {
    if (!namespaceId || !Number.isSafeInteger(shard) || shard < 1 || shard > this.historyShardCount()) {
      throw new TypeError('Cassandra CHASM namespace deletion identity is invalid');
    }
    const namespace = uuid(namespaceId, 'namespace ID');
    const rowTypes = [
      CHASM_TASK_EXECUTION_ROW_TYPE,
      CHASM_EXECUTION_ROW_TYPE,
      CHASM_CURRENT_EXECUTION_ROW_TYPE,
      CHASM_UPDATE_REQUEST_ROW_TYPE,
      CHASM_DELETION_INDEX_ROW_TYPE,
      CHASM_RETENTION_ROW_TYPE,
      CHASM_CREATE_REQUEST_ROW_TYPE,
    ];
    for (const rowType of rowTypes) {
      for (;;) {
        const page = await this.connection.execute(`SELECT workflow_id, run_id, visibility_ts, task_id FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? LIMIT 100`, [shard, rowType, namespace]);
        const rows = page.rows as unknown as Array<{
          workflow_id: string;
          run_id: unknown;
          visibility_ts: unknown;
          task_id: bigint | number | string;
        }>;
        if (rows.length === 0) break;
        const statements: CassandraStatement[] = [];
        const taskIds = rows.map(row => cassandraInt64(row.task_id, 'CHASM namespace task ID'));
        const storedTasks = rowType === CHASM_TASK_EXECUTION_ROW_TYPE
          ? await mapLimit(taskIds, CHASM_EXECUTION_SNAPSHOT_TASK_CONCURRENCY, async taskId =>
            (await this.readTask(shard, taskId))?.task)
          : [];
        for (const [index, row] of rows.entries()) {
          const taskId = taskIds[index]!;
          const task = storedTasks[index];
          if (task) {
            if (task.namespaceId !== namespaceId) {
              throw new TypeError('Cassandra CHASM namespace task index belongs to another namespace');
            }
            const locator = parseTaskLocator(task.id);
            if (!locator || locator.shardId !== shard || locator.taskId !== taskId) {
              throw new TypeError('Cassandra CHASM namespace task ID does not match its task row');
            }
            statements.push(deleteNamespaceRow(taskIdKey(shard, taskId)));
            if (task.state === 'queued') {
              statements.push(deleteNamespaceRow(taskDispatchKey(task, shard, taskId, task.availableAt)));
            } else if (task.state === 'leased') {
              if (task.leaseUntil === undefined) throw new TypeError('Leased Cassandra CHASM task has no lease deadline');
              statements.push(deleteNamespaceRow(taskDispatchKey(task, shard, taskId, task.leaseUntil)));
            }
          }
          statements.push(deleteNamespaceRow([
            shard, rowType, namespace, row.workflow_id, row.run_id, row.visibility_ts, taskId,
          ]));
        }
        if (!await commitCassandraHistoryShardBatch(this.connection, shard, rangeId, statements)) {
          throw new Error(`Cassandra CHASM namespace rows changed while deleting namespace ${namespaceId}`);
        }
      }
    }
  }

  private prepareReplicatedBusinessSnapshot(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    snapshot: ChasmNamespaceReplicationSnapshot,
  ): {
    baseKey: ChasmExecutionKey;
    shard: number;
    incoming: Map<string, ChasmExecutionReplicationSnapshot>;
    currentRunId: string | undefined;
  } {
    if (!namespaceId || !businessId || !Number.isSafeInteger(archetypeId) || archetypeId <= 0) {
      throw new TypeError('Cassandra CHASM replication business identity is invalid');
    }
    const baseKey: ChasmExecutionKey = { namespaceId, businessId, archetypeId, runId: '' };
    const shard = this.keyShard(baseKey);
    const incoming = new Map<string, ChasmExecutionReplicationSnapshot>();
    const requestIds = new Set<string>();
    let currentRunId: string | undefined;
    for (const entry of snapshot.executions) {
      const source = entry.record;
      if (source.namespaceId !== namespaceId || source.businessId !== businessId || source.archetypeId !== archetypeId ||
        incoming.has(source.runId)) {
        throw new TypeError('Cassandra CHASM replication execution identity is inconsistent or duplicated');
      }
      const record = { ...source, historyShardId: shard };
      validateExecution(record, record.transitionCount, this.historyShardCount());
      uuid(record.runId, 'replicated run ID');
      if (entry.current === true) {
        if (currentRunId !== undefined) throw new TypeError('Cassandra CHASM replication snapshot has multiple current runs');
        currentRunId = record.runId;
      }
      for (const node of entry.nodes) validateNode(record, node, node.lastUpdateTransitionCount);
      for (const task of entry.tasks) {
        if (task.state !== 'queued') throw new TypeError('Replicated Cassandra CHASM tasks must be queued');
        validateTask(record, task, task.transitionCount);
      }
      if (entry.visibility) validateVisibility(entry.visibility);
      for (const request of entry.updateRequests) {
        if (request.namespaceId !== namespaceId || request.businessId !== businessId ||
          request.archetypeId !== archetypeId || request.runId !== record.runId || !request.requestId) {
          throw new TypeError('Cassandra CHASM replication update request identity is inconsistent');
        }
        if (requestIds.has(request.requestId)) {
          throw new TypeError('Cassandra CHASM replication update request ID is duplicated');
        }
        requestIds.add(request.requestId);
      }
      incoming.set(record.runId, { ...entry, record });
    }
    return { baseKey, shard, incoming, currentRunId };
  }

  validateReplicatedBusinessSnapshot(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    snapshot: ChasmNamespaceReplicationSnapshot,
  ): void {
    this.prepareReplicatedBusinessSnapshot(namespaceId, businessId, archetypeId, snapshot);
  }

  async replaceReplicatedBusinessSnapshot(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    snapshot: ChasmNamespaceReplicationSnapshot,
    rangeId: bigint,
  ): Promise<boolean> {
    const { baseKey, shard, incoming, currentRunId } = this.prepareReplicatedBusinessSnapshot(
      namespaceId, businessId, archetypeId, snapshot,
    );

    const currentKeyValue = currentKey(baseKey, shard);
    const existingStates = await this.mutableState.getWorkflowExecutionStatesByWorkflow(currentKeyValue);
    const existingRecords = await mapLimit(existingStates, CHASM_EXECUTION_READ_CONCURRENCY, async state => {
      const key = { ...baseKey, runId: state.runId };
      const stored = await this.mutableState.getWorkflowExecution(executionKey(key, shard));
      if (!stored) return undefined;
      return snapshotEnvelope(stored, this.historyShardCount()).record;
    });

    const requestDeleteStatements = await this.requestDeletionStatements(baseKey, shard);
    if (requestDeleteStatements.length > 0 && !await commitCassandraHistoryShardBatch(
      this.connection, shard, rangeId, requestDeleteStatements,
    )) return false;

    for (let index = 0; index < existingStates.length; index += 1) {
      const state = existingStates[index]!;
      if (incoming.has(state.runId)) continue;
      const record = existingRecords[index];
      if (!record) continue;
      const tasks = await this.listChasmTasks({ ...baseKey, runId: state.runId });
      const statements: CassandraStatement[] = [{
        query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
          AND run_id = ? AND visibility_ts = ? AND task_id = ? IF db_record_version = ?`,
        parameters: [...this.executionKeyParameters({ ...baseKey, runId: state.runId }, shard),
          BigInt(record.transitionCount)],
      }];
      if (record.closeTime !== undefined) statements.push(deleteRow(retentionIndexKey(record)));
      statements.push(...this.taskDeletionStatements({ ...baseKey, runId: state.runId }, shard, tasks));
      if (!await commitCassandraHistoryShardBatch(this.connection, shard, rangeId, statements)) return false;
    }

    for (const entry of incoming.values()) {
      const record = entry.record;
      const key = { ...baseKey, runId: record.runId };
      const previousRecord = await this.getChasmExecution(key);
      const previousTasks = await this.listChasmTasks(key);
      const preparedTasks = await this.prepareTasks(record, entry.tasks, rangeId);
      const statements: CassandraStatement[] = [
        ...this.taskDeletionStatements(key, shard, previousTasks),
        ...(previousRecord?.closeTime !== undefined && previousRecord.closeTime !== record.closeTime
          ? [deleteRow(retentionIndexKey(previousRecord))] : []),
        ...(record.closeTime !== undefined && previousRecord?.closeTime !== record.closeTime
          ? [retentionIndexStatement(record)!] : []),
        ...(record.createRequestId ? [createRequestStatement(record)] : []),
        ...entry.updateRequests.map(request => updateRequestStatement(
          key, request.requestId, shard, request.runId, request.created,
        )),
        ...preparedTasks.flatMap(item => item.task.kind === 'system' &&
          item.task.destination === 'chasm.delete-execution' ? [{
            query: `INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id,
              task_data, task_encoding, visibility_ts, task_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
            parameters: deletionIndexKey(key, item.task.taskTypeId, shard).slice(0, 5).concat(
              jsonBytes({ taskId: item.task.id }, 'deletion task index'), JSON_ENCODING,
              deletionIndexKey(key, item.task.taskTypeId, shard).slice(5)),
          }] : []),
        ...preparedTasks.flatMap(task => task.statements),
      ];
      const applied = await this.mutableState.replicateWorkflowExecutionSnapshot(
        executionSnapshot(record, entry.visibility, entry.nodes),
        rangeId,
        entry.current === true,
        statements,
      );
      if (!applied) return false;
    }

    if (currentRunId === undefined && !await this.mutableState.clearReplicatedCurrentExecution(currentKeyValue, rangeId)) {
      return false;
    }
    return true;
  }

  async createChasmExecution(
    input: { record: ChasmExecutionRecord; nodes: ChasmNodeRecord[]; tasks?: ChasmTaskRecord[]; visibility?: ChasmVisibilitySnapshot },
    rangeId: bigint,
    updateRequestId?: string,
  ): Promise<boolean> {
    const { record } = input;
    validateExecution(record, 1, this.historyShardCount());
    uuid(record.runId, 'run ID');
    for (const node of input.nodes) validateNode(record, node, record.transitionCount);
    for (const task of input.tasks ?? []) validateTask(record, task, record.transitionCount);
    if (input.visibility) validateVisibility(input.visibility);
    if (updateRequestId && await this.getUpdateRequest(record, updateRequestId)) return false;
    if (!updateRequestId && record.createRequestId && await this.getCreateRequest(record, record.createRequestId)) return false;

    const currentKeyValue = currentKey(record, record.historyShardId);
    const current = await this.mutableState.getCurrentExecution(currentKeyValue);
    let expectation: Parameters<CassandraWorkflowMutableStateStore['createWorkflowExecution']>[0]['expectedCurrentExecution'];
    if (!current) expectation = { kind: 'missing' };
    else {
      const currentExecution = await this.getChasmExecution({ ...record, runId: current.runId });
      if (!currentExecution) return false;
      if (!currentExecutionMatches(current, currentExecution)) return false;
      if (currentExecution.state === 'running' || currentExecution.state === 'paused') return false;
      expectation = {
        kind: 'previous',
        runId: current.runId,
        workflowLastWriteVersion: current.workflowLastWriteVersion,
        workflowState: current.workflowState,
      };
    }

    const prepared = await this.prepareTasks(record, input.tasks ?? [], rangeId);
    const retentionIndex = retentionIndexStatement(record);
    const additionalStatements = [
      ...prepared.flatMap(item => item.statements),
      ...(retentionIndex ? [retentionIndex] : []),
    ];
    additionalStatements.push(...await this.replicationMarkerStatements(record, record.historyShardId, rangeId));
    if (updateRequestId) {
      additionalStatements.push(updateRequestStatement(record, updateRequestId, record.historyShardId, record.runId, true));
    }
    // A run started by UpdateWithStart also records its create request ID, so a retried plain start of the same
    // request is deduplicated (the SQL stores keep create_request_id on the run). UpdateWithStart itself
    // deduplicates by its update request ID, so an existing create request row (whose IF NOT EXISTS insert
    // would fail the batch) is left as it is.
    if (record.createRequestId && (!updateRequestId || !await this.getCreateRequest(record, record.createRequestId))) {
      additionalStatements.push(createRequestStatement(record));
    }
    return this.mutableState.createWorkflowExecution({
      snapshot: executionSnapshot(record, input.visibility, input.nodes),
      expectedShardRangeId: rangeId,
      expectedCurrentExecution: expectation,
      additionalStatements,
    });
  }

  async getChasmExecution(key: ChasmExecutionKey): Promise<ChasmExecutionRecord | undefined> {
    const snapshot = await this.mutableState.getWorkflowExecution(executionKey(key, this.keyShard(key)));
    return snapshot ? snapshotEnvelope(snapshot, this.historyShardCount()).record : undefined;
  }

  async getChasmExecutionWithVisibility(key: ChasmExecutionKey): Promise<ChasmExecutionListEntry | undefined> {
    const snapshot = await this.mutableState.getWorkflowExecution(executionKey(key, this.keyShard(key)));
    if (!snapshot) return undefined;
    const { record, visibility } = snapshotEnvelope(snapshot, this.historyShardCount());
    return {
      ...record,
      ...(visibility.memo === undefined ? {} : { memo: visibility.memo }),
      searchAttributes: visibility.searchAttributes,
    };
  }

  async getCurrentChasmExecution(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
  ): Promise<ChasmExecutionRecord | undefined> {
    const key = { namespaceId, businessId, archetypeId };
    const current = await this.mutableState.getCurrentExecution(currentKey(key, this.keyShard(key)));
    if (!current) return undefined;
    const record = await this.getChasmExecution({ ...key, runId: current.runId });
    return record && currentExecutionMatches(current, record) ? record : undefined;
  }

  async getChasmExecutionByCreateRequest(
    namespaceId: string, businessId: string, archetypeId: number, requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    if (!requestId) return undefined;
    const key: ChasmExecutionKey = { namespaceId, businessId, archetypeId, runId: '' };
    const request = await this.getCreateRequest(key, requestId);
    return request ? this.getChasmExecution({ ...key, runId: request.runId }) : undefined;
  }

  async getChasmUpdateWithStartRequest(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    requestId: string,
  ): Promise<ChasmExecutionRecord | undefined> {
    if (!requestId) return undefined;
    const key: ChasmExecutionKey = { namespaceId, businessId, archetypeId, runId: '' };
    const request = await this.getUpdateRequest(key, requestId);
    return request ? this.getChasmExecution({ ...key, runId: request.runId }) : undefined;
  }

  async listChasmNodes(key: ChasmExecutionKey): Promise<ChasmNodeRecord[]> {
    const snapshot = await this.mutableState.getWorkflowExecution(executionKey(key, this.keyShard(key)));
    if (!snapshot) return [];
    const { record, nodes } = snapshotEnvelope(snapshot, this.historyShardCount());
    return nodes.map(node => {
      validateNode(record, node, node.lastUpdateTransitionCount);
      return node;
    });
  }

  async listChasmTasks(key: ChasmExecutionKey): Promise<ChasmTaskRecord[]> {
    const shard = this.keyShard(key);
    const tasks: ChasmTaskRecord[] = [];
    let state: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT task_id FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ?`, [shard, CHASM_TASK_EXECUTION_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'),
        workflowId(key), uuid(key.runId, 'run ID'), CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP], {
        fetchSize: 500,
        ...(state ? { pageState: state } : {}),
      });
      const pageTasks = await mapLimit(page.rows as unknown as Array<Record<string, unknown>>,
        CHASM_EXECUTION_SNAPSHOT_TASK_CONCURRENCY, async row => {
          const taskId = cassandraInt64(row.task_id as bigint | number | string, 'task ID');
          const stored = await this.readTask(shard, taskId);
          return stored?.task;
        });
      for (const task of pageTasks) if (task) tasks.push(task);
      state = pageToken(page.pageState ? Buffer.from(page.pageState, 'hex') : undefined);
    } while (state);
    const present = tasks;
    for (const task of present) {
      if (task.namespaceId !== key.namespaceId || task.businessId !== key.businessId ||
        task.archetypeId !== key.archetypeId || task.runId !== key.runId) {
        throw new TypeError('Cassandra CHASM task index does not match its execution');
      }
    }
    return present
      .sort((left, right) => left.transitionCount - right.transitionCount || left.transitionOffset - right.transitionOffset ||
        compareStringsOrdinal(left.id, right.id));
  }

  async getTimeSkippingTarget(
    shard: number,
    taskTypeIds: number[],
    now: number,
    targetTime: number,
    leaseNow: number,
    leaseMs: number,
  ): Promise<ChasmTimeSkippingTarget> {
    if (!Number.isSafeInteger(shard) || shard < 1 || shard > this.historyShardCount() ||
      !Number.isSafeInteger(now) || !Number.isSafeInteger(targetTime) || targetTime < now ||
      !Number.isSafeInteger(leaseNow) || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(leaseNow + leaseMs) ||
      taskTypeIds.some(id => !Number.isSafeInteger(id) || id <= 0 || id > 0xffff_ffff)) {
      throw new TypeError('Cassandra CHASM time-skipping request is invalid');
    }
    let nextTime: number | undefined;
    const queryLowerBound = Math.min(now, leaseNow);

    for (const taskTypeId of [...new Set(taskTypeIds)]) {
      taskTypeKey(taskTypeId);
    const dueRows = await readPages<Record<string, unknown>>(this.connection, `SELECT task_id FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts <= ? LIMIT 1`, [shard, CHASM_TASK_DISPATCH_ROW_TYPE, CHASM_TASK_SENTINEL_NAMESPACE,
        taskTypeKey(taskTypeId), CHASM_TASK_SENTINEL_RUN, new Date(now)]);
      if (dueRows.length > 0) {
        const taskId = cassandraInt64(dueRows[0]!.task_id as bigint | number | string, 'task ID');
        const task = (await this.readTask(shard, taskId))?.task;
        if (task && task.taskTypeId === taskTypeId && task.state !== 'completed') return { blocked: true };
      }

      // A leased task's dispatch row sits at its lease expiration, and a renewed lease (heartbeats) can end any
      // time after leaseNow + leaseMs, so every later dispatch row is checked: any active lease blocks skipping,
      // as `state = 'leased'` does on the SQL stores.
      const activeLeaseRows = await readPages<Record<string, unknown>>(this.connection, `SELECT task_id FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts > ?`, [shard, CHASM_TASK_DISPATCH_ROW_TYPE, CHASM_TASK_SENTINEL_NAMESPACE,
        taskTypeKey(taskTypeId), CHASM_TASK_SENTINEL_RUN, new Date(queryLowerBound)]);
      for (const row of activeLeaseRows) {
        const taskId = cassandraInt64(row.task_id as bigint | number | string, 'task ID');
        const stored = await this.readTask(shard, taskId);
        if (stored?.task.taskTypeId === taskTypeId && stored.task.state === 'leased') return { blocked: true };
      }

      const nextRows = await readPages<Record<string, unknown>>(this.connection, `SELECT task_id FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts > ? AND visibility_ts <= ? LIMIT 1`, [shard, CHASM_TASK_DISPATCH_ROW_TYPE, CHASM_TASK_SENTINEL_NAMESPACE,
        taskTypeKey(taskTypeId), CHASM_TASK_SENTINEL_RUN, new Date(now), new Date(targetTime)]);
      if (nextRows.length > 0) {
        const taskId = cassandraInt64(nextRows[0]!.task_id as bigint | number | string, 'task ID');
        const task = (await this.readTask(shard, taskId))?.task;
        if (task?.taskTypeId === taskTypeId && task.state === 'leased') return { blocked: true };
        if (task?.taskTypeId === taskTypeId && task.state === 'queued' &&
          (nextTime === undefined || task.availableAt < nextTime)) nextTime = task.availableAt;
      }
    }
    return nextTime === undefined ? { blocked: false } : { blocked: false, targetTime: nextTime };
  }

  async getChasmTaskIdentity(id: string): Promise<{ namespaceId: string; historyShardId: number } | undefined> {
    const locator = parseTaskLocator(id);
    if (!locator || locator.shardId > this.historyShardCount()) return undefined;
    const stored = await this.readTask(locator.shardId, locator.taskId);
    return stored ? { namespaceId: stored.task.namespaceId, historyShardId: locator.shardId } : undefined;
  }

  async leaseChasmTask(
    now: number,
    leaseMs: number,
    leaseOwner: string,
    taskTypeIds: number[],
    shard: number,
    rangeId: bigint,
    withNamespaceProgressLock: <T>(namespaceId: string, operation: () => Promise<T>) => Promise<T>,
    leaseNow = now,
  ): Promise<ChasmTaskRecord | undefined> {
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(leaseMs) || leaseMs < 1 || !leaseOwner ||
      !Number.isSafeInteger(shard) || shard < 1 || shard > this.historyShardCount() ||
      !Number.isSafeInteger(leaseNow) || !Number.isSafeInteger(leaseNow + leaseMs) ||
      taskTypeIds.some(id => !Number.isSafeInteger(id) || id <= 0 || id > 0xffff_ffff)) {
      throw new TypeError('Cassandra CHASM task lease request is invalid');
    }
    const candidates: Array<{ taskId: bigint; availableAt: number }> = [];
    for (const taskTypeId of [...new Set(taskTypeIds)]) {
      const result = await this.connection.execute(`SELECT task_id, visibility_ts FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts <= ? LIMIT 200`, [shard, CHASM_TASK_DISPATCH_ROW_TYPE, CHASM_TASK_SENTINEL_NAMESPACE,
        taskTypeKey(taskTypeId), CHASM_TASK_SENTINEL_RUN, new Date(Math.max(now, leaseNow))]);
      for (const row of result.rows) {
        if (!(row.visibility_ts instanceof Date)) throw new TypeError('Cassandra CHASM task dispatch time must be a timestamp');
        candidates.push({
          taskId: cassandraInt64(row.task_id as bigint | number | string, 'task ID'),
          availableAt: row.visibility_ts.getTime(),
        });
      }
    }
    candidates.sort((left, right) => left.availableAt - right.availableAt || (left.taskId < right.taskId ? -1 : left.taskId > right.taskId ? 1 : 0));
    for (const candidate of candidates) {
      const stored = await this.readTask(shard, candidate.taskId);
      if (!stored) continue;
      const previous = stored.task;
      if (!taskTypeIds.includes(previous.taskTypeId)) continue;
      const isQueued = previous.state === 'queued' && previous.availableAt === candidate.availableAt &&
        previous.availableAt <= now;
      const isExpiredLease = previous.state === 'leased' && previous.leaseUntil === candidate.availableAt &&
        previous.leaseUntil <= leaseNow;
      if (!isQueued && !isExpiredLease) continue;
      try {
        const attempt = previous.attempt + 1;
        if (!Number.isSafeInteger(attempt)) throw new RangeError('Cassandra CHASM task attempt exceeds the safe integer range');
        const next: ChasmTaskRecord = {
          ...previous,
          state: 'leased',
          attempt,
          leaseOwner,
          leaseUntil: leaseNow + leaseMs,
        };
        const applied = await withNamespaceProgressLock(previous.namespaceId, () =>
          this.commitTaskMutation(shard, rangeId, stored, next, [
            deleteRow(taskDispatchKey(previous, shard, candidate.taskId, candidate.availableAt)),
            insertRow(taskDispatchKey(next, shard, candidate.taskId), Buffer.from(next.id, 'utf8')),
          ]));
        if (applied) return next;
      } catch (error) {
        if (error instanceof NamespaceProgressStoppedError) continue;
        throw error;
      }
    }
    return undefined;
  }

  async renewChasmTaskLease(
    id: string, leaseOwner: string, attempt: number, now: number, leaseUntil: number, rangeId: bigint,
  ): Promise<boolean> {
    const locator = parseTaskLocator(id);
    if (!locator || locator.shardId > this.historyShardCount() || !leaseOwner || !Number.isSafeInteger(now) ||
      !Number.isSafeInteger(attempt) || attempt < 1 || !Number.isSafeInteger(leaseUntil) || leaseUntil <= now) {
      throw new TypeError('Cassandra CHASM task lease renewal is invalid');
    }
    const stored = await this.readTask(locator.shardId, locator.taskId);
    if (!stored) return false;
    const previous = stored.task;
    if (previous.state !== 'leased' || previous.leaseOwner !== leaseOwner || previous.attempt !== attempt ||
      previous.leaseUntil === undefined ||
      previous.leaseUntil <= now || leaseUntil <= previous.leaseUntil) return false;
    const next = { ...previous, leaseUntil };
    return this.commitTaskMutation(locator.shardId, rangeId, stored, next, [
      deleteRow(taskDispatchKey(previous, locator.shardId, locator.taskId, previous.leaseUntil)),
      insertRow(taskDispatchKey(next, locator.shardId, locator.taskId), Buffer.from(next.id, 'utf8')),
    ]);
  }

  async completeChasmTask(id: string, leaseOwner: string, attempt: number, rangeId: bigint): Promise<boolean> {
    const locator = parseTaskLocator(id);
    if (!locator || locator.shardId > this.historyShardCount() || !leaseOwner ||
      !Number.isSafeInteger(attempt) || attempt < 1) return false;
    const stored = await this.readTask(locator.shardId, locator.taskId);
    if (!stored) return false;
    const previous = stored.task;
    if (previous.state !== 'leased' || previous.leaseOwner !== leaseOwner || previous.attempt !== attempt ||
      previous.leaseUntil === undefined) return false;
    const next: ChasmTaskRecord = { ...previous, state: 'completed' };
    delete next.leaseOwner;
    delete next.leaseUntil;
    return this.commitTaskMutation(locator.shardId, rangeId, stored, next, [
      deleteRow(taskDispatchKey(previous, locator.shardId, locator.taskId, previous.leaseUntil)),
    ], true);
  }

  async retryChasmTask(
    id: string, leaseOwner: string, attempt: number, availableAt: number, rangeId: bigint,
  ): Promise<boolean> {
    const locator = parseTaskLocator(id);
    if (!locator || locator.shardId > this.historyShardCount() || !leaseOwner ||
      !Number.isSafeInteger(attempt) || attempt < 1 || !Number.isSafeInteger(availableAt) || availableAt < 0) {
      throw new TypeError('Cassandra CHASM task retry request is invalid');
    }
    const stored = await this.readTask(locator.shardId, locator.taskId);
    if (!stored) return false;
    const previous = stored.task;
    if (previous.state !== 'leased' || previous.leaseOwner !== leaseOwner || previous.attempt !== attempt ||
      previous.leaseUntil === undefined) return false;
    const next: ChasmTaskRecord = { ...previous, state: 'queued', availableAt };
    delete next.leaseOwner;
    delete next.leaseUntil;
    return this.commitTaskMutation(locator.shardId, rangeId, stored, next, [
      deleteRow(taskDispatchKey(previous, locator.shardId, locator.taskId, previous.leaseUntil)),
      insertRow(taskDispatchKey(next, locator.shardId, locator.taskId), Buffer.from(next.id, 'utf8')),
    ], true);
  }

  async scheduleChasmDeletion(key: ChasmExecutionKey, taskTypeId: number, now: number, rangeId: bigint): Promise<boolean> {
    return await this.scheduleChasmDeletionOutcome(key, taskTypeId, now, rangeId) !== 'not-scheduled';
  }

  /**
   * Schedules the deletion task of a closed run: 'scheduled' when this call wrote it, 'already-scheduled' when a
   * queued or leased deletion task of this type exists (retention counts only new work), else 'not-scheduled'.
   */
  async scheduleChasmDeletionOutcome(
    key: ChasmExecutionKey,
    taskTypeId: number,
    now: number,
    rangeId: bigint,
  ): Promise<'scheduled' | 'already-scheduled' | 'not-scheduled'> {
    if (!Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff ||
      !Number.isSafeInteger(now) || now < 0) throw new TypeError('Cassandra CHASM deletion schedule is invalid');
    const record = await this.getChasmExecution(key);
    if (!record || record.state === 'running' || record.state === 'paused') return 'not-scheduled';
    const shard = record.historyShardId;
    const tasks = await this.listChasmTasks(key);
    if (tasks.some(task => task.taskTypeId === taskTypeId && task.kind === 'system' &&
      task.destination === 'chasm.delete-execution' && (task.state === 'queued' || task.state === 'leased'))) {
      return 'already-scheduled';
    }
    const nextOffset = tasks.filter(task => task.transitionCount === record.transitionCount)
      .reduce((max, task) => Math.max(max, task.transitionOffset + 1), 0);
    const task: ChasmTaskRecord = {
      ...key,
      id: '',
      path: [],
      taskTypeId,
      kind: 'system',
      destination: 'chasm.delete-execution',
      scheduledTime: now,
      availableAt: now,
      transitionCount: record.transitionCount,
      transitionOffset: nextOffset,
      state: 'queued',
      attempt: 0,
      data: new TextEncoder().encode('{}'),
      dataEncoding: 'json/plain',
    };
    const prepared = await this.prepareTasks(record, [task], rangeId);
    const item = prepared[0]!;
    const statements = [
      {
        query: `INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id, task_data, task_encoding, visibility_ts, task_id)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
        parameters: deletionIndexKey(key, taskTypeId, shard).slice(0, 5).concat(
          jsonBytes({ taskId: item.task.id }, 'deletion task index'), JSON_ENCODING,
          deletionIndexKey(key, taskTypeId, shard).slice(5)),
      },
      ...item.statements,
    ];
    statements.push(...await this.replicationMarkerStatements(record, shard, rangeId));
    const applied = await commitCassandraHistoryShardBatch(this.connection, shard, rangeId, statements);
    if (applied) return 'scheduled';
    const existing = await this.connection.execute(`SELECT task_data FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, deletionIndexKey(key, taskTypeId, shard));
    if (!existing.rows[0]?.task_data) return 'not-scheduled';
    const index = parseJson(existing.rows[0].task_data, 'deletion task index');
    const id = text(index.taskId, 'deletion task ID');
    const located = parseTaskLocator(id);
    const current = located ? await this.readTask(shard, located.taskId) : undefined;
    return current?.task.state === 'queued' || current?.task.state === 'leased' ? 'already-scheduled' : 'not-scheduled';
  }

  async deleteChasmExecution(
    taskId: string,
    leaseOwner: string,
    attempt: number,
    taskTypeId: number,
    rangeId: bigint,
    assertNamespaceCanProgress: (namespaceId: string) => Promise<void>,
  ): Promise<boolean> {
    const locator = parseTaskLocator(taskId);
    if (!locator || locator.shardId > this.historyShardCount() || !leaseOwner ||
      !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isSafeInteger(taskTypeId) || taskTypeId <= 0 || taskTypeId > 0xffff_ffff) return false;
    const claimed = await this.readTask(locator.shardId, locator.taskId);
    if (!claimed) return true;
    if (claimed.task.taskTypeId !== taskTypeId || claimed.task.kind !== 'system' || claimed.task.state !== 'leased' ||
      claimed.task.leaseOwner !== leaseOwner || claimed.task.attempt !== attempt || claimed.task.leaseUntil === undefined) return false;
    const key: ChasmExecutionKey = {
      namespaceId: claimed.task.namespaceId,
      businessId: claimed.task.businessId,
      archetypeId: claimed.task.archetypeId,
      runId: claimed.task.runId,
    };
    const record = await this.getChasmExecution(key);
    if (!record) return this.completeChasmTask(taskId, leaseOwner, attempt, rangeId);
    if (record.state === 'running' || record.state === 'paused') return false;
    await assertNamespaceCanProgress(key.namespaceId);
    const tasks = await this.listChasmTasks(key);
    const shard = this.keyShard(key);
    const version = BigInt(record.transitionCount);
    const statements: CassandraStatement[] = [{
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ? IF db_record_version = ?`,
      parameters: [...this.executionKeyParameters(key, shard), version],
    }];
    if (record.closeTime !== undefined) statements.push(deleteRow(retentionIndexKey(record)));
    for (const task of tasks) {
      const parsed = parseTaskLocator(task.id);
      if (!parsed) continue;
      const taskIdValue = parsed.taskId;
      const stored = await this.readTask(shard, taskIdValue);
      if (!stored) continue;
      const canonicalKey = taskIdKey(shard, taskIdValue);
      if (task.id === taskId) {
        if (!stored.data.equals(claimed.data)) return false;
        statements.push({
          query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
            AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
          parameters: [...canonicalKey, claimed.data, JSON_ENCODING],
        });
      } else {
        statements.push(deleteRow(canonicalKey));
      }
      statements.push(deleteRow(taskExecutionKey(task, shard, taskIdValue)));
      if (task.state === 'queued') statements.push(deleteRow(taskDispatchKey(task, shard, taskIdValue, task.availableAt)));
      else if (task.state === 'leased' && task.leaseUntil !== undefined) {
        statements.push(deleteRow(taskDispatchKey(task, shard, taskIdValue, task.leaseUntil)));
      }
      if (task.kind === 'system' && task.destination === 'chasm.delete-execution') {
        statements.push(deleteRow(deletionIndexKey(key, task.taskTypeId, shard)));
      }
    }

    const requestPrefix = `${workflowId(key)}:request:`;
    for (const requestRowType of [CHASM_UPDATE_REQUEST_ROW_TYPE, CHASM_CREATE_REQUEST_ROW_TYPE]) {
      const requestRows = await readPages<Record<string, unknown>>(this.connection, `SELECT workflow_id FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`,
      [shard, requestRowType, uuid(key.namespaceId, 'namespace ID'), requestPrefix, `${requestPrefix}\uffff`]);
      for (const request of requestRows) {
        statements.push(deleteRow([
          shard, requestRowType, uuid(key.namespaceId, 'namespace ID'),
          text(request.workflow_id, 'request workflow ID'), CASSANDRA_CURRENT_EXECUTION_RUN_ID,
          CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, BigInt(key.archetypeId),
        ]));
      }
    }

    const currentKeyValue = currentKey(key, shard);
    const current = await this.mutableState.getCurrentExecution(currentKeyValue);
    if (current?.runId === key.runId) {
      if (!currentExecutionMatches(current, record)) return false;
      const remaining = (await this.mutableState.getWorkflowExecutionStatesByWorkflow(currentKeyValue))
        .filter(item => item.runId !== key.runId)
        .map(item => item.runId);
      const candidates = await mapLimit(remaining, CHASM_EXECUTION_READ_CONCURRENCY, runId =>
        this.mutableState.getWorkflowExecution(executionKey({ ...key, runId }, shard)));
      const latest = candidates.filter((item): item is CassandraWorkflowExecutionRecord => item !== undefined)
        .map(item => ({ snapshot: item, envelope: snapshotEnvelope(item, this.historyShardCount()) }))
        .sort((left, right) => right.envelope.record.startTime - left.envelope.record.startTime ||
          compareStringsOrdinal(right.envelope.record.runId, left.envelope.record.runId))[0];
      const currentKeyParameters = this.currentExecutionKeyParameters(key, shard);
      const currentCondition = [
        ...currentKeyParameters,
        uuid(key.runId, 'deleted current run ID'),
        current.workflowLastWriteVersion,
        current.workflowState,
      ];
      if (latest) {
        statements.push({
          query: `UPDATE executions SET current_run_id = ?, execution_state = ?, execution_state_encoding = ?,
            workflow_last_write_version = ?, workflow_state = ?
            WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
              AND visibility_ts = ? AND task_id = ?
            IF current_run_id = ? AND workflow_last_write_version = ? AND workflow_state = ?`,
          parameters: [uuid(latest.envelope.record.runId, 'replacement run ID'),
            Buffer.from(latest.snapshot.executionState.data), latest.snapshot.executionState.encoding,
            BigInt(latest.envelope.record.transitionCount), STATE_CODES[latest.envelope.record.state],
            ...currentCondition],
        });
      } else {
        statements.push({
          query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
            AND run_id = ? AND visibility_ts = ? AND task_id = ?
            IF current_run_id = ? AND workflow_last_write_version = ? AND workflow_state = ?`,
          parameters: currentCondition,
        });
      }
    }
    statements.push(...await this.replicationMarkerStatements(key, shard, rangeId));
    return commitCassandraHistoryShardBatch(this.connection, shard, rangeId, statements);
  }

  async listChasmExecutions(filter: ChasmExecutionFilter, pageSize: number, offset: number): Promise<ChasmExecutionListEntry[]> {
    validatePage(pageSize, offset);
    const limit = offset + pageSize;
    const compare = (left: ChasmExecutionListEntry, right: ChasmExecutionListEntry): number =>
      compareExecutions(left, right, filter.orderBy);
    const records: ChasmExecutionListEntry[] = [];
    for await (const record of this.scanExecutions(filter)) {
      retainChasmExecution(records, record, limit, compare);
    }
    records.sort(compare);
    return records.slice(offset, limit);
  }

  async listChasmExecutionsPage(
    filter: ChasmExecutionFilter,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): Promise<ChasmExecutionPage> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000 || filter.orderBy?.length ||
      cursor && (!cursor.businessId || !cursor.runId || !Number.isSafeInteger(cursor.historyShardId) ||
        cursor.historyShardId! < 1 || cursor.historyShardId! > this.historyShardCount() ||
        workflowHistoryShardId(filter.namespaceId, cursor.businessId, this.historyShardCount()) !== cursor.historyShardId)) {
      throw new RangeError('Cassandra CHASM execution cursor page is invalid');
    }
    const records: ChasmExecutionListEntry[] = [];
    let hasMore = false;
    for await (const record of this.scanExecutionsAfter(filter, cursor)) {
      if (records.length === pageSize) {
        hasMore = true;
        break;
      }
      records.push(record);
    }
    const last = records.at(-1);
    return {
      records,
      hasMore,
      ...(last ? {
        nextCursor: {
          businessId: last.businessId,
          runId: last.runId,
          historyShardId: last.historyShardId,
        },
      } : {}),
    };
  }

  async visitChasmExecutions(
    filter: ChasmExecutionFilter,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    for await (const entry of this.scanExecutions(filter)) await visitor(entry);
  }

  async listActiveChasmExecutions(namespaceId: string, archetypeId: number): Promise<ChasmExecutionListEntry[]> {
    if (!namespaceId || !Number.isSafeInteger(archetypeId) || archetypeId <= 0 || archetypeId > 0xffff_ffff) {
      throw new TypeError('Cassandra CHASM active execution identity is invalid');
    }
    const shardCount = this.historyShardCount();
    const prefix = archetypePrefix(archetypeId);
    const upper = `${prefix}\uffff`;
    const records: ChasmExecutionListEntry[] = [];
    await forEachLimitCount(shardCount, CHASM_NAMESPACE_SNAPSHOT_SHARD_SCAN_CONCURRENCY, async shardIndex => {
      const shard = shardIndex + 1;
      const candidates: Array<{ key: ChasmExecutionKey; current: CassandraCurrentExecutionRecord }> = [];
      const flush = async (): Promise<void> => {
        if (candidates.length === 0) return;
        const batch = candidates.splice(0);
        const activeRecords = await mapLimit(batch, CHASM_EXECUTION_READ_CONCURRENCY, async candidate => {
          const snapshot = await this.mutableState.getWorkflowExecution(executionKey(candidate.key, shard));
          if (!snapshot) return undefined;
          const { record, visibility } = snapshotEnvelope(snapshot, shardCount);
          if (!currentExecutionMatches(candidate.current, record) ||
            (record.state !== 'running' && record.state !== 'paused')) return undefined;
          return {
            ...record,
            ...(visibility.memo === undefined ? {} : { memo: visibility.memo }),
            searchAttributes: visibility.searchAttributes,
          } satisfies ChasmExecutionListEntry;
        });
        records.push(...activeRecords.filter((record): record is ChasmExecutionListEntry => record !== undefined));
      };
      const query = `SELECT workflow_id, current_run_id, execution_state, execution_state_encoding,
          workflow_last_write_version, workflow_state FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`;
      const parameters = [shard, CHASM_CURRENT_EXECUTION_ROW_TYPE, uuid(namespaceId, 'namespace ID'), prefix, upper];
      for await (const row of iteratePages<Record<string, unknown>>(this.connection, query, parameters)) {
        const storedWorkflowId = text(row.workflow_id, 'current execution workflow ID');
        const businessId = businessIdFromWorkflowId(storedWorkflowId, archetypeId);
        const state = safeNumber(row.workflow_state, 'current execution state');
        if (state !== STATE_CODES.running && state !== STATE_CODES.paused) continue;
        const currentStateData = row.execution_state;
        if (!(currentStateData instanceof Uint8Array)) {
          throw new TypeError('Cassandra CHASM current execution state must be bytes');
        }
        const key: ChasmExecutionKey = {
          namespaceId,
          businessId,
          archetypeId,
          runId: uuidText(row.current_run_id, 'current execution run ID'),
        };
        if (workflowHistoryShardId(namespaceId, businessId, shardCount) !== shard ||
          workflowId(key) !== storedWorkflowId) {
          throw new TypeError('Cassandra CHASM current execution index does not match its identity');
        }
        candidates.push({
          key,
          current: {
            shardId: shard,
            namespaceId,
            workflowId: storedWorkflowId,
            currentRowType: CHASM_CURRENT_EXECUTION_ROW_TYPE,
            runId: key.runId,
            executionState: {
              data: Buffer.from(currentStateData),
              encoding: text(row.execution_state_encoding, 'current execution state encoding'),
            },
            workflowLastWriteVersion: cassandraInt64(row.workflow_last_write_version, 'current execution version'),
            workflowState: state,
          },
        });
        if (candidates.length >= CHASM_EXECUTION_READ_CONCURRENCY * 4) await flush();
      }
      await flush();
    });
    records.sort((left, right) => compareExecutions(left, right));
    return records;
  }

  async countChasmExecutions(filter: ChasmExecutionFilter): Promise<number> {
    let count = 0;
    for await (const _record of this.scanExecutions(filter)) {
      if (count === Number.MAX_SAFE_INTEGER) throw new RangeError('Cassandra CHASM execution count exceeds the safe integer range');
      count += 1;
    }
    return count;
  }

  async hasChasmExecutions(filter: ChasmExecutionFilter): Promise<boolean> {
    for await (const _record of this.scanExecutions(filter)) return true;
    return false;
  }

  async listClosedExecutions(shard: number, namespaceId: string, closeTimeBefore: number, limit: number): Promise<ChasmExecutionRecord[]> {
    if (!Number.isSafeInteger(shard) || shard < 1 || shard > this.historyShardCount() ||
      !Number.isSafeInteger(closeTimeBefore) || !Number.isSafeInteger(limit) || limit < 1 || limit > 1000) {
      throw new RangeError('Cassandra CHASM retention scan is invalid');
    }
    const upperBound = `__ts_chasm_retention__:${closeTimeSortKey(closeTimeBefore)}:\uffff`;
    const result = await this.connection.execute(`SELECT task_data, task_encoding, namespace_id, workflow_id, run_id FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ? LIMIT ${limit}`,
    [shard, CHASM_RETENTION_ROW_TYPE, uuid(namespaceId, 'namespace ID'), '__ts_chasm_retention__:', upperBound]);
    const records: ChasmExecutionRecord[] = [];
    for (const row of result.rows as Array<Record<string, unknown>>) {
      if (!(row.task_data instanceof Uint8Array) || row.task_encoding !== JSON_ENCODING) {
        throw new TypeError('Cassandra CHASM retention index payload is invalid');
      }
      const decoded = decodeRecord(parseJson(row.task_data, 'retention index'), this.historyShardCount());
      if (decoded.historyShardId !== shard || decoded.namespaceId !== namespaceId ||
        decoded.namespaceId !== uuidText(row.namespace_id, 'retention namespace ID') ||
        text(row.workflow_id, 'retention workflow ID') !== retentionWorkflowId(decoded) ||
        uuidText(row.run_id, 'retention run ID') !== decoded.runId ||
        (decoded.state !== 'completed' && decoded.state !== 'failed') || decoded.closeTime === undefined ||
        decoded.closeTime > closeTimeBefore) {
        throw new TypeError('Cassandra CHASM retention index key does not match its payload');
      }
      records.push(decoded);
    }
    return records.sort((left, right) => left.closeTime! - right.closeTime! ||
      compareStringsOrdinal(left.businessId, right.businessId) || left.archetypeId - right.archetypeId ||
      compareStringsOrdinal(left.runId, right.runId)).slice(0, limit);
  }

  async commitChasmTransition(input: ChasmTransitionCommit, rangeId: bigint, requestId?: string): Promise<boolean> {
    const record = input.record;
    if (!Number.isSafeInteger(input.expectedTransitionCount) || record.transitionCount !== input.expectedTransitionCount + 1) {
      throw new TypeError('A Cassandra CHASM transition must increment the transition count by one');
    }
    validateExecution(record, record.transitionCount, this.historyShardCount());
    uuid(record.runId, 'run ID');
    for (const node of input.upsertNodes) validateNode(record, node, record.transitionCount);
    for (const task of input.tasks) validateTask(record, task, record.transitionCount);
    if (input.visibility) validateVisibility(input.visibility);
    const shard = this.keyShard(record);
    if (requestId && await this.getUpdateRequest(record, requestId)) return false;
    const previous = await this.mutableState.getWorkflowExecution(executionKey(record, shard));
    if (!previous) return false;
    const previousEnvelope = snapshotEnvelope(previous, this.historyShardCount());
    if (previousEnvelope.record.transitionCount !== input.expectedTransitionCount ||
      (previousEnvelope.record.state !== 'running' && previousEnvelope.record.state !== 'paused')) return false;
    const current = await this.mutableState.getCurrentExecution(currentKey(record, shard));
    if (!current || current.runId !== record.runId) return false;
    if (!currentExecutionMatches(current, previousEnvelope.record)) return false;
    const nodes = new Map(previous.maps.chasmNodes.values);
    for (const path of input.deleteNodePaths) nodes.delete(JSON.stringify(path));
    for (const node of input.upsertNodes) nodes.set(JSON.stringify(node.path), encodeNode(node));
    const visibility = input.visibility ?? previousEnvelope.visibility;
    const snapshot = executionSnapshot(record, visibility, [...nodes].map(([, data]) => decodeNode(data)));
    const prepared = await this.prepareTasks(record, input.tasks, rangeId);
    const retentionIndex = retentionIndexStatement(record);
    const additionalStatements: CassandraStatement[] = [
      ...prepared.flatMap(item => item.statements),
      ...(retentionIndex ? [retentionIndex] : []),
    ];
    if (input.completedTask) {
      const completion = await this.taskCompletionStatements(input.completedTask, shard);
      if (!completion) return false;
      additionalStatements.push(...completion);
    }
    if (requestId) additionalStatements.push(updateRequestStatement(record, requestId, shard, record.runId, false));
    additionalStatements.push(...await this.replicationMarkerStatements(record, shard, rangeId));
    return this.mutableState.updateWorkflowExecution({
      snapshot,
      expectedDatabaseRecordVersion: previous.databaseRecordVersion,
      expectedShardRangeId: rangeId,
      currentExecutionMode: 'update',
      expectedCurrentRunId: current.runId,
      additionalStatements,
    });
  }

  async commitChasmUpdateWithStart(
    input: ChasmUpdateWithStartCommit,
    rangeId: bigint,
  ): Promise<ChasmUpdateWithStartCommitResult> {
    const start = 'start' in input ? input.start : undefined;
    const update = 'update' in input ? input.update : undefined;
    if (Boolean(start) === Boolean(update)) throw new TypeError('A CHASM UpdateWithStart commit must contain one plan');
    const record = start?.record ?? update?.record;
    if (!record) throw new TypeError('A CHASM UpdateWithStart commit has no execution record');
    if (input.requestId) {
      const previous = await this.getUpdateRequest(record, input.requestId);
      if (previous) {
        const execution = await this.getChasmExecution({ ...record, runId: previous.runId });
        return { outcome: 'deduplicated', created: false, ...(execution ? { execution } : {}) };
      }
    }
    if (start) {
      const created = await this.createChasmExecution(start, rangeId, input.requestId);
      if (created) return { outcome: 'started', created: true, execution: start.record };
    } else {
      const updated = await this.commitChasmTransition(update!, rangeId, input.requestId);
      if (updated) return { outcome: 'updated', created: false, execution: update!.record };
    }
    if (input.requestId) {
      const duplicate = await this.getUpdateRequest(record, input.requestId);
      if (duplicate) {
        const execution = await this.getChasmExecution({ ...record, runId: duplicate.runId });
        return { outcome: 'deduplicated', created: false, ...(execution ? { execution } : {}) };
      }
    }
    return { outcome: 'retry', created: false };
  }

  private async *scanExecutions(filter: ChasmExecutionFilter): AsyncGenerator<ChasmExecutionListEntry> {
    if (!filter.namespaceId || !Number.isSafeInteger(filter.archetypeId) || filter.archetypeId <= 0) {
      throw new TypeError('Cassandra CHASM execution filter identity is invalid');
    }
    const shards = filter.businessId !== undefined
      ? [workflowHistoryShardId(filter.namespaceId, filter.businessId, this.historyShardCount())]
      : Array.from({ length: this.historyShardCount() }, (_value, index) => index + 1);
    const prefix = archetypePrefix(filter.archetypeId);
    const lower = filter.businessId === undefined ? prefix : workflowId(filter as ChasmExecutionKey);
    const upper = filter.businessId === undefined ? `${prefix}\uffff` : undefined;
    for (const shard of shards) {
      const query = filter.businessId === undefined
        ? `SELECT ${executionReadColumns()}, namespace_id, workflow_id, run_id FROM executions
            WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`
        : `SELECT ${executionReadColumns()}, namespace_id, workflow_id, run_id FROM executions
            WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?`;
      const parameters = filter.businessId === undefined
        ? [shard, CHASM_EXECUTION_ROW_TYPE, uuid(filter.namespaceId, 'namespace ID'), lower, upper]
        : [shard, CHASM_EXECUTION_ROW_TYPE, uuid(filter.namespaceId, 'namespace ID'), lower];
      for await (const row of iteratePages<Record<string, unknown>>(this.connection, query, parameters)) {
        const entry = this.executionListEntryFromRow(row, shard, filter);
        if (entry) yield entry;
      }
    }
  }

  private async *scanExecutionsAfter(
    filter: ChasmExecutionFilter,
    cursor?: ChasmExecutionPageCursor,
  ): AsyncGenerator<ChasmExecutionListEntry> {
    if (!filter.namespaceId || !Number.isSafeInteger(filter.archetypeId) || filter.archetypeId <= 0) {
      throw new TypeError('Cassandra CHASM execution filter identity is invalid');
    }
    const shardCount = this.historyShardCount();
    const shards = filter.businessId !== undefined
      ? [workflowHistoryShardId(filter.namespaceId, filter.businessId, shardCount)]
      : Array.from({ length: shardCount }, (_value, index) => index + 1);
    if (cursor && (cursor.historyShardId === undefined || cursor.historyShardId < 1 ||
      cursor.historyShardId > shardCount ||
      workflowHistoryShardId(filter.namespaceId, cursor.businessId, shardCount) !== cursor.historyShardId ||
      filter.businessId !== undefined && filter.businessId !== cursor.businessId)) {
      throw new TypeError('Cassandra CHASM execution cursor does not match its filter');
    }
    const prefix = archetypePrefix(filter.archetypeId);
    const upper = `${prefix}\uffff`;
    for (const shard of shards) {
      if (cursor && shard < cursor.historyShardId!) continue;
      const queries: Array<{ query: string; parameters: unknown[] }> = [];
      const rowColumns = `${executionReadColumns()}, namespace_id, workflow_id, run_id`;
      const base = `SELECT ${rowColumns} FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ?`;
      const namespaceParameters = [shard, CHASM_EXECUTION_ROW_TYPE, uuid(filter.namespaceId, 'namespace ID')];
      if (cursor && shard === cursor.historyShardId) {
        const cursorWorkflowId = workflowId({ businessId: cursor.businessId, archetypeId: filter.archetypeId });
        queries.push({
          query: `${base} AND workflow_id = ? AND run_id > ?`,
          parameters: [...namespaceParameters, cursorWorkflowId, uuid(cursor.runId, 'CHASM cursor run ID')],
        });
        if (filter.businessId === undefined) {
          queries.push({
            query: `${base} AND workflow_id > ? AND workflow_id < ?`,
            parameters: [...namespaceParameters, cursorWorkflowId, upper],
          });
        }
      } else if (filter.businessId !== undefined) {
        queries.push({
          query: `${base} AND workflow_id = ?`,
          parameters: [...namespaceParameters, workflowId(filter as ChasmExecutionKey)],
        });
      } else {
        queries.push({
          query: `${base} AND workflow_id >= ? AND workflow_id < ?`,
          parameters: [...namespaceParameters, prefix, upper],
        });
      }
      for (const { query, parameters } of queries) {
        for await (const row of iteratePages<Record<string, unknown>>(this.connection, query, parameters)) {
          const entry = this.executionListEntryFromRow(row, shard, filter);
          if (entry) yield entry;
        }
      }
    }
  }

  private executionListEntryFromRow(
    row: Record<string, unknown>,
    shard: number,
    filter: ChasmExecutionFilter,
  ): ChasmExecutionListEntry | undefined {
    const envelope = decodeEnvelope(
      row.execution as Uint8Array,
      text(row.execution_encoding, 'execution encoding'),
      this.historyShardCount(),
    );
    if (envelope.record.historyShardId !== shard || envelope.record.archetypeId !== filter.archetypeId ||
      envelope.record.namespaceId !== uuidText(row.namespace_id, 'execution namespace ID') ||
      envelope.record.runId !== uuidText(row.run_id, 'execution run ID') ||
      workflowId(envelope.record) !== text(row.workflow_id, 'execution workflow ID')) {
      throw new TypeError('Cassandra CHASM execution index does not match its payload');
    }
    const entry: ChasmExecutionListEntry = {
      ...envelope.record,
      ...(envelope.visibility.memo === undefined ? {} : { memo: envelope.visibility.memo }),
      searchAttributes: envelope.visibility.searchAttributes,
    };
    return matchesFilter(entry, filter, envelope.visibility.searchAttributeTypes) ? entry : undefined;
  }

  private async prepareTasks(
    record: ChasmExecutionRecord,
    tasks: readonly ChasmTaskRecord[],
    rangeId: bigint,
  ): Promise<Array<{ task: ChasmTaskRecord; taskId: bigint; statements: CassandraStatement[] }>> {
    const prepared = [] as Array<{ task: ChasmTaskRecord; taskId: bigint; statements: CassandraStatement[] }>;
    for (const input of tasks) {
      if (input.state !== 'queued') throw new TypeError('New Cassandra CHASM tasks must start queued');
      const taskId = await this.taskIds.allocate(record.historyShardId, rangeId);
      const task = { ...input, id: taskLocator(record.historyShardId, taskId) };
      prepared.push({ task, taskId, statements: taskRows(task, record.historyShardId, taskId) });
    }
    return prepared;
  }

  private taskDeletionStatements(
    key: ChasmExecutionKey,
    shard: number,
    tasks: readonly ChasmTaskRecord[],
  ): CassandraStatement[] {
    const statements: CassandraStatement[] = [];
    for (const task of tasks) {
      const locator = parseTaskLocator(task.id);
      if (!locator || locator.shardId !== shard) continue;
      statements.push(deleteRow(taskIdKey(shard, locator.taskId)));
      statements.push(deleteRow(taskExecutionKey(task, shard, locator.taskId)));
      if (task.state === 'queued') {
        statements.push(deleteRow(taskDispatchKey(task, shard, locator.taskId, task.availableAt)));
      } else if (task.state === 'leased' && task.leaseUntil !== undefined) {
        statements.push(deleteRow(taskDispatchKey(task, shard, locator.taskId, task.leaseUntil)));
      }
      if (task.kind === 'system' && task.destination === 'chasm.delete-execution') {
        statements.push(deleteRow(deletionIndexKey(key, task.taskTypeId, shard)));
      }
    }
    return statements;
  }

  private async requestDeletionStatements(key: ChasmExecutionKey, shard: number): Promise<CassandraStatement[]> {
    const prefix = `${workflowId(key)}:request:`;
    const statements: CassandraStatement[] = [];
    for (const rowType of [CHASM_UPDATE_REQUEST_ROW_TYPE, CHASM_CREATE_REQUEST_ROW_TYPE]) {
      const rows = await readPages<Record<string, unknown>>(this.connection, `SELECT workflow_id FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`, [
        shard, rowType, uuid(key.namespaceId, 'namespace ID'), prefix, `${prefix}\uffff`,
      ]);
      for (const row of rows) {
        statements.push(deleteRow([
          shard, rowType, uuid(key.namespaceId, 'namespace ID'), text(row.workflow_id, 'request workflow ID'),
          CASSANDRA_CURRENT_EXECUTION_RUN_ID, CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, BigInt(key.archetypeId),
        ]));
      }
    }
    return statements;
  }

  private async readTask(shard: number, taskId: bigint): Promise<StoredTaskRow | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, taskIdKey(shard, taskId));
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    if (row.task_encoding !== JSON_ENCODING || !(row.task_data instanceof Uint8Array)) {
      throw new TypeError('Cassandra CHASM task row has an invalid payload or encoding');
    }
    const data = Buffer.from(row.task_data);
    const task = decodeTask(data);
    if (task.id !== taskLocator(shard, taskId)) throw new TypeError('Cassandra CHASM task locator does not match its row key');
    return { task, data };
  }

  private async commitTaskMutation(
    shard: number,
    rangeId: bigint,
    previous: StoredTaskRow,
    next: ChasmTaskRecord,
    extra: CassandraStatement[],
    replicate = false,
  ): Promise<boolean> {
    const locator = parseTaskLocator(previous.task.id);
    if (!locator || locator.shardId !== shard) return false;
    const key = taskIdKey(shard, locator.taskId);
    const markerStatements = replicate ? await this.replicationMarkerStatements(next, shard, rangeId) : [];
    return commitCassandraHistoryShardBatch(this.connection, shard, rangeId, [
      {
        query: `UPDATE executions SET task_data = ?, task_encoding = ?
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
        parameters: [encodeTask(next), JSON_ENCODING, ...key, previous.data, JSON_ENCODING],
      },
      ...extra,
      ...markerStatements,
    ]);
  }

  private async taskCompletionStatements(claim: ChasmTaskClaim, shard: number): Promise<CassandraStatement[] | undefined> {
    const locator = parseTaskLocator(claim.id);
    if (!locator || locator.shardId !== shard) return undefined;
    const stored = await this.readTask(shard, locator.taskId);
    if (!stored || stored.task.state !== 'leased' || stored.task.leaseOwner !== claim.leaseOwner ||
      stored.task.attempt !== claim.attempt ||
      stored.task.leaseUntil === undefined) return undefined;
    const next = { ...stored.task, state: 'completed' as const };
    delete next.leaseOwner;
    delete next.leaseUntil;
    return [
      {
        query: `UPDATE executions SET task_data = ?, task_encoding = ?
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`,
        parameters: [encodeTask(next), JSON_ENCODING, ...taskIdKey(shard, locator.taskId), stored.data, JSON_ENCODING],
      },
      deleteRow(taskDispatchKey(stored.task, shard, locator.taskId, stored.task.leaseUntil)),
    ];
  }

  private async readUpdateRequest(key: ChasmExecutionKey, requestId: string): Promise<{ runId: string; created: boolean } | undefined> {
    if (!requestId) return undefined;
    const shard = this.keyShard(key);
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, updateRequestKey(key, requestId, shard));
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    if (row.task_encoding !== JSON_ENCODING) throw new TypeError('Cassandra CHASM UpdateWithStart request encoding is invalid');
    const value = parseJson(row.task_data, 'UpdateWithStart request');
    return { runId: uuidText(value.runId, 'UpdateWithStart run ID'), created: value.created === true };
  }

  private async readUpdateRequests(key: ChasmExecutionKey): Promise<ChasmUpdateRequestRecord[]> {
    const shard = this.keyShard(key);
    const prefix = `${workflowId(key)}:request:`;
    const rows = await readPages<Record<string, unknown>>(this.connection, `SELECT workflow_id, task_data, task_encoding
      FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`, [
      shard, CHASM_UPDATE_REQUEST_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'), prefix, `${prefix}\uffff`,
    ]);
    return rows.map(row => {
      const requestWorkflow = text(row.workflow_id, 'UpdateWithStart request workflow ID');
      const encodedRequestId = requestWorkflow.slice(prefix.length);
      let requestId: string;
      try {
        requestId = Buffer.from(encodedRequestId, 'base64url').toString('utf8');
      } catch (error) {
        throw new TypeError('Cassandra CHASM UpdateWithStart request ID is malformed', { cause: error });
      }
      if (!requestId || Buffer.from(requestId, 'utf8').toString('base64url') !== encodedRequestId ||
        row.task_encoding !== JSON_ENCODING) {
        throw new TypeError('Cassandra CHASM UpdateWithStart request key or encoding is invalid');
      }
      const value = parseJson(row.task_data, 'UpdateWithStart request');
      if (typeof value.created !== 'boolean') {
        throw new TypeError('Cassandra CHASM UpdateWithStart request created flag is invalid');
      }
      return {
        namespaceId: key.namespaceId,
        businessId: key.businessId,
        archetypeId: key.archetypeId,
        requestId,
        runId: uuidText(value.runId, 'UpdateWithStart run ID'),
        created: value.created,
      };
    });
  }

  private async getCreateRequest(key: ChasmExecutionKey, requestId: string): Promise<{ runId: string; created: boolean } | undefined> {
    const shard = this.keyShard(key);
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, createRequestKey(key, requestId, shard));
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    if (row.task_encoding !== JSON_ENCODING) throw new TypeError('Cassandra CHASM create request encoding is invalid');
    const value = parseJson(row.task_data, 'create request');
    return { runId: uuidText(value.runId, 'create request run ID'), created: false };
  }

  private getUpdateRequest(key: ChasmExecutionKey, requestId: string): Promise<{ runId: string; created: boolean } | undefined> {
    return this.readUpdateRequest(key, requestId);
  }

  private executionKeyParameters(key: ChasmExecutionKey, shard: number): unknown[] {
    return [shard, CHASM_EXECUTION_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'), workflowId(key),
      uuid(key.runId, 'run ID'), CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, CASSANDRA_EXECUTION_TASK_ID];
  }

  private currentExecutionKeyParameters(key: ChasmExecutionKey, shard: number): unknown[] {
    return [shard, CHASM_CURRENT_EXECUTION_ROW_TYPE, uuid(key.namespaceId, 'namespace ID'), workflowId(key),
      CASSANDRA_CURRENT_EXECUTION_RUN_ID, CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP, CASSANDRA_EXECUTION_TASK_ID];
  }

  private keyShard(key: Pick<ChasmExecutionKey, 'namespaceId' | 'businessId'>): number {
    return workflowHistoryShardId(key.namespaceId, key.businessId, this.historyShardCount());
  }
}
