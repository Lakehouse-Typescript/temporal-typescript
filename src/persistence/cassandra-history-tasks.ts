import { types } from 'cassandra-driver';
import { requireCassandraShardId } from './cassandra-shared.js';
import type { TaskKind, WorkflowKey } from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import {
  decodeCassandraHistoryOutboundTask,
  decodeCassandraHistoryTransferTask,
  decodeCassandraHistoryTaskLookup,
  isCassandraHistoryTaskKind,
  isCassandraHistoryTimeoutKind,
  type CassandraHistoryTaskLookup,
} from './cassandra-history-task-codec.js';
import { CassandraRowType } from './cassandra-row-types.js';

export type CassandraHistoryTaskKind = 'transfer' | 'timer' | 'replication' | 'visibility' | 'history';

export interface CassandraHistoryTaskInput {
  kind: CassandraHistoryTaskKind;
  taskId: bigint;
  payload: Uint8Array;
  encoding: string;
  /** Required for timer tasks and history tasks scheduled at a specific visibility time. */
  visibilityTimeMs?: number;
  /** History tasks use their Temporal task category ID as the executions row type. */
  historyTaskType?: number;
  lookup?: CassandraHistoryTaskLookup;
}

export interface CassandraHistoryTask extends CassandraHistoryTaskInput {
  shardId: number;
  rowType: number;
  visibilityTimeMs: number;
  lookup?: CassandraHistoryTaskLookup;
}

export interface CassandraHistoryTaskQuery {
  shardId: number;
  kind: CassandraHistoryTaskKind;
  /** Required for history tasks. */
  historyTaskType?: number;
  minimumTaskId?: bigint;
  maximumTaskId?: bigint;
  /** Set both bounds to read timer or scheduled history tasks by visibility time. */
  minimumVisibilityTimeMs?: number;
  maximumVisibilityTimeMs?: number;
  /** An exact visibility timestamp can be combined with an ID range. */
  visibilityTimeMs?: number;
  pageSize?: number;
  nextPageToken?: string;
}

export interface CassandraHistoryTaskPage {
  tasks: CassandraHistoryTask[];
  nextPageToken?: string;
}

const rowTypeByKind: Partial<Record<CassandraHistoryTaskKind, number>> = {
  transfer: CassandraRowType.transferTask,
  timer: CassandraRowType.timerTask,
  replication: CassandraRowType.replicationTask,
  visibility: CassandraRowType.visibilityTask,
};

const taskLookupRowType = CassandraRowType.historyTaskLookup;
const taskDueIndexRowType = CassandraRowType.historyTaskDueIndex;
const dueIndexNamespaceId = types.Uuid.fromString('10000000-d000-f000-f000-000000000000');
const dueIndexWorkflowId = '20000000-d000-f000-f000-000000000000';
const dueIndexBackfillWorkflowId = '20000000-d100-f000-f000-000000000000';
const dueIndexTransferRunId = types.Uuid.fromString('30000000-d000-f000-f000-000000000001');
const dueIndexOutboundRunId = types.Uuid.fromString('30000000-d000-f000-f000-000000000002');
const dueIndexTransferBackfillRunId = types.Uuid.fromString('30000000-d100-f000-f000-000000000001');
const dueIndexOutboundBackfillRunId = types.Uuid.fromString('30000000-d100-f000-f000-000000000002');
const dueIndexBackfillPageSize = 100;
const dueIndexEncoding = 'json/plain';
const maximumExclusiveDueIndexTaskId = (1n << 63n) - 1n;
const taskColumns: Record<CassandraHistoryTaskKind, {
  data: 'transfer' | 'timer' | 'replication' | 'visibility_task_data' | 'task_data';
  encoding: 'transfer_encoding' | 'timer_encoding' | 'replication_encoding' | 'visibility_task_encoding' | 'task_encoding';
  namespaceId: string;
  workflowId: string;
  runId: string;
}> = {
  transfer: {
    data: 'transfer', encoding: 'transfer_encoding',
    namespaceId: '10000000-3000-f000-f000-000000000000',
    workflowId: '20000000-3000-f000-f000-000000000000',
    runId: '30000000-3000-f000-f000-000000000000',
  },
  timer: {
    data: 'timer', encoding: 'timer_encoding',
    namespaceId: '10000000-4000-f000-f000-000000000000',
    workflowId: '20000000-4000-f000-f000-000000000000',
    runId: '30000000-4000-f000-f000-000000000000',
  },
  replication: {
    data: 'replication', encoding: 'replication_encoding',
    namespaceId: '10000000-5000-f000-f000-000000000000',
    workflowId: '20000000-5000-f000-f000-000000000000',
    runId: '30000000-5000-f000-f000-000000000000',
  },
  visibility: {
    data: 'visibility_task_data', encoding: 'visibility_task_encoding',
    namespaceId: '10000000-6000-f000-f000-000000000000',
    workflowId: '20000000-6000-f000-f000-000000000000',
    runId: '30000000-6000-f000-f000-000000000000',
  },
  history: {
    data: 'task_data', encoding: 'task_encoding',
    namespaceId: '10000000-8000-f000-f000-000000000000',
    workflowId: '20000000-8000-f000-f000-000000000000',
    runId: '30000000-8000-f000-f000-000000000000',
  },
};

const defaultVisibilityTime = new Date(Date.UTC(2000, 0, 1));
/** Task IDs per keyed payload read (`task_id IN ?` within one queue partition slice). */
const taskPayloadLookupChunkSize = 50;
const taskPayloadLookupConcurrency = 8;

export type CassandraHistoryTaskDueIndexSource = 'transfer' | 'outbound';

interface CassandraHistoryTaskDueIndexPayload {
  formatVersion: 1;
  source: CassandraHistoryTaskDueIndexSource;
  storageKind: 'transfer' | 'history';
  storageRowType: number;
  storageVisibilityTimeMs: number;
  taskId: string;
  namespaceId: string;
  workflowId: string;
  runId: string;
  availableAt: number;
  taskKind?: TaskKind;
  unsupportedTransferTask?: true;
}

interface CassandraHistoryTaskDueIndexBackfillState {
  formatVersion: 1;
  cursorTaskId: string;
  queryMinimumTaskId?: string;
  pageToken?: string;
  complete: boolean;
}

function dueIndexRunId(source: CassandraHistoryTaskDueIndexSource): types.Uuid {
  return source === 'transfer' ? dueIndexTransferRunId : dueIndexOutboundRunId;
}

function dueIndexBackfillRunId(source: CassandraHistoryTaskDueIndexSource): types.Uuid {
  return source === 'transfer' ? dueIndexTransferBackfillRunId : dueIndexOutboundBackfillRunId;
}

function dueIndexSource(task: CassandraHistoryTaskInput): CassandraHistoryTaskDueIndexSource | undefined {
  if (task.kind === 'transfer') return 'transfer';
  if (task.kind === 'history' && (task.historyTaskType ?? 0) === 7) return 'outbound';
  return undefined;
}

function dueIndexPayload(task: CassandraHistoryTaskInput): CassandraHistoryTaskDueIndexPayload | undefined {
  const source = dueIndexSource(task);
  if (!source) return undefined;
  const decoded = source === 'transfer'
    ? decodeCassandraHistoryTransferTask(task.payload)
    : decodeCassandraHistoryOutboundTask(task.payload);
  const unsupportedTransferTask = source === 'transfer' && !decoded;
  if (!decoded && !unsupportedTransferTask) return undefined;
  const storageRowType = task.kind === 'history' ? task.historyTaskType ?? 7 : CassandraRowType.transferTask;
  const storageVisibilityTimeMs = visibilityDate(task.visibilityTimeMs, false).getTime();
  const availableAt = decoded?.availableAt ?? storageVisibilityTimeMs;
  if (!Number.isSafeInteger(availableAt) || !Number.isFinite(new Date(availableAt).getTime())) {
    throw new RangeError('Cassandra History task availability time is invalid');
  }
  return {
    formatVersion: 1,
    source,
    storageKind: task.kind as 'transfer' | 'history',
    storageRowType,
    storageVisibilityTimeMs,
    taskId: task.taskId.toString(),
    namespaceId: decoded?.namespaceId ?? '',
    workflowId: decoded?.workflowId ?? '',
    runId: decoded?.runId ?? '',
    availableAt,
    ...(!unsupportedTransferTask && task.lookup?.taskKind ? { taskKind: task.lookup.taskKind } : {}),
    ...(unsupportedTransferTask ? { unsupportedTransferTask: true } : {}),
  };
}

function dueIndexKey(shard: number, source: CassandraHistoryTaskDueIndexSource, availableAt: number, taskId: bigint): unknown[] {
  if (!Number.isSafeInteger(availableAt) || !Number.isFinite(new Date(availableAt).getTime())) {
    throw new RangeError('Cassandra History task due-index time is invalid');
  }
  return [shardId(shard), taskDueIndexRowType, dueIndexNamespaceId, dueIndexWorkflowId, dueIndexRunId(source),
    new Date(availableAt), cassandraInt64(taskId, 'History task due-index task ID')];
}

function dueIndexStatement(shard: number, payload: CassandraHistoryTaskDueIndexPayload): CassandraStatement {
  const expectedStorageRowType = payload.storageKind === 'transfer' ? CassandraRowType.transferTask : 7;
  if (expectedStorageRowType !== payload.storageRowType) {
    throw new TypeError('Cassandra History task due-index row type is invalid');
  }
  return {
    query: `INSERT INTO executions(
      shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    parameters: [
      ...dueIndexKey(shard, payload.source, payload.availableAt, cassandraInt64(payload.taskId, 'History task ID')),
      Buffer.from(JSON.stringify(payload), 'utf8'),
      dueIndexEncoding,
    ],
  };
}

function dueIndexDeletionStatement(
  shard: number,
  payload: CassandraHistoryTaskDueIndexPayload,
): CassandraStatement {
  return {
    query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
    parameters: dueIndexKey(shard, payload.source, payload.availableAt, BigInt(payload.taskId)),
  };
}
function shardId(value: number): number {
  return requireCassandraShardId(value, `Cassandra History shard ID ${value} must be a positive Cassandra int`);
}

function rowType(kind: CassandraHistoryTaskKind, historyTaskType?: number): number {
  if (kind !== 'history') return rowTypeByKind[kind]!;
  if (!Number.isSafeInteger(historyTaskType) || historyTaskType! <= 0 || historyTaskType! > 2_147_483_647) {
    throw new RangeError('Cassandra History task category ID must be a positive Cassandra int');
  }
  return historyTaskType!;
}

function taskIdentity(kind: CassandraHistoryTaskKind, historyTaskType?: number): {
  rowType: number;
  namespaceId: types.Uuid;
  workflowId: string;
  runId: types.Uuid;
  dataColumn: string;
  encodingColumn: string;
} {
  const columns = taskColumns[kind];
  return {
    rowType: rowType(kind, historyTaskType),
    namespaceId: types.Uuid.fromString(columns.namespaceId),
    workflowId: columns.workflowId,
    runId: types.Uuid.fromString(columns.runId),
    dataColumn: columns.data,
    encodingColumn: columns.encoding,
  };
}

function visibilityDate(value: number | undefined, required: boolean): Date {
  if (value === undefined) {
    if (required) throw new TypeError('Cassandra timer tasks require visibilityTimeMs');
    return defaultVisibilityTime;
  }
  if (!Number.isSafeInteger(value)) throw new RangeError('Cassandra task visibility time must be safe integer milliseconds');
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) throw new RangeError('Cassandra task visibility time is outside the timestamp range');
  return date;
}

function taskKey(task: Pick<CassandraHistoryTask, 'shardId' | 'kind' | 'historyTaskType' | 'rowType' | 'taskId' | 'visibilityTimeMs'>): unknown[] {
  const identity = taskIdentity(task.kind, task.kind === 'history' ? task.historyTaskType ?? task.rowType : undefined);
  if (task.rowType !== identity.rowType) throw new TypeError('Cassandra task row type does not match its category');
  return [
    shardId(task.shardId),
    identity.rowType,
    identity.namespaceId,
    identity.workflowId,
    identity.runId,
    visibilityDate(task.visibilityTimeMs, task.kind === 'timer'),
    cassandraInt64(task.taskId, 'task ID'),
  ];
}

/** Conditionally touches a queued task row so lease acquisition cannot claim a stale scan result. */
export function cassandraHistoryTaskLeaseGuardStatement(task: CassandraHistoryTask): CassandraStatement {
  if (!(task.payload instanceof Uint8Array) || !task.encoding) {
    throw new TypeError('Cassandra History task payload and encoding are required');
  }
  const identity = taskIdentity(task.kind, task.kind === 'history' ? task.historyTaskType ?? task.rowType : undefined);
  return {
    query: `UPDATE executions SET ${identity.encodingColumn} = ?
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ? IF ${identity.dataColumn} = ? AND ${identity.encodingColumn} = ?`,
    parameters: [task.encoding, ...taskKey(task), Buffer.from(task.payload), task.encoding],
  };
}

function paginationState(token: string | undefined): Buffer | undefined {
  if (!token) return undefined;
  const state = Buffer.from(token, 'base64');
  if (!state.length || state.toString('base64') !== token) throw new TypeError('Cassandra task page token is invalid');
  return state;
}

function queryBounds(query: CassandraHistoryTaskQuery): {
  identity: ReturnType<typeof taskIdentity>;
  values: unknown[];
  where: string;
} {
  const identity = taskIdentity(query.kind, query.historyTaskType);
  const prefix = [shardId(query.shardId), identity.rowType, identity.namespaceId, identity.workflowId, identity.runId];
  const hasMinimumTime = query.minimumVisibilityTimeMs !== undefined;
  const hasMaximumTime = query.maximumVisibilityTimeMs !== undefined;
  if (hasMinimumTime !== hasMaximumTime) throw new TypeError('Cassandra task visibility range requires both bounds');
  if (hasMinimumTime && query.kind !== 'timer' && query.kind !== 'history') {
    throw new TypeError('Cassandra visibility-time ranges are only valid for timer or history tasks');
  }
  if (query.kind === 'timer' || hasMinimumTime) {
    if (!hasMinimumTime || query.visibilityTimeMs !== undefined) {
      throw new TypeError('Cassandra timer task queries require a visibility-time range');
    }
    const minimum = visibilityDate(query.minimumVisibilityTimeMs, true);
    const maximum = visibilityDate(query.maximumVisibilityTimeMs, true);
    if (minimum.getTime() >= maximum.getTime()) throw new RangeError('Cassandra task visibility range must be increasing');
    return {
      identity,
      values: [...prefix, minimum, maximum],
      where: 'visibility_ts >= ? AND visibility_ts < ?',
    };
  }
  const minimumTaskId = cassandraInt64(query.minimumTaskId, 'minimum task ID');
  const maximumTaskId = cassandraInt64(query.maximumTaskId, 'maximum task ID');
  if (minimumTaskId >= maximumTaskId) throw new RangeError('Cassandra task ID range must be increasing');
  const visibility = visibilityDate(query.visibilityTimeMs, false);
  return {
    identity,
    values: [...prefix, visibility, minimumTaskId, maximumTaskId],
    where: 'visibility_ts = ? AND task_id >= ? AND task_id < ?',
  };
}

function taskRecord(
  query: CassandraHistoryTaskQuery,
  identity: ReturnType<typeof taskIdentity>,
  row: Record<string, unknown>,
): CassandraHistoryTask {
  const payload = row.task_data;
  const encoding = row.task_encoding;
  const visibility = row.visibility_ts;
  if (!(payload instanceof Uint8Array) || typeof encoding !== 'string' || !(visibility instanceof Date)) {
    throw new TypeError('Cassandra History task row has invalid payload, encoding, or visibility timestamp');
  }
  const lookup = decodeCassandraHistoryTaskLookup(query.kind, payload, identity.rowType);
  return {
    shardId: query.shardId,
    kind: query.kind,
    rowType: identity.rowType,
    taskId: cassandraInt64(row.task_id, 'task ID'),
    payload: Uint8Array.from(payload),
    encoding,
    visibilityTimeMs: visibility.getTime(),
    ...(lookup ? { lookup } : {}),
    ...(query.kind === 'history' ? { historyTaskType: identity.rowType } : {}),
  };
}

function taskLookupStatement(
  shard: number,
  kind: CassandraHistoryTaskKind,
  rowType: number,
  taskId: bigint,
  visibility: Date,
  lookup: CassandraHistoryTaskLookup | undefined,
): CassandraStatement | undefined {
  if (!lookup) return undefined;
  const hasSemanticLookup = lookup.taskKind !== undefined || lookup.scheduledEventId !== undefined || lookup.attempt !== undefined;
  const optionalNonNegativeInteger = (value: number | undefined): boolean => value === undefined ||
    Number.isSafeInteger(value) && value >= 0;
  const optionalAttempt = (value: number | undefined): boolean => optionalNonNegativeInteger(value) &&
    (value === undefined || value <= 2_147_483_647);
  if ((kind === 'transfer' || kind === 'timer') &&
    (!lookup.taskKind || !Number.isSafeInteger(lookup.scheduledEventId) || lookup.scheduledEventId! < 0 ||
      !Number.isSafeInteger(lookup.attempt) || !optionalAttempt(lookup.attempt) ||
      (kind === 'timer') !== (lookup.taskKind === 'timer' || lookup.taskKind === 'timeout')) ||
    hasSemanticLookup && (lookup.taskKind === undefined || !Number.isSafeInteger(lookup.scheduledEventId) ||
      lookup.scheduledEventId! < 0 || !Number.isSafeInteger(lookup.attempt) || !optionalAttempt(lookup.attempt)) ||
    lookup.taskQueue !== undefined && typeof lookup.taskQueue !== 'string' ||
    lookup.taskQueueNamespaceId !== undefined && (typeof lookup.taskQueueNamespaceId !== 'string' ||
      !lookup.taskQueueNamespaceId) ||
    !optionalNonNegativeInteger(lookup.version) ||
    !optionalNonNegativeInteger(lookup.triggerEventId) || !optionalAttempt(lookup.triggerAttempt) ||
    !optionalAttempt(lookup.callbackDeliveryAttempt) ||
    lookup.queryId !== undefined && typeof lookup.queryId !== 'string' ||
    lookup.callbackDeliveryId !== undefined && typeof lookup.callbackDeliveryId !== 'string' ||
    lookup.workerCommandTaskToken !== undefined && typeof lookup.workerCommandTaskToken !== 'string' ||
    lookup.resetAttempt !== undefined && typeof lookup.resetAttempt !== 'boolean' ||
    lookup.timeoutType !== undefined && (!isCassandraHistoryTimeoutKind(lookup.timeoutType) || lookup.taskKind !== 'timeout')) {
    throw new TypeError('Cassandra task lookup identity is invalid for its storage row');
  }
  if (lookup.taskQueueNamespaceId) types.Uuid.fromString(lookup.taskQueueNamespaceId);
  return {
    query: `INSERT INTO executions(
      shard_id, type, namespace_id, workflow_id, run_id, task_data, task_encoding, visibility_ts, task_id
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    parameters: [
      shard,
      taskLookupRowType,
      types.Uuid.fromString(lookup.namespaceId),
      lookup.workflowId,
      types.Uuid.fromString(lookup.runId),
      Buffer.from(JSON.stringify({
        storageKind: kind,
        storageRowType: rowType,
        storageVisibilityTimeMs: visibility.getTime(),
        ...(lookup.taskKind === undefined ? {} : {
          taskKind: lookup.taskKind,
          scheduledEventId: lookup.scheduledEventId,
          attempt: lookup.attempt,
        }),
        ...(lookup.version === undefined ? {} : { version: lookup.version }),
        ...(lookup.taskQueue === undefined ? {} : { taskQueue: lookup.taskQueue }),
        ...(lookup.taskQueueNamespaceId === undefined ? {} : { taskQueueNamespaceId: lookup.taskQueueNamespaceId }),
        ...(lookup.triggerEventId === undefined ? {} : { triggerEventId: lookup.triggerEventId }),
        ...(lookup.triggerAttempt === undefined ? {} : { triggerAttempt: lookup.triggerAttempt }),
        ...(lookup.queryId === undefined ? {} : { queryId: lookup.queryId }),
        ...(lookup.callbackDeliveryId === undefined ? {} : { callbackDeliveryId: lookup.callbackDeliveryId }),
        ...(lookup.callbackDeliveryAttempt === undefined ? {} : {
          callbackDeliveryAttempt: lookup.callbackDeliveryAttempt,
        }),
        ...(lookup.workerCommandTaskToken === undefined ? {} : {
          workerCommandTaskToken: lookup.workerCommandTaskToken,
        }),
        ...(lookup.resetAttempt === undefined ? {} : { resetAttempt: lookup.resetAttempt }),
        ...(lookup.timeoutType === undefined ? {} : { timeoutType: lookup.timeoutType }),
      })),
      'json/plain',
      defaultVisibilityTime,
      taskId,
    ],
  };
}

function taskDeletionStatements(task: CassandraHistoryTask, requireCurrentPayload = false): CassandraStatement[] {
  const identity = taskIdentity(task.kind, task.kind === 'history' ? task.historyTaskType ?? task.rowType : undefined);
  const statements: CassandraStatement[] = [{
    query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ? AND task_id = ?${requireCurrentPayload
        ? ` IF ${identity.dataColumn} = ? AND ${identity.encodingColumn} = ?` : ''}`,
    parameters: [
      ...taskKey(task),
      ...(requireCurrentPayload ? [Buffer.from(task.payload), task.encoding] : []),
    ],
  }];
  if (task.lookup) {
    statements.push({
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: [
        shardId(task.shardId),
        taskLookupRowType,
        types.Uuid.fromString(task.lookup.namespaceId),
        task.lookup.workflowId,
        types.Uuid.fromString(task.lookup.runId),
        defaultVisibilityTime,
        cassandraInt64(task.taskId, 'task ID'),
      ],
    });
  }
  const dueIndex = dueIndexPayload(task);
  if (dueIndex) statements.push(dueIndexDeletionStatement(task.shardId, dueIndex));
  return statements;
}

export function cassandraHistoryTaskStatements(
  shard: number,
  tasks: readonly CassandraHistoryTaskInput[],
): CassandraStatement[] {
  const safeShard = shardId(shard);
  const taskKeys = new Set<string>();
  return tasks.flatMap(task => {
    if (!(task.payload instanceof Uint8Array) || !task.encoding) {
      throw new TypeError('Cassandra History task payload and encoding are required');
    }
    const identity = taskIdentity(task.kind, task.historyTaskType);
    const visibility = visibilityDate(task.visibilityTimeMs, task.kind === 'timer');
    const taskId = cassandraInt64(task.taskId, 'task ID');
    const taskKey = `${task.kind}:${identity.rowType}:${visibility.getTime()}:${taskId}`;
    if (taskKeys.has(taskKey)) throw new TypeError(`Cassandra History task ${taskKey} appears more than once in a batch`);
    taskKeys.add(taskKey);
    const taskStatement: CassandraStatement = {
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, ${identity.dataColumn}, ${identity.encodingColumn}, visibility_ts, task_id
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        safeShard,
        identity.rowType,
        identity.namespaceId,
        identity.workflowId,
        identity.runId,
        Buffer.from(task.payload),
        task.encoding,
        visibility,
        taskId,
      ],
    };
    const lookupStatement = taskLookupStatement(
      safeShard,
      task.kind,
      identity.rowType,
      taskId,
      visibility,
      task.lookup ?? decodeCassandraHistoryTaskLookup(task.kind, task.payload, identity.rowType),
    );
    const dueIndex = dueIndexPayload(task);
    return [taskStatement, ...(lookupStatement ? [lookupStatement] : []),
      ...(dueIndex ? [dueIndexStatement(safeShard, dueIndex)] : [])];
  });
}

export function cassandraHistoryTaskDeletionStatements(
  tasks: readonly CassandraHistoryTask[],
): CassandraStatement[] {
  return tasks.flatMap(task => taskDeletionStatements(task));
}

/** Persists Temporal executions-table task rows with the shard range guard. */
export class CassandraHistoryTaskStore {
  private readonly dueIndexBackfills = new Map<string, Promise<boolean>>();

  constructor(private readonly connection: CassandraConnection) {}

  async addTasks(shard: number, rangeId: bigint, tasks: readonly CassandraHistoryTaskInput[]): Promise<void> {
    const safeShard = shardId(shard);
    const statements = cassandraHistoryTaskStatements(safeShard, tasks);
    const applied = await commitCassandraHistoryShardBatch(this.connection, safeShard, rangeId, statements);
    if (!applied) throw new Error('Cassandra History task batch failed its conditional write');
  }

  async getTasks(query: CassandraHistoryTaskQuery): Promise<CassandraHistoryTaskPage> {
    const { identity, values, where } = queryBounds(query);
    const pageSize = Number(query.pageSize);
    if (!Number.isSafeInteger(pageSize) || pageSize < 1) {
      throw new RangeError('Cassandra History task page size must be a positive safe integer');
    }
    const pageState = paginationState(query.nextPageToken);
    const result = await this.connection.execute(
      `SELECT task_id, ${identity.dataColumn} AS task_data, ${identity.encodingColumn} AS task_encoding, visibility_ts
        FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND ${where}`,
      values,
      {
        fetchSize: pageSize,
        ...(pageState ? { pageState } : {}),
      },
    );
    const nextPageToken = result.pageState?.length ? Buffer.from(result.pageState, 'hex').toString('base64') : undefined;
    return {
      tasks: result.rows.map(row => taskRecord(query, identity, row as unknown as Record<string, unknown>)),
      ...(nextPageToken ? { nextPageToken } : {}),
    };
  }

  async getTaskById(
    shard: number,
    kind: CassandraHistoryTaskKind,
    taskId: bigint,
    visibilityTimeMs?: number,
    historyTaskType?: number,
  ): Promise<CassandraHistoryTask | undefined> {
    const safeShard = shardId(shard);
    const safeTaskId = cassandraInt64(taskId, 'History task ID');
    if (safeTaskId < 1n) throw new RangeError('Cassandra History task ID must be positive');
    const identity = taskIdentity(kind, historyTaskType);
    const visibility = visibilityDate(visibilityTimeMs, kind === 'timer');
    const result = await this.connection.execute(
      `SELECT task_id, ${identity.dataColumn} AS task_data, ${identity.encodingColumn} AS task_encoding, visibility_ts
        FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      [safeShard, identity.rowType, identity.namespaceId, identity.workflowId, identity.runId,
        visibility, safeTaskId],
    );
    const row = result.rows[0] as unknown as Record<string, unknown> | undefined;
    if (!row) return undefined;
    return taskRecord({
      shardId: safeShard,
      kind,
      ...(kind === 'history' ? { historyTaskType: identity.rowType } : {}),
      ...(kind === 'timer' ? {
        minimumVisibilityTimeMs: visibility.getTime(),
        maximumVisibilityTimeMs: visibility.getTime() + 1,
      } : {
        minimumTaskId: safeTaskId,
        maximumTaskId: safeTaskId + 1n,
      }),
    }, identity, row);
  }

  async completeTask(
    task: CassandraHistoryTask,
    expectedRangeId: bigint,
    additionalStatements: readonly CassandraStatement[] = [],
    requireCurrentPayload = false,
    allowMissingTask = false,
  ): Promise<void> {
    const applied = await commitCassandraHistoryShardBatch(
      this.connection, task.shardId, expectedRangeId,
      [...taskDeletionStatements(task, requireCurrentPayload), ...additionalStatements]);
    if (applied) return;
    if (allowMissingTask && !await this.getTaskById(
      task.shardId,
      task.kind,
      task.taskId,
      task.visibilityTimeMs,
      task.kind === 'history' ? task.historyTaskType ?? task.rowType : undefined,
    )) {
      if (additionalStatements.length) {
        await commitCassandraHistoryShardBatch(this.connection, task.shardId, expectedRangeId, additionalStatements);
      }
      return;
    }
    throw new Error('Cassandra History task completion failed its conditional write');
  }

  async completeTasks(tasks: readonly CassandraHistoryTask[], expectedRangeId: bigint): Promise<void> {
    if (tasks.length === 0) return;
    const shard = shardId(tasks[0]!.shardId);
    if (tasks.some(task => task.shardId !== shard)) {
      throw new TypeError('Cassandra History task completion batch must belong to one shard');
    }
    const applied = await commitCassandraHistoryShardBatch(
      this.connection, shard, expectedRangeId, cassandraHistoryTaskDeletionStatements(tasks));
    if (!applied) throw new Error('Cassandra History task completion batch failed its conditional write');
  }

  /** Builds the due-time index for existing transfer or outbound rows as a restartable shard scan. */
  async backfillDueIndex(
    shard: number,
    expectedRangeId: bigint,
    source: CassandraHistoryTaskDueIndexSource,
  ): Promise<boolean> {
    const safeShard = shardId(shard);
    const key = `${safeShard}:${source}`;
    const inProgress = this.dueIndexBackfills.get(key);
    if (inProgress) return inProgress;
    const backfill = this.runDueIndexBackfill(safeShard, expectedRangeId, source);
    this.dueIndexBackfills.set(key, backfill);
    try {
      return await backfill;
    } finally {
      if (this.dueIndexBackfills.get(key) === backfill) this.dueIndexBackfills.delete(key);
    }
  }

  private async runDueIndexBackfill(
    safeShard: number,
    expectedRangeId: bigint,
    source: CassandraHistoryTaskDueIndexSource,
  ): Promise<boolean> {
    const backfillKey = [
      safeShard, taskDueIndexRowType, dueIndexNamespaceId, dueIndexBackfillWorkflowId,
      dueIndexBackfillRunId(source), defaultVisibilityTime, 0n,
    ];
    const stored = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, backfillKey);
    let state: CassandraHistoryTaskDueIndexBackfillState = {
      formatVersion: 1,
      cursorTaskId: '0',
      complete: false,
    };
    const storedRow = stored.rows[0] as unknown as Record<string, unknown> | undefined;
    if (storedRow) {
      if (!(storedRow.task_data instanceof Uint8Array) || storedRow.task_encoding !== dueIndexEncoding) {
        throw new TypeError('Cassandra History task due-index backfill row is invalid');
      }
      let decoded: unknown;
      try {
        decoded = JSON.parse(Buffer.from(storedRow.task_data).toString('utf8')) as unknown;
      } catch (error) {
        throw new TypeError('Cassandra History task due-index backfill state is invalid JSON', { cause: error });
      }
      if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
        throw new TypeError('Cassandra History task due-index backfill state must be an object');
      }
      const value = decoded as Record<string, unknown>;
      const cursorTaskId = typeof value.cursorTaskId === 'string' ? cassandraInt64(value.cursorTaskId, 'due-index cursor') : -1n;
      const queryMinimumTaskId = typeof value.queryMinimumTaskId === 'string'
        ? cassandraInt64(value.queryMinimumTaskId, 'due-index query cursor') : undefined;
      const pageToken = value.pageToken;
      if (value.formatVersion !== 1 || cursorTaskId < 0n || cursorTaskId >= maximumExclusiveDueIndexTaskId ||
        typeof value.complete !== 'boolean' ||
        value.queryMinimumTaskId !== undefined && (queryMinimumTaskId === undefined || queryMinimumTaskId < 1n) ||
        value.pageToken !== undefined && typeof pageToken !== 'string' ||
        typeof pageToken === 'string' && (!pageToken || Buffer.from(pageToken, 'base64').toString('base64') !== pageToken) ||
        (typeof pageToken === 'string') !== (queryMinimumTaskId !== undefined) ||
        typeof pageToken === 'string' && value.complete) {
        throw new TypeError('Cassandra History task due-index backfill state has invalid fields');
      }
      state = {
        formatVersion: 1,
        cursorTaskId: cursorTaskId.toString(),
        ...(queryMinimumTaskId === undefined ? {} : { queryMinimumTaskId: queryMinimumTaskId.toString() }),
        ...(typeof pageToken === 'string' ? { pageToken } : {}),
        complete: value.complete,
      };
    }

    const cursorTaskId = BigInt(state.cursorTaskId);
    if (!state.pageToken && cursorTaskId >= maximumExclusiveDueIndexTaskId - 1n) return true;
    const minimumTaskId = state.pageToken ? BigInt(state.queryMinimumTaskId!) : cursorTaskId + 1n;
    const page = await this.getTasks({
      shardId: safeShard,
      kind: source === 'transfer' ? 'transfer' : 'history',
      ...(source === 'outbound' ? { historyTaskType: 7 } : {}),
      minimumTaskId,
      maximumTaskId: maximumExclusiveDueIndexTaskId,
      pageSize: dueIndexBackfillPageSize,
      ...(state.pageToken ? { nextPageToken: state.pageToken } : {}),
    });
    if (state.complete && page.tasks.length === 0 && !page.nextPageToken) return true;
    const statements: CassandraStatement[] = [];
    for (const task of page.tasks) {
      const payload = dueIndexPayload(task);
      if (payload) statements.push(dueIndexStatement(safeShard, payload));
    }
    const nextCursorTaskId = page.tasks.length ? page.tasks[page.tasks.length - 1]!.taskId : cursorTaskId;
    const resumeEmptyPage = page.tasks.length === 0 && Boolean(page.nextPageToken);
    const nextState: CassandraHistoryTaskDueIndexBackfillState = {
      formatVersion: 1,
      cursorTaskId: nextCursorTaskId.toString(),
      ...(resumeEmptyPage ? {
        queryMinimumTaskId: (state.queryMinimumTaskId ?? minimumTaskId.toString()),
        pageToken: page.nextPageToken,
      } : {}),
      complete: !page.nextPageToken,
    };
    statements.push({
      query: `INSERT INTO executions(
        shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        ...backfillKey,
        Buffer.from(JSON.stringify(nextState), 'utf8'),
        dueIndexEncoding,
      ],
    });
    const applied = await commitCassandraHistoryShardBatch(
      this.connection, safeShard, expectedRangeId, statements,
    );
    if (!applied) throw new Error('Cassandra History task due-index backfill lost its shard range');
    return nextState.complete;
  }

  /** Reads due indexed tasks and reconciles markers across task updates and version changes. */
  async getDueIndexedTasks(
    shard: number,
    expectedRangeId: bigint,
    source: CassandraHistoryTaskDueIndexSource,
    maximumAvailableAt: number,
    pageSize: number,
    nextPageToken?: string,
  ): Promise<CassandraHistoryTaskPage> {
    const safeShard = shardId(shard);
    if (!Number.isSafeInteger(maximumAvailableAt) || !Number.isFinite(new Date(maximumAvailableAt).getTime()) ||
      !Number.isSafeInteger(pageSize) || pageSize < 1) {
      throw new RangeError('Cassandra History task due-index query bounds are invalid');
    }
    const pageState = paginationState(nextPageToken);
    const result = await this.connection.execute(`SELECT task_id, task_data, task_encoding, visibility_ts
      FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts <= ?`, [
      safeShard, taskDueIndexRowType, dueIndexNamespaceId, dueIndexWorkflowId, dueIndexRunId(source),
      new Date(maximumAvailableAt),
    ], { fetchSize: pageSize, ...(pageState ? { pageState } : {}) });
    const tasks: CassandraHistoryTask[] = [];
    const staleMarkers: CassandraStatement[] = [];
    const repairedMarkers: CassandraStatement[] = [];
    for (const rowValue of result.rows) {
      const row = rowValue as unknown as Record<string, unknown>;
      const rowTaskId = cassandraInt64(row.task_id, 'History task due-index task ID');
      const rowVisibility = row.visibility_ts;
      if (!(rowVisibility instanceof Date)) {
        throw new TypeError('Cassandra History task due-index row has an invalid visibility timestamp');
      }
      const removeMarker = (): void => {
        staleMarkers.push({
          query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
            AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
          parameters: dueIndexKey(safeShard, source, rowVisibility.getTime(), rowTaskId),
        });
      };
      let decoded: unknown;
      try {
        if (!(row.task_data instanceof Uint8Array) || row.task_encoding !== dueIndexEncoding) {
          throw new TypeError('Cassandra History task due-index row has an invalid payload or encoding');
        }
        decoded = JSON.parse(Buffer.from(row.task_data).toString('utf8')) as unknown;
      } catch {
        removeMarker();
        continue;
      }
      if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
        removeMarker();
        continue;
      }
      const value = decoded as Record<string, unknown>;
      const storageKind = value.storageKind;
      const storageRowType = Number(value.storageRowType);
      const storageVisibilityTimeMs = Number(value.storageVisibilityTimeMs);
      const availableAt = Number(value.availableAt);
      const unsupportedTransferTask = value.unsupportedTransferTask === true;
      let markerTaskId: bigint;
      try {
        markerTaskId = cassandraInt64(value.taskId, 'History task due-index task ID');
        if (typeof value.namespaceId !== 'string' || typeof value.workflowId !== 'string' ||
          typeof value.runId !== 'string' || value.source !== source || value.formatVersion !== 1 ||
          value.unsupportedTransferTask !== undefined && !unsupportedTransferTask ||
          unsupportedTransferTask && (source !== 'transfer' || value.namespaceId || value.workflowId || value.runId ||
            value.taskKind !== undefined) ||
          !unsupportedTransferTask && (!value.namespaceId || !value.workflowId || !value.runId) ||
          source === 'transfer' && (storageKind !== 'transfer' || storageRowType !== CassandraRowType.transferTask) ||
          source === 'outbound' && (storageKind !== 'history' || storageRowType !== 7) ||
          !Number.isSafeInteger(storageVisibilityTimeMs) ||
          !Number.isFinite(new Date(storageVisibilityTimeMs).getTime()) || !Number.isSafeInteger(availableAt) ||
          availableAt !== rowVisibility.getTime() || markerTaskId !== rowTaskId) {
          removeMarker();
          continue;
        }
        if (markerTaskId < 1n) {
          removeMarker();
          continue;
        }
      } catch {
        removeMarker();
        continue;
      }
      const task = await this.getTaskById(
        safeShard,
        storageKind as 'transfer' | 'history',
        markerTaskId,
        storageVisibilityTimeMs,
        storageKind === 'history' ? storageRowType : undefined,
      );
      const current = task ? dueIndexPayload(task) : undefined;
      if (!task || !current) {
        removeMarker();
        continue;
      }
      if (unsupportedTransferTask && !current.unsupportedTransferTask) {
        if (current.availableAt !== availableAt) removeMarker();
        repairedMarkers.push(dueIndexStatement(safeShard, current));
        continue;
      }
      if (source === 'transfer' && !unsupportedTransferTask && current.unsupportedTransferTask) {
        tasks.push(task);
        continue;
      }
      if (current.availableAt !== availableAt || current.namespaceId !== value.namespaceId ||
        current.workflowId !== value.workflowId || current.runId !== value.runId) {
        removeMarker();
        continue;
      }
      tasks.push(task);
    }
    if ((staleMarkers.length || repairedMarkers.length) && !await commitCassandraHistoryShardBatch(
      this.connection, safeShard, expectedRangeId, [...staleMarkers, ...repairedMarkers],
    )) {
      throw new Error('Cassandra History task due-index repair lost its shard range');
    }
    const nextToken = result.pageState?.length ? Buffer.from(result.pageState, 'hex').toString('base64') : undefined;
    return { tasks, ...(nextToken ? { nextPageToken: nextToken } : {}) };
  }

  async getTaskLookup(
    task: CassandraHistoryTask,
    key: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>,
  ): Promise<CassandraHistoryTaskLookup | undefined> {
    const page = await this.connection.execute(
      `SELECT task_data, task_encoding FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      [
        shardId(task.shardId),
        taskLookupRowType,
        types.Uuid.fromString(key.namespaceId),
        key.workflowId,
        types.Uuid.fromString(key.runId),
        defaultVisibilityTime,
        cassandraInt64(task.taskId, 'task ID'),
      ],
    );
    const row = page.rows[0] as unknown as Record<string, unknown> | undefined;
    if (!row) return undefined;
    if (!(row.task_data instanceof Uint8Array) || row.task_encoding !== 'json/plain') {
      throw new TypeError('Cassandra task lookup row has an invalid payload or encoding');
    }
    let decoded: Record<string, unknown>;
    try {
      const value = JSON.parse(Buffer.from(row.task_data).toString('utf8')) as unknown;
      if (!value || typeof value !== 'object' || Array.isArray(value)) throw new TypeError('Lookup is not an object');
      decoded = value as Record<string, unknown>;
    } catch (error) {
      throw new TypeError('Cassandra task lookup payload is invalid', { cause: error });
    }
    const expectedRowType = task.kind === 'history' ? task.historyTaskType ?? task.rowType : rowTypeByKind[task.kind];
    if (decoded.storageKind !== task.kind || Number(decoded.storageRowType) !== expectedRowType ||
      Number(decoded.storageVisibilityTimeMs) !== task.visibilityTimeMs) {
      throw new TypeError('Cassandra task lookup row does not match its task row');
    }
    const taskKind = decoded.taskKind;
    const scheduledEventId = decoded.scheduledEventId === undefined ? undefined : Number(decoded.scheduledEventId);
    const attempt = decoded.attempt === undefined ? undefined : Number(decoded.attempt);
    const hasSemanticLookup = taskKind !== undefined || decoded.scheduledEventId !== undefined || decoded.attempt !== undefined;
    if (hasSemanticLookup && (!isCassandraHistoryTaskKind(taskKind) ||
      !Number.isSafeInteger(scheduledEventId) || scheduledEventId! < 0 ||
      !Number.isSafeInteger(attempt) || attempt! < 0 || attempt! > 2_147_483_647)) {
      throw new TypeError('Cassandra task lookup payload has invalid task metadata');
    }
    const optionalString = (field: string): string | undefined => {
      const value = decoded[field];
      if (value !== undefined && typeof value !== 'string') {
        throw new TypeError(`Cassandra task lookup ${field} must be a string`);
      }
      return value as string | undefined;
    };
    const optionalInteger = (field: string, maximum = Number.MAX_SAFE_INTEGER): number | undefined => {
      const value = decoded[field];
      if (value === undefined) return undefined;
      const integer = Number(value);
      if (!Number.isSafeInteger(integer) || integer < 0 || integer > maximum) {
        throw new TypeError(`Cassandra task lookup ${field} must be a non-negative safe integer`);
      }
      return integer;
    };
    const taskQueue = optionalString('taskQueue');
    const taskQueueNamespaceId = optionalString('taskQueueNamespaceId');
    const triggerEventId = optionalInteger('triggerEventId');
    const triggerAttempt = optionalInteger('triggerAttempt', 2_147_483_647);
    const queryId = optionalString('queryId');
    const callbackDeliveryId = optionalString('callbackDeliveryId');
    const callbackDeliveryAttempt = optionalInteger('callbackDeliveryAttempt', 2_147_483_647);
    const workerCommandTaskToken = optionalString('workerCommandTaskToken');
    const timeoutType = optionalString('timeoutType');
    if (timeoutType !== undefined && (!isCassandraHistoryTimeoutKind(timeoutType) || taskKind !== 'timeout')) {
      throw new TypeError('Cassandra task lookup timeoutType is invalid');
    }
    if (taskQueueNamespaceId) types.Uuid.fromString(taskQueueNamespaceId);
    const resetAttempt = decoded.resetAttempt;
    if (resetAttempt !== undefined && typeof resetAttempt !== 'boolean') {
      throw new TypeError('Cassandra task lookup resetAttempt must be a boolean');
    }
    return {
      namespaceId: types.Uuid.fromString(key.namespaceId).toString(),
      workflowId: key.workflowId,
      runId: types.Uuid.fromString(key.runId).toString(),
      ...(isCassandraHistoryTaskKind(taskKind) ? {
        taskKind,
        scheduledEventId: scheduledEventId!,
        attempt: attempt!,
      } : {}),
      ...(taskQueue === undefined ? {} : { taskQueue }),
      ...(taskQueueNamespaceId ? { taskQueueNamespaceId } : {}),
      ...(triggerEventId === undefined ? {} : { triggerEventId }),
      ...(triggerAttempt === undefined ? {} : { triggerAttempt }),
      ...(queryId === undefined ? {} : { queryId }),
      ...(callbackDeliveryId === undefined ? {} : { callbackDeliveryId }),
      ...(callbackDeliveryAttempt === undefined ? {} : { callbackDeliveryAttempt }),
      ...(workerCommandTaskToken === undefined ? {} : { workerCommandTaskToken }),
      ...(typeof resetAttempt === 'boolean' ? { resetAttempt } : {}),
      ...(isCassandraHistoryTimeoutKind(timeoutType) ? { timeoutType } : {}),
    };
  }

  async getTasksForInvalidation(
    shard: number,
    key: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>,
    taskKind: TaskKind,
    scheduledEventId: number,
    attempt?: number,
  ): Promise<CassandraHistoryTask[]> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 0) {
      throw new RangeError('Cassandra task invalidation event ID must be a non-negative safe integer');
    }
    if (attempt !== undefined && (!Number.isSafeInteger(attempt) || attempt < 0 || attempt > 2_147_483_647)) {
      throw new RangeError('Cassandra task invalidation attempt must be a non-negative Cassandra int');
    }
    return (await this.getTasksForWorkflow(shard, key)).filter(task =>
      task.lookup?.taskKind === taskKind && task.lookup.scheduledEventId === scheduledEventId &&
      (attempt === undefined || task.lookup.attempt === attempt));
  }

  async getTasksForWorkflow(
    shard: number,
    key: Pick<WorkflowKey, 'namespaceId' | 'workflowId' | 'runId'>,
  ): Promise<CassandraHistoryTask[]> {
    const safeShard = shardId(shard);
    const values: unknown[] = [
      safeShard,
      taskLookupRowType,
      types.Uuid.fromString(key.namespaceId),
      key.workflowId,
      types.Uuid.fromString(key.runId),
      defaultVisibilityTime,
    ];
    const tasks: CassandraHistoryTask[] = [];
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(
        `SELECT task_data, task_encoding, task_id FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ?`,
        values,
        { fetchSize: 100, ...(pageState ? { pageState } : {}) },
      );
      for (const value of page.rows) {
        const row = value as unknown as Record<string, unknown>;
        const payload = row.task_data;
        if (!(payload instanceof Uint8Array) || row.task_encoding !== 'json/plain') {
          throw new TypeError('Cassandra task lookup row has an invalid payload or encoding');
        }
        let decoded: Record<string, unknown>;
        try {
          const value = JSON.parse(Buffer.from(payload).toString('utf8')) as unknown;
          if (!value || typeof value !== 'object' || Array.isArray(value)) throw new TypeError('Lookup is not an object');
          decoded = value as Record<string, unknown>;
        } catch (error) {
          throw new TypeError('Cassandra task lookup payload is invalid', { cause: error });
        }
        const kind = decoded.storageKind;
        if (kind !== 'transfer' && kind !== 'timer' && kind !== 'replication' && kind !== 'visibility' && kind !== 'history') {
          throw new TypeError('Cassandra task lookup payload has an invalid storage kind');
        }
        const rowTypeValue = Number(decoded.storageRowType);
        const visibilityTimeMs = Number(decoded.storageVisibilityTimeMs);
        const decodedVersion = decoded.version === undefined ? undefined : Number(decoded.version);
        const decodedTaskKind = decoded.taskKind;
        const decodedScheduledEventId = Number(decoded.scheduledEventId);
        const decodedAttempt = Number(decoded.attempt);
        const taskQueue = decoded.taskQueue;
        const taskQueueNamespaceId = decoded.taskQueueNamespaceId;
        const triggerEventId = decoded.triggerEventId === undefined ? undefined : Number(decoded.triggerEventId);
        const triggerAttempt = decoded.triggerAttempt === undefined ? undefined : Number(decoded.triggerAttempt);
        const callbackDeliveryAttempt = decoded.callbackDeliveryAttempt === undefined
          ? undefined : Number(decoded.callbackDeliveryAttempt);
        const queryId = decoded.queryId;
        const callbackDeliveryId = decoded.callbackDeliveryId;
        const workerCommandTaskToken = decoded.workerCommandTaskToken;
        const resetAttempt = decoded.resetAttempt;
        const timeoutType = decoded.timeoutType;
        const rowTypeMatches = kind === 'history'
          ? Number.isSafeInteger(rowTypeValue) && rowTypeValue > 0
          : rowTypeValue === rowTypeByKind[kind];
        const hasSemanticLookup = decodedTaskKind !== undefined || decoded.scheduledEventId !== undefined || decoded.attempt !== undefined;
        if (!rowTypeMatches ||
          !Number.isSafeInteger(visibilityTimeMs) || !Number.isFinite(new Date(visibilityTimeMs).getTime()) ||
          decodedVersion !== undefined && (!Number.isSafeInteger(decodedVersion) || decodedVersion < 0) ||
          (kind === 'transfer' || kind === 'timer') && (!isCassandraHistoryTaskKind(decodedTaskKind) ||
            !Number.isSafeInteger(decodedScheduledEventId) || decodedScheduledEventId < 0 ||
            !Number.isSafeInteger(decodedAttempt) || decodedAttempt < 0) ||
          hasSemanticLookup && (!isCassandraHistoryTaskKind(decodedTaskKind) ||
            !Number.isSafeInteger(decodedScheduledEventId) || decodedScheduledEventId < 0 ||
            !Number.isSafeInteger(decodedAttempt) || decodedAttempt < 0) ||
          taskQueue !== undefined && typeof taskQueue !== 'string' ||
          taskQueueNamespaceId !== undefined && typeof taskQueueNamespaceId !== 'string' ||
          triggerEventId !== undefined && (!Number.isSafeInteger(triggerEventId) || triggerEventId < 0) ||
          triggerAttempt !== undefined && (!Number.isSafeInteger(triggerAttempt) || triggerAttempt < 0) ||
          callbackDeliveryAttempt !== undefined && (!Number.isSafeInteger(callbackDeliveryAttempt) || callbackDeliveryAttempt < 0) ||
          queryId !== undefined && typeof queryId !== 'string' ||
          callbackDeliveryId !== undefined && typeof callbackDeliveryId !== 'string' ||
          workerCommandTaskToken !== undefined && typeof workerCommandTaskToken !== 'string' ||
          resetAttempt !== undefined && typeof resetAttempt !== 'boolean' ||
          timeoutType !== undefined && (!isCassandraHistoryTimeoutKind(timeoutType) || decodedTaskKind !== 'timeout')) {
          throw new TypeError('Cassandra task lookup payload has invalid task metadata');
        }
        if (typeof taskQueueNamespaceId === 'string' && taskQueueNamespaceId) {
          types.Uuid.fromString(taskQueueNamespaceId);
        }
        const lookup: CassandraHistoryTaskLookup = {
          namespaceId: types.Uuid.fromString(key.namespaceId).toString(),
          workflowId: key.workflowId,
          runId: types.Uuid.fromString(key.runId).toString(),
          ...(isCassandraHistoryTaskKind(decodedTaskKind) ? {
            taskKind: decodedTaskKind,
            scheduledEventId: decodedScheduledEventId,
            attempt: decodedAttempt,
          } : {}),
          ...(decodedVersion === undefined ? {} : { version: decodedVersion }),
          ...(typeof taskQueue === 'string' ? { taskQueue } : {}),
          ...(typeof taskQueueNamespaceId === 'string' && taskQueueNamespaceId ? { taskQueueNamespaceId } : {}),
          ...(triggerEventId === undefined ? {} : { triggerEventId }),
          ...(triggerAttempt === undefined ? {} : { triggerAttempt }),
          ...(typeof queryId === 'string' ? { queryId } : {}),
          ...(typeof callbackDeliveryId === 'string' ? { callbackDeliveryId } : {}),
          ...(callbackDeliveryAttempt === undefined ? {} : { callbackDeliveryAttempt }),
          ...(typeof workerCommandTaskToken === 'string' ? { workerCommandTaskToken } : {}),
          ...(typeof resetAttempt === 'boolean' ? { resetAttempt } : {}),
          ...(isCassandraHistoryTimeoutKind(timeoutType) ? { timeoutType } : {}),
        };
        tasks.push({
          shardId: safeShard,
          kind,
          rowType: rowTypeValue,
          ...(kind === 'history' ? { historyTaskType: rowTypeValue } : {}),
          taskId: cassandraInt64(row.task_id, 'task ID'),
          payload: new Uint8Array(),
          encoding: 'proto3',
          visibilityTimeMs,
          lookup,
        });
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);

    // Fetch payloads by primary key. Each lookup row records where its task is stored (kind, row
    // type, visibility time and task ID), so the queue rows are read with an exact key instead of
    // scanning the shard's whole queue for that task category.
    const lookupGroups = new Map<string, { first: CassandraHistoryTask; taskIds: bigint[] }>();
    for (const task of tasks) {
      const groupKey = `${task.kind}:${task.rowType}:${task.visibilityTimeMs}`;
      const group = lookupGroups.get(groupKey) ?? { first: task, taskIds: [] };
      group.taskIds.push(task.taskId);
      lookupGroups.set(groupKey, group);
    }
    const requests: Array<{ first: CassandraHistoryTask; taskIds: bigint[] }> = [];
    for (const group of lookupGroups.values()) {
      for (let offset = 0; offset < group.taskIds.length; offset += taskPayloadLookupChunkSize) {
        requests.push({ first: group.first, taskIds: group.taskIds.slice(offset, offset + taskPayloadLookupChunkSize) });
      }
    }
    const payloadByKey = new Map<string, { payload: Uint8Array; encoding: string }>();
    for (let offset = 0; offset < requests.length; offset += taskPayloadLookupConcurrency) {
      await Promise.all(requests.slice(offset, offset + taskPayloadLookupConcurrency).map(async ({ first, taskIds }) => {
        const identity = taskIdentity(first.kind, first.kind === 'history' ? first.rowType : undefined);
        const page = await this.connection.execute(`SELECT ${identity.dataColumn} AS task_data,
            ${identity.encodingColumn} AS task_encoding, visibility_ts, task_id FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ? AND task_id IN ?`, [
          safeShard,
          identity.rowType,
          identity.namespaceId,
          identity.workflowId,
          identity.runId,
          new Date(first.visibilityTimeMs),
          taskIds,
        ], { fetchSize: taskIds.length + 1 });
        for (const rowValue of page.rows) {
          const row = rowValue as unknown as Record<string, unknown>;
          if (!(row.task_data instanceof Uint8Array) || typeof row.task_encoding !== 'string' ||
            !(row.visibility_ts instanceof Date)) {
            throw new TypeError('Cassandra History task row has invalid payload, encoding, or visibility timestamp');
          }
          const key = `${first.kind}:${identity.rowType}:${row.visibility_ts.getTime()}:` +
            `${cassandraInt64(row.task_id, 'task ID')}`;
          payloadByKey.set(key, { payload: Uint8Array.from(row.task_data), encoding: row.task_encoding });
        }
      }));
    }
    return tasks.flatMap(task => {
      const payload = payloadByKey.get(`${task.kind}:${task.rowType}:${task.visibilityTimeMs}:${task.taskId}`);
      return payload ? [{ ...task, payload: payload.payload, encoding: payload.encoding }] : [];
    });
  }

  async rangeCompleteTasks(query: CassandraHistoryTaskQuery, expectedRangeId: bigint): Promise<void> {
    let nextPageToken = query.nextPageToken;
    const { nextPageToken: _initialPageToken, ...rangeQuery } = query;
    do {
      const page = await this.getTasks({
        ...rangeQuery,
        pageSize: Math.min(query.pageSize ?? 100, 100),
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      if (page.tasks.length) await this.completeTasks(page.tasks, expectedRangeId);
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
  }

  async hasTasks(query: CassandraHistoryTaskQuery): Promise<boolean> {
    const { values, where } = queryBounds(query);
    const result = await this.connection.execute(
      `SELECT task_id FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND ${where} LIMIT 1`,
      values,
    );
    return result.rows.length > 0;
  }
}
