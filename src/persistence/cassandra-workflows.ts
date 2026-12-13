import { types } from 'cassandra-driver';
import { parseCassandraUuid, cassandraUuidText, requireCassandraShardId } from './cassandra-shared.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import {
  cassandraHistoryTaskDeletionStatements,
  cassandraHistoryTaskStatements,
  type CassandraHistoryTask,
  type CassandraHistoryTaskInput,
} from './cassandra-history-tasks.js';
import { CassandraRowType } from './cassandra-row-types.js';

export const CASSANDRA_WORKFLOW_EXECUTION_ROW_TYPE = CassandraRowType.workflowExecution;
const ROW_TYPE_EXECUTION = CASSANDRA_WORKFLOW_EXECUTION_ROW_TYPE;
export const CASSANDRA_CURRENT_EXECUTION_RUN_ID = types.Uuid.fromString('30000000-0000-f000-f000-000000000001');
export const CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP = new Date(Date.UTC(2000, 0, 1));
// The driver runs with useBigIntAsLong, so bigint columns must be bound as JS bigint (types.Long is rejected).
export const CASSANDRA_EXECUTION_TASK_ID = -10n;
const MAX_CASSANDRA_INT64 = (1n << 63n) - 1n;

const CREATE_CURRENT_EXECUTION = `INSERT INTO executions(
    shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id,
    current_run_id, execution_state, execution_state_encoding,
    workflow_last_write_version, workflow_state
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS USING TTL 0`;

const UPDATE_CURRENT_EXECUTION = `UPDATE executions USING TTL 0
  SET current_run_id = ?, execution_state = ?, execution_state_encoding = ?,
    workflow_last_write_version = ?, workflow_state = ?
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?
  IF current_run_id = ? AND workflow_last_write_version = ? AND workflow_state = ?`;

const UPDATE_CURRENT_EXECUTION_RUN_ONLY = `UPDATE executions USING TTL 0
  SET current_run_id = ?, execution_state = ?, execution_state_encoding = ?,
    workflow_last_write_version = ?, workflow_state = ?
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?
  IF current_run_id = ?`;

const GET_WORKFLOW_EXECUTION_STATES_BY_WORKFLOW = `SELECT run_id, execution_state, execution_state_encoding FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?`;

const CREATE_WORKFLOW_EXECUTION = `INSERT INTO executions(
    shard_id, namespace_id, workflow_id, run_id, type,
    execution, execution_encoding, execution_state, execution_state_encoding,
    next_event_id, db_record_version, visibility_ts, task_id,
    activity_map, activity_map_encoding, timer_map, timer_map_encoding,
    child_executions_map, child_executions_map_encoding,
    request_cancel_map, request_cancel_map_encoding, signal_map, signal_map_encoding,
    signal_requested, chasm_node_map, chasm_node_map_encoding, buffered_events_list,
    checksum, checksum_encoding
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`;

const READ_WORKFLOW_EXECUTION = `SELECT execution, execution_encoding, execution_state,
    execution_state_encoding, next_event_id, db_record_version,
    activity_map, activity_map_encoding, timer_map, timer_map_encoding,
    child_executions_map, child_executions_map_encoding,
    request_cancel_map, request_cancel_map_encoding, signal_map, signal_map_encoding,
    signal_requested, chasm_node_map, chasm_node_map_encoding, buffered_events_list,
    checksum, checksum_encoding
  FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?`;

const READ_CURRENT_EXECUTION = `SELECT current_run_id, execution_state, execution_state_encoding,
    workflow_last_write_version, workflow_state
  FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?`;

const DELETE_WORKFLOW_EXECUTION = `DELETE FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?`;

const DELETE_CURRENT_EXECUTION = `DELETE FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?
  IF current_run_id = ?`;

const UPDATE_WORKFLOW_EXECUTION = `UPDATE executions SET
    execution = ?, execution_encoding = ?, execution_state = ?, execution_state_encoding = ?,
    next_event_id = ?, db_record_version = ?,
    activity_map = ?, activity_map_encoding = ?, timer_map = ?, timer_map_encoding = ?,
    child_executions_map = ?, child_executions_map_encoding = ?,
    request_cancel_map = ?, request_cancel_map_encoding = ?, signal_map = ?, signal_map_encoding = ?,
    signal_requested = ?, chasm_node_map = ?, chasm_node_map_encoding = ?, buffered_events_list = ?,
    checksum = ?, checksum_encoding = ?
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?
  IF db_record_version = ?`;

export interface CassandraDataBlob {
  data: Uint8Array;
  encoding: string;
}

export interface CassandraMutableStateMap<TKey extends string | bigint> {
  values: ReadonlyMap<TKey, Uint8Array>;
  encoding: string;
}

export interface CassandraBufferedEventBatch {
  encoding_type: string;
  version: number;
  data: Uint8Array;
}

export interface CassandraWorkflowMutableStateMaps {
  activities: CassandraMutableStateMap<bigint>;
  timers: CassandraMutableStateMap<string>;
  childExecutions: CassandraMutableStateMap<bigint>;
  requestCancels: CassandraMutableStateMap<bigint>;
  signals: CassandraMutableStateMap<bigint>;
  signalRequested: readonly string[];
  chasmNodes: CassandraMutableStateMap<string>;
  bufferedEvents: readonly CassandraBufferedEventBatch[];
}

export interface CassandraWorkflowExecutionKey {
  shardId: number;
  namespaceId: string;
  workflowId: string;
  runId: string;
  /** Additional executions-table row types can reuse the shard-fenced mutable-state protocol. */
  rowType?: number;
  /** Keep the current-execution pointer in a separate row type when sentinel run IDs could collide. */
  currentRowType?: number;
}

export type CassandraWorkflowCurrentExecutionKey = Omit<CassandraWorkflowExecutionKey, 'runId'>;

export interface CassandraWorkflowMutableStateSnapshot extends CassandraWorkflowExecutionKey {
  executionInfo: CassandraDataBlob;
  executionState: CassandraDataBlob;
  nextEventId: bigint;
  databaseRecordVersion: bigint;
  workflowLastWriteVersion: bigint;
  workflowState: number;
  maps: CassandraWorkflowMutableStateMaps;
  checksum?: CassandraDataBlob;
}

export type CassandraCurrentExecutionExpectation =
  | { kind: 'bypass' }
  | { kind: 'missing' }
  | {
    kind: 'previous';
    runId: string;
    workflowLastWriteVersion: bigint;
    workflowState: number;
  };

export interface CassandraWorkflowExecutionRecord extends CassandraWorkflowExecutionKey {
  executionInfo: CassandraDataBlob;
  executionState: CassandraDataBlob;
  nextEventId: bigint;
  databaseRecordVersion: bigint;
  maps: CassandraWorkflowMutableStateMaps;
  checksum?: CassandraDataBlob;
}

export function assertCassandraWorkflowDatabaseRecordVersion(
  expectedVersion: bigint,
  nextVersion: bigint,
): void {
  const expected = cassandraInt64(expectedVersion, 'expected db_record_version');
  const next = cassandraInt64(nextVersion, 'db_record_version');
  if (expected < 1n || expected === MAX_CASSANDRA_INT64 || next !== expected + 1n) {
    throw new RangeError('Cassandra workflow db_record_version must advance by exactly one');
  }
}

export interface CassandraCurrentExecutionRecord extends Omit<CassandraWorkflowExecutionKey, 'runId'> {
  runId: string;
  executionState: CassandraDataBlob;
  workflowLastWriteVersion: bigint;
  workflowState: number;
}

export interface CassandraWorkflowExecutionCreateInput {
  snapshot: CassandraWorkflowMutableStateSnapshot;
  expectedShardRangeId: bigint;
  expectedCurrentExecution: CassandraCurrentExecutionExpectation;
  tasks?: readonly CassandraHistoryTaskInput[];
  additionalStatements?: readonly CassandraStatement[];
}

export type CassandraWorkflowExecutionUpdateInput = {
  snapshot: CassandraWorkflowMutableStateSnapshot;
  expectedDatabaseRecordVersion: bigint;
  expectedShardRangeId: bigint;
  tasks?: readonly CassandraHistoryTaskInput[];
  deleteTasks?: readonly CassandraHistoryTask[];
  additionalStatements?: readonly CassandraStatement[];
} & (
  | { currentExecutionMode?: 'update'; expectedCurrentRunId: string }
  | { currentExecutionMode: 'ignore' | 'bypass' }
);

const emptyMap = <TKey extends string | bigint>(encoding = 'proto3'): CassandraMutableStateMap<TKey> => ({
  values: new Map(),
  encoding,
});

export function emptyCassandraWorkflowMutableStateMaps(encoding = 'proto3'): CassandraWorkflowMutableStateMaps {
  return {
    activities: emptyMap(encoding),
    timers: emptyMap(encoding),
    childExecutions: emptyMap(encoding),
    requestCancels: emptyMap(encoding),
    signals: emptyMap(encoding),
    signalRequested: [],
    chasmNodes: emptyMap(encoding),
    bufferedEvents: [],
  };
}

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra workflow ${field} must be a UUID`);
}

function uuidString(value: unknown, field: string): string {
  return cassandraUuidText(value, `Cassandra workflow ${field} must be a UUID`);
}

function positiveShardId(shardId: number): number {
  return requireCassandraShardId(shardId, `History shard ID ${shardId} must be a positive Cassandra int`);
}

function executionKey(key: CassandraWorkflowExecutionKey): unknown[] {
  if (!key.workflowId) throw new TypeError('Cassandra workflow workflowId must not be empty');
  const rowType = key.rowType ?? ROW_TYPE_EXECUTION;
  if (!Number.isSafeInteger(rowType) || rowType < 1 || rowType > 2_147_483_647) {
    throw new RangeError('Cassandra workflow execution row type must be a positive Cassandra int');
  }
  return [
    positiveShardId(key.shardId),
    rowType,
    uuid(key.namespaceId, 'namespaceId'),
    key.workflowId,
    uuid(key.runId, 'runId'),
    CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP,
    CASSANDRA_EXECUTION_TASK_ID,
  ];
}

function currentExecutionKey(key: CassandraWorkflowCurrentExecutionKey): unknown[] {
  const rowType = key.currentRowType ?? key.rowType ?? ROW_TYPE_EXECUTION;
  if (!Number.isSafeInteger(rowType) || rowType < 1 || rowType > 2_147_483_647) {
    throw new RangeError('Cassandra workflow current execution row type must be a positive Cassandra int');
  }
  return [
    positiveShardId(key.shardId),
    rowType,
    uuid(key.namespaceId, 'namespaceId'),
    key.workflowId,
    CASSANDRA_CURRENT_EXECUTION_RUN_ID,
    CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP,
    CASSANDRA_EXECUTION_TASK_ID,
  ];
}

function mapBytes<TKey extends string | bigint>(map: CassandraMutableStateMap<TKey>, field: string): Map<unknown, Buffer> {
  if (!map.encoding) throw new TypeError(`Cassandra workflow ${field} map encoding must not be empty`);
  const result = new Map<unknown, Buffer>();
  for (const [key, value] of map.values) {
    const encodedKey = typeof key === 'bigint' ? cassandraInt64(key, `${field} map key`) : key;
    if (typeof encodedKey === 'string' && encodedKey.length === 0) {
      throw new TypeError(`Cassandra workflow ${field} map keys must not be empty`);
    }
    if (!(value instanceof Uint8Array)) throw new TypeError(`Cassandra workflow ${field} map values must be bytes`);
    result.set(encodedKey, Buffer.from(value));
  }
  return result;
}

function stateColumns(snapshot: CassandraWorkflowMutableStateSnapshot): unknown[] {
  if (!snapshot.executionInfo.encoding || !snapshot.executionState.encoding) {
    throw new TypeError('Cassandra workflow execution blobs must include encodings');
  }
  if (!(snapshot.executionInfo.data instanceof Uint8Array) || !(snapshot.executionState.data instanceof Uint8Array)) {
    throw new TypeError('Cassandra workflow execution blobs must contain bytes');
  }
  const nextEventId = cassandraInt64(snapshot.nextEventId, 'next_event_id');
  const databaseRecordVersion = cassandraInt64(snapshot.databaseRecordVersion, 'db_record_version');
  const workflowLastWriteVersion = cassandraInt64(snapshot.workflowLastWriteVersion, 'workflow_last_write_version');
  if (nextEventId < 1n || databaseRecordVersion < 1n) {
    throw new RangeError('Cassandra workflow next event ID and database record version must be positive');
  }
  if (!Number.isSafeInteger(snapshot.workflowState) || snapshot.workflowState < 0) {
    throw new RangeError('Cassandra workflow state must be a non-negative integer');
  }
  const maps = snapshot.maps;
  for (const batch of maps.bufferedEvents) {
    if (!batch.encoding_type || !Number.isSafeInteger(batch.version) || !(batch.data instanceof Uint8Array)) {
      throw new TypeError('Cassandra buffered event batches require an encoding, integer version, and byte data');
    }
  }
  const checksum = snapshot.checksum ?? { data: new Uint8Array(), encoding: 'proto3' };
  if (!checksum.encoding || !(checksum.data instanceof Uint8Array)) {
    throw new TypeError('Cassandra workflow checksum must contain bytes and an encoding');
  }
  return [
    Buffer.from(snapshot.executionInfo.data), snapshot.executionInfo.encoding,
    Buffer.from(snapshot.executionState.data), snapshot.executionState.encoding,
    nextEventId, databaseRecordVersion,
    mapBytes(maps.activities, 'activity'), maps.activities.encoding,
    mapBytes(maps.timers, 'timer'), maps.timers.encoding,
    mapBytes(maps.childExecutions, 'child execution'), maps.childExecutions.encoding,
    mapBytes(maps.requestCancels, 'request cancel'), maps.requestCancels.encoding,
    mapBytes(maps.signals, 'signal'), maps.signals.encoding,
    new Set(maps.signalRequested.map(requestId => uuid(requestId, 'signal request ID'))),
    mapBytes(maps.chasmNodes, 'CHASM node'), maps.chasmNodes.encoding,
    maps.bufferedEvents.map(batch => ({
      encoding_type: batch.encoding_type,
      version: batch.version,
      data: Buffer.from(batch.data),
    })),
    Buffer.from(checksum.data), checksum.encoding,
    workflowLastWriteVersion, snapshot.workflowState,
  ];
}

function readBlob(row: Record<string, unknown>, dataField: string, encodingField: string): CassandraDataBlob {
  const data = row[dataField];
  const encoding = row[encodingField];
  if (!(data instanceof Uint8Array) || typeof encoding !== 'string' || !encoding) {
    throw new TypeError(`Cassandra workflow column ${dataField} has an invalid serialized blob`);
  }
  return { data: Uint8Array.from(data), encoding };
}

function nullableBlob(row: Record<string, unknown>, dataField: string, encodingField: string): CassandraDataBlob | undefined {
  if (row[dataField] === null || row[dataField] === undefined) return undefined;
  return readBlob(row, dataField, encodingField);
}

function mutableStateMaps(row: Record<string, unknown>): CassandraWorkflowExecutionRecord['maps'] {
  const mapValue = <TKey extends string | bigint>(
    dataField: string,
    encodingField: string,
    keyType: 'string' | 'bigint',
  ): CassandraMutableStateMap<TKey> => {
    // Cassandra stores an empty non-frozen collection as null, so the driver returns null for empty maps.
    const values = row[dataField] ?? new Map();
    const encoding = row[encodingField];
    if (!(values instanceof Map) || typeof encoding !== 'string' || !encoding) {
      throw new TypeError(`Cassandra workflow column ${dataField} has an invalid serialized map`);
    }
    for (const [key, value] of values) {
      if (typeof key !== keyType || !(value instanceof Uint8Array)) {
        throw new TypeError(`Cassandra workflow column ${dataField} has invalid map entries`);
      }
    }
    return { values: values as ReadonlyMap<TKey, Uint8Array>, encoding };
  };
  // Empty sets and lists read back as null from Cassandra; treat them as empty collections.
  const signalRequested = row.signal_requested ?? [];
  if (typeof (signalRequested as { [Symbol.iterator]?: unknown })[Symbol.iterator] !== 'function') {
    throw new TypeError('Cassandra workflow column signal_requested has an invalid set');
  }
  const bufferedEvents = row.buffered_events_list ?? [];
  if (!Array.isArray(bufferedEvents)) {
    throw new TypeError('Cassandra workflow column buffered_events_list has an invalid list');
  }
  return {
    activities: mapValue<bigint>('activity_map', 'activity_map_encoding', 'bigint'),
    timers: mapValue<string>('timer_map', 'timer_map_encoding', 'string'),
    childExecutions: mapValue<bigint>('child_executions_map', 'child_executions_map_encoding', 'bigint'),
    requestCancels: mapValue<bigint>('request_cancel_map', 'request_cancel_map_encoding', 'bigint'),
    signals: mapValue<bigint>('signal_map', 'signal_map_encoding', 'bigint'),
    signalRequested: [...signalRequested as Iterable<unknown>].map(value => uuidString(value, 'signal request ID')),
    chasmNodes: mapValue<string>('chasm_node_map', 'chasm_node_map_encoding', 'string'),
    bufferedEvents: bufferedEvents as CassandraBufferedEventBatch[],
  };
}

function workflowExecutionRecord(
  row: Record<string, unknown> | undefined,
  key: CassandraWorkflowExecutionKey,
): CassandraWorkflowExecutionRecord | undefined {
  if (!row) return undefined;
  const checksum = nullableBlob(row, 'checksum', 'checksum_encoding');
  return {
    ...key,
    executionInfo: readBlob(row, 'execution', 'execution_encoding'),
    executionState: readBlob(row, 'execution_state', 'execution_state_encoding'),
    nextEventId: cassandraInt64(row.next_event_id, 'next_event_id'),
    databaseRecordVersion: cassandraInt64(row.db_record_version, 'db_record_version'),
    maps: mutableStateMaps(row),
    ...(checksum ? { checksum } : {}),
  };
}

function currentExecutionRecord(
  row: Record<string, unknown> | undefined,
  key: CassandraWorkflowCurrentExecutionKey,
): CassandraCurrentExecutionRecord | undefined {
  if (!row) return undefined;
  const workflowState = row.workflow_state;
  if (!Number.isSafeInteger(workflowState) || typeof row.execution_state_encoding !== 'string') {
    throw new TypeError('Cassandra current workflow record has invalid state columns');
  }
  return {
    shardId: key.shardId,
    namespaceId: key.namespaceId,
    workflowId: key.workflowId,
    ...(key.rowType === undefined ? {} : { rowType: key.rowType }),
    ...(key.currentRowType === undefined ? {} : { currentRowType: key.currentRowType }),
    runId: uuidString(row.current_run_id, 'current run ID'),
    executionState: readBlob(row, 'execution_state', 'execution_state_encoding'),
    workflowLastWriteVersion: cassandraInt64(row.workflow_last_write_version, 'workflow_last_write_version'),
    workflowState: workflowState as number,
  };
}

export class CassandraWorkflowMutableStateStore {
  constructor(private readonly connection: CassandraConnection) {}

  async getWorkflowExecution(key: CassandraWorkflowExecutionKey): Promise<CassandraWorkflowExecutionRecord | undefined> {
    const result = await this.connection.execute(READ_WORKFLOW_EXECUTION, executionKey(key));
    return workflowExecutionRecord(result.rows[0], key);
  }

  async getWorkflowExecutionStatesByWorkflow(
    key: CassandraWorkflowCurrentExecutionKey,
  ): Promise<Array<{ runId: string; executionState: CassandraDataBlob }>> {
    const candidates: Array<{ runId: string; executionState: CassandraDataBlob }> = [];
    const rowType = key.rowType ?? ROW_TYPE_EXECUTION;
    const currentSharesExecutionRowType = (key.currentRowType ?? rowType) === rowType;
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(GET_WORKFLOW_EXECUTION_STATES_BY_WORKFLOW, [
        positiveShardId(key.shardId), rowType,
        uuid(key.namespaceId, 'namespaceId'), key.workflowId,
      ], { fetchSize: 100, ...(pageState ? { pageState } : {}) });
      for (const row of page.rows) {
        const runId = uuidString(row.run_id, 'runId');
        if (currentSharesExecutionRowType && runId === CASSANDRA_CURRENT_EXECUTION_RUN_ID.toString()) continue;
        candidates.push({
          runId,
          executionState: readBlob(row as Record<string, unknown>, 'execution_state', 'execution_state_encoding'),
        });
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return candidates;
  }

  async getCurrentExecution(key: CassandraWorkflowCurrentExecutionKey): Promise<CassandraCurrentExecutionRecord | undefined> {
    const result = await this.connection.execute(READ_CURRENT_EXECUTION, currentExecutionKey(key));
    return currentExecutionRecord(result.rows[0], key);
  }

  async deleteWorkflowExecution(
    key: CassandraWorkflowExecutionKey,
    expectedShardRangeId: bigint,
    deleteTasks: readonly CassandraHistoryTask[] = [],
    additionalStatements: readonly CassandraStatement[] = [],
  ): Promise<void> {
    const currentExecution = await this.getCurrentExecution(key);
    const statements: CassandraStatement[] = [{
      query: DELETE_WORKFLOW_EXECUTION,
      parameters: executionKey(key),
    }];
    if (currentExecution?.runId === uuid(key.runId, 'runId').toString()) {
      statements.push({
        query: DELETE_CURRENT_EXECUTION,
        parameters: [...currentExecutionKey(key), uuid(key.runId, 'runId')],
      });
    }
    const applied = await commitCassandraHistoryShardBatch(this.connection, key.shardId, expectedShardRangeId, [
      ...statements,
      ...cassandraHistoryTaskDeletionStatements(deleteTasks),
      ...additionalStatements,
    ]);
    if (!applied) throw new Error('Cassandra workflow deletion failed its conditional write');
  }

  async deleteCurrentExecution(
    key: CassandraWorkflowCurrentExecutionKey,
    expectedRunId: string,
    expectedShardRangeId: bigint,
  ): Promise<boolean> {
    return commitCassandraHistoryShardBatch(this.connection, key.shardId, expectedShardRangeId, [{
      query: DELETE_CURRENT_EXECUTION,
      parameters: [...currentExecutionKey(key), uuid(expectedRunId, 'expected current runId')],
    }]);
  }

  createWorkflowExecutionStatements(input: CassandraWorkflowExecutionCreateInput): CassandraStatement[] {
    const { snapshot } = input;
    const shardId = positiveShardId(snapshot.shardId);
    const currentKey = currentExecutionKey(snapshot);
    const blobState = Buffer.from(snapshot.executionState.data);
    const lastWriteVersion = cassandraInt64(snapshot.workflowLastWriteVersion, 'workflow_last_write_version');
    const state = snapshot.workflowState;
    const mapState = stateColumns(snapshot);
    const currentStatement: CassandraStatement | undefined = (() => {
      switch (input.expectedCurrentExecution.kind) {
        case 'bypass':
          return undefined;
        case 'missing':
          return {
            query: CREATE_CURRENT_EXECUTION,
            parameters: [
              ...currentKey,
              uuid(snapshot.runId, 'runId'),
              blobState,
              snapshot.executionState.encoding,
              lastWriteVersion,
              state,
            ],
          };
        case 'previous':
          return {
            query: UPDATE_CURRENT_EXECUTION,
            parameters: [
              uuid(snapshot.runId, 'runId'),
              blobState,
              snapshot.executionState.encoding,
              lastWriteVersion,
              state,
              ...currentKey,
              uuid(input.expectedCurrentExecution.runId, 'previous runId'),
              cassandraInt64(
                input.expectedCurrentExecution.workflowLastWriteVersion,
                'previous workflow_last_write_version',
              ),
              input.expectedCurrentExecution.workflowState,
            ],
          };
      }
    })();
    const createStatement: CassandraStatement = {
      query: CREATE_WORKFLOW_EXECUTION,
      parameters: [
        shardId,
        uuid(snapshot.namespaceId, 'namespaceId'),
        snapshot.workflowId,
        uuid(snapshot.runId, 'runId'),
        snapshot.rowType ?? ROW_TYPE_EXECUTION,
        ...mapState.slice(0, 6),
        CASSANDRA_DEFAULT_VISIBILITY_TIMESTAMP,
        CASSANDRA_EXECUTION_TASK_ID,
        ...mapState.slice(6, 22),
      ],
    };
    const taskStatements = cassandraHistoryTaskStatements(shardId, input.tasks ?? []);
    return [
      ...(currentStatement ? [currentStatement] : []),
      createStatement,
      ...taskStatements,
      ...(input.additionalStatements ?? []),
    ];
  }

  async createWorkflowExecution(input: CassandraWorkflowExecutionCreateInput): Promise<boolean> {
    return commitCassandraHistoryShardBatch(
      this.connection,
      input.snapshot.shardId,
      input.expectedShardRangeId,
      this.createWorkflowExecutionStatements(input),
    );
  }

  async updateWorkflowExecution(input: CassandraWorkflowExecutionUpdateInput): Promise<boolean> {
    const { snapshot } = input;
    assertCassandraWorkflowDatabaseRecordVersion(
      input.expectedDatabaseRecordVersion,
      snapshot.databaseRecordVersion,
    );
    const key = executionKey(snapshot);
    const currentKey = currentExecutionKey(snapshot);
    const mapState = stateColumns(snapshot);
    let currentStatement: CassandraStatement | undefined;
    if (input.currentExecutionMode === undefined || input.currentExecutionMode === 'update') {
      currentStatement = {
        query: UPDATE_CURRENT_EXECUTION_RUN_ONLY,
        parameters: [
          uuid(snapshot.runId, 'runId'),
          Buffer.from(snapshot.executionState.data),
          snapshot.executionState.encoding,
          cassandraInt64(snapshot.workflowLastWriteVersion, 'workflow_last_write_version'),
          snapshot.workflowState,
          ...currentKey,
          uuid(input.expectedCurrentRunId, 'expected current runId'),
        ],
      };
    } else if (input.currentExecutionMode === 'bypass') {
      const current = await this.getCurrentExecution(snapshot);
      if (current?.runId === uuid(snapshot.runId, 'runId').toString()) {
        throw new Error('Cassandra workflow cannot bypass its current execution row');
      }
    }
    const updateStatement: CassandraStatement = {
      query: UPDATE_WORKFLOW_EXECUTION,
      parameters: [
        ...mapState.slice(0, 22),
        ...key,
        input.expectedDatabaseRecordVersion,
      ],
    };
    const taskStatements = cassandraHistoryTaskStatements(snapshot.shardId, input.tasks ?? []);
    return commitCassandraHistoryShardBatch(this.connection, snapshot.shardId, input.expectedShardRangeId, [
      ...(currentStatement ? [currentStatement] : []),
      updateStatement,
      ...taskStatements,
      ...cassandraHistoryTaskDeletionStatements(input.deleteTasks ?? []),
      ...(input.additionalStatements ?? []),
    ]);
  }

  async replicateWorkflowExecutionSnapshot(
    snapshot: CassandraWorkflowMutableStateSnapshot,
    expectedShardRangeId: bigint,
    current: boolean,
    additionalStatements: readonly CassandraStatement[] = [],
  ): Promise<boolean> {
    const existing = await this.getWorkflowExecution(snapshot);
    const executionStatement = existing ? {
      query: UPDATE_WORKFLOW_EXECUTION,
      parameters: [
        ...stateColumns(snapshot).slice(0, 22),
        ...executionKey(snapshot),
        existing.databaseRecordVersion,
      ],
    } : this.createWorkflowExecutionStatements({
      snapshot,
      expectedShardRangeId,
      expectedCurrentExecution: { kind: 'bypass' },
    })[0]!;
    const statements: CassandraStatement[] = [executionStatement];
    if (current) {
      const currentExecution = await this.getCurrentExecution(snapshot);
      const key = currentExecutionKey(snapshot);
      statements.push(currentExecution ? {
        query: UPDATE_CURRENT_EXECUTION,
        parameters: [
          uuid(snapshot.runId, 'runId'),
          Buffer.from(snapshot.executionState.data),
          snapshot.executionState.encoding,
          snapshot.workflowLastWriteVersion,
          snapshot.workflowState,
          ...key,
          uuid(currentExecution.runId, 'current runId'),
          currentExecution.workflowLastWriteVersion,
          currentExecution.workflowState,
        ],
      } : {
        query: CREATE_CURRENT_EXECUTION,
        parameters: [
          ...key,
          uuid(snapshot.runId, 'runId'),
          Buffer.from(snapshot.executionState.data),
          snapshot.executionState.encoding,
          snapshot.workflowLastWriteVersion,
          snapshot.workflowState,
        ],
      });
    }
    return commitCassandraHistoryShardBatch(this.connection, snapshot.shardId, expectedShardRangeId, [
      ...statements,
      ...additionalStatements,
    ]);
  }

  async clearReplicatedCurrentExecution(
    key: CassandraWorkflowCurrentExecutionKey,
    expectedShardRangeId: bigint,
  ): Promise<boolean> {
    const current = await this.getCurrentExecution(key);
    if (!current) return true;
    return commitCassandraHistoryShardBatch(this.connection, key.shardId, expectedShardRangeId, [{
      query: DELETE_CURRENT_EXECUTION,
      parameters: [...currentExecutionKey(key), uuid(current.runId, 'current runId')],
    }]);
  }
}
