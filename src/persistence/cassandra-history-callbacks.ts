import { randomUUID } from 'node:crypto';
import { types } from 'cassandra-driver';
import type { CallbackDeliveryRecord, CallbackDeliveryState, CallbackTriggerKind, WorkflowKey } from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { CassandraRowType } from './cassandra-row-types.js';

const callbackRowType = CassandraRowType.callback;
const callbackDueRowType = CassandraRowType.callbackDue;
const callbackListReadPageSize = 500;
const defaultVisibilityTime = new Date(Date.UTC(2000, 0, 1));
const callbackDueWorkflowId = '20000000-9000-f000-f000-000000000000';
const callbackDueRunId = types.Uuid.fromString('30000000-9000-f000-f000-000000000000');
export const CASSANDRA_HISTORY_CALLBACK_ID_PREFIX = 'cassandra-callback:';

export interface CassandraHistoryCallbackLocator extends WorkflowKey {
  historyShardId: number;
  taskId: bigint;
}

export interface CassandraHistoryCallbackRow {
  locator: CassandraHistoryCallbackLocator;
  record: CallbackDeliveryRecord;
  pendingTaskAttempt?: number;
  payload: Uint8Array;
}

export interface CassandraStoredCallback {
  formatVersion: 1;
  callback: Record<string, unknown>;
  trigger: CallbackTriggerKind;
  updateId?: string;
  registrationEventId: number;
  callbackIndex: number;
  registrationTime: number;
  state: CallbackDeliveryState;
  attempt: number;
  lastAttemptCompleteTime?: number;
  lastAttemptFailure?: Record<string, unknown>;
  nextAttemptScheduleTime?: number;
  blockedReason: string;
  requestId: string;
  triggerEventId?: number;
  leaseOwner?: string;
  leaseUntil?: number;
  pendingTaskAttempt?: number;
}
type StoredCallback = CassandraStoredCallback;
type MutableCallbackFields = Omit<StoredCallback, 'formatVersion'>;
export type CassandraHistoryCallbackUpdate = {
  [Key in keyof MutableCallbackFields]?: MutableCallbackFields[Key] | undefined;
};

const triggers = new Set<CallbackTriggerKind>([
  'workflow-closed', 'activity-closed', 'nexus-operation-completed', 'workflow-update-completed',
]);
const states = new Set<CallbackDeliveryState>([
  'standby', 'scheduled', 'backing-off', 'failed', 'succeeded', 'blocked',
]);

function safeShardId(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new RangeError('Cassandra callback History shard ID must be a positive Cassandra int');
  }
  return value;
}

function safeTimestamp(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || !Number.isFinite(new Date(value).getTime())) {
    throw new RangeError(`Cassandra callback ${name} must be a safe timestamp`);
  }
  return value;
}

function callbackKey(locator: CassandraHistoryCallbackLocator): unknown[] {
  return [
    safeShardId(locator.historyShardId),
    callbackRowType,
    types.Uuid.fromString(locator.namespaceId),
    locator.workflowId,
    types.Uuid.fromString(locator.runId),
    defaultVisibilityTime,
    cassandraInt64(locator.taskId, 'callback delivery ID'),
  ];
}

function callbackId(locator: CassandraHistoryCallbackLocator): string {
  const encoded = Buffer.from(JSON.stringify({
    historyShardId: locator.historyShardId,
    namespaceId: locator.namespaceId,
    workflowId: locator.workflowId,
    runId: locator.runId,
    taskId: locator.taskId.toString(),
  }), 'utf8').toString('base64url');
  return `${CASSANDRA_HISTORY_CALLBACK_ID_PREFIX}${encoded}`;
}

export function parseCassandraHistoryCallbackId(id: string): CassandraHistoryCallbackLocator | undefined {
  if (!id.startsWith(CASSANDRA_HISTORY_CALLBACK_ID_PREFIX)) return undefined;
  const encoded = id.slice(CASSANDRA_HISTORY_CALLBACK_ID_PREFIX.length);
  let parsed: unknown;
  try {
    const bytes = Buffer.from(encoded, 'base64url');
    if (!encoded || bytes.toString('base64url') !== encoded) return undefined;
    parsed = JSON.parse(bytes.toString('utf8')) as unknown;
  } catch {
    return undefined;
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return undefined;
  const value = parsed as Record<string, unknown>;
  if (!Number.isSafeInteger(value.historyShardId) || Number(value.historyShardId) < 1 ||
    typeof value.namespaceId !== 'string' || typeof value.workflowId !== 'string' || !value.workflowId ||
    typeof value.runId !== 'string') return undefined;
  try {
    return {
      historyShardId: safeShardId(Number(value.historyShardId)),
      namespaceId: types.Uuid.fromString(value.namespaceId).toString(),
      workflowId: value.workflowId,
      runId: types.Uuid.fromString(value.runId).toString(),
      taskId: cassandraInt64(value.taskId, 'callback delivery ID'),
    };
  } catch {
    return undefined;
  }
}

function callbackPayload(value: unknown): Uint8Array {
  const encoded = JSON.stringify(value);
  if (encoded === undefined) throw new TypeError('Cassandra callback delivery payload is not serializable');
  return Buffer.from(encoded, 'utf8');
}

function dueTime(row: CassandraHistoryCallbackRow): number | undefined {
  if (row.pendingTaskAttempt !== undefined ||
    !['scheduled', 'backing-off', 'blocked'].includes(row.record.state)) return undefined;
  return Math.max(row.record.nextAttemptScheduleTime ?? 0, row.record.leaseUntil ?? 0);
}

function dueKey(row: CassandraHistoryCallbackRow, dueAt: number): unknown[] {
  return [
    safeShardId(row.locator.historyShardId),
    callbackDueRowType,
    types.Uuid.fromString(row.locator.namespaceId),
    callbackDueWorkflowId,
    callbackDueRunId,
    new Date(safeTimestamp(dueAt, 'delivery due time')),
    cassandraInt64(row.locator.taskId, 'callback delivery ID'),
  ];
}

function duePayload(row: CassandraHistoryCallbackRow, dueAt: number): Uint8Array {
  return Buffer.from(JSON.stringify({
    formatVersion: 1,
    historyShardId: row.locator.historyShardId,
    namespaceId: row.locator.namespaceId,
    workflowId: row.locator.workflowId,
    runId: row.locator.runId,
    taskId: row.locator.taskId.toString(),
    dueAt,
  }), 'utf8');
}

function recordFromStored(
  locator: CassandraHistoryCallbackLocator,
  stored: StoredCallback,
): CallbackDeliveryRecord {
  return {
    id: callbackId(locator),
    namespaceId: locator.namespaceId,
    workflowId: locator.workflowId,
    runId: locator.runId,
    callback: stored.callback,
    trigger: stored.trigger,
    ...(stored.updateId === undefined ? {} : { updateId: stored.updateId }),
    registrationEventId: stored.registrationEventId,
    callbackIndex: stored.callbackIndex,
    registrationTime: stored.registrationTime,
    state: stored.state,
    attempt: stored.attempt,
    ...(stored.lastAttemptCompleteTime === undefined ? {} : {
      lastAttemptCompleteTime: stored.lastAttemptCompleteTime,
    }),
    ...(stored.lastAttemptFailure === undefined ? {} : { lastAttemptFailure: stored.lastAttemptFailure }),
    ...(stored.nextAttemptScheduleTime === undefined ? {} : {
      nextAttemptScheduleTime: stored.nextAttemptScheduleTime,
    }),
    blockedReason: stored.blockedReason,
    requestId: stored.requestId,
    ...(stored.triggerEventId === undefined ? {} : { triggerEventId: stored.triggerEventId }),
    ...(stored.leaseOwner === undefined ? {} : { leaseOwner: stored.leaseOwner }),
    ...(stored.leaseUntil === undefined ? {} : { leaseUntil: stored.leaseUntil }),
  };
}

function decodeStored(payload: Uint8Array): StoredCallback {
  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(payload).toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra callback delivery payload is invalid JSON', { cause: error });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra callback delivery payload must be an object');
  }
  const stored = value as Record<string, unknown>;
  const numberField = (name: string, minimum = 0): number | undefined => {
    if (stored[name] === undefined) return undefined;
    const parsed = Number(stored[name]);
    if (!Number.isSafeInteger(parsed) || parsed < minimum) {
      throw new TypeError(`Cassandra callback delivery ${name} is invalid`);
    }
    return parsed;
  };
  const callback = stored.callback;
  const registrationEventId = numberField('registrationEventId');
  const callbackIndex = numberField('callbackIndex');
  const registrationTime = numberField('registrationTime');
  const attempt = numberField('attempt');
  const triggerEventId = numberField('triggerEventId');
  const lastAttemptCompleteTime = numberField('lastAttemptCompleteTime');
  const nextAttemptScheduleTime = numberField('nextAttemptScheduleTime');
  const leaseUntil = numberField('leaseUntil');
  const pendingTaskAttempt = numberField('pendingTaskAttempt', 1);
  if (stored.formatVersion !== 1 || !callback || typeof callback !== 'object' || Array.isArray(callback) ||
    typeof stored.trigger !== 'string' || !triggers.has(stored.trigger as CallbackTriggerKind) ||
    registrationEventId === undefined || callbackIndex === undefined || registrationTime === undefined ||
    typeof stored.state !== 'string' || !states.has(stored.state as CallbackDeliveryState) ||
    attempt === undefined ||
    stored.blockedReason !== undefined && typeof stored.blockedReason !== 'string' ||
    typeof stored.requestId !== 'string' || !stored.requestId ||
    stored.updateId !== undefined && (typeof stored.updateId !== 'string' || !stored.updateId) ||
    stored.lastAttemptFailure !== undefined &&
      (!stored.lastAttemptFailure || typeof stored.lastAttemptFailure !== 'object' || Array.isArray(stored.lastAttemptFailure)) ||
    stored.leaseOwner !== undefined && (typeof stored.leaseOwner !== 'string' || !stored.leaseOwner)) {
    throw new TypeError('Cassandra callback delivery payload has invalid fields');
  }
  return {
    formatVersion: 1,
    callback: callback as Record<string, unknown>,
    trigger: stored.trigger as CallbackTriggerKind,
    ...(typeof stored.updateId === 'string' ? { updateId: stored.updateId } : {}),
    registrationEventId,
    callbackIndex,
    registrationTime: safeTimestamp(registrationTime, 'registration time'),
    state: stored.state as CallbackDeliveryState,
    attempt,
    ...(lastAttemptCompleteTime === undefined ? {} : {
      lastAttemptCompleteTime: safeTimestamp(lastAttemptCompleteTime, 'last attempt completion time'),
    }),
    ...(stored.lastAttemptFailure === undefined ? {} : {
      lastAttemptFailure: stored.lastAttemptFailure as Record<string, unknown>,
    }),
    ...(nextAttemptScheduleTime === undefined ? {} : {
      nextAttemptScheduleTime: safeTimestamp(nextAttemptScheduleTime, 'next attempt schedule time'),
    }),
    blockedReason: typeof stored.blockedReason === 'string' ? stored.blockedReason : '',
    requestId: stored.requestId,
    ...(triggerEventId === undefined ? {} : { triggerEventId }),
    ...(stored.leaseOwner === undefined ? {} : { leaseOwner: stored.leaseOwner as string }),
    ...(leaseUntil === undefined ? {} : { leaseUntil: safeTimestamp(leaseUntil, 'lease expiration time') }),
    ...(pendingTaskAttempt === undefined ? {} : { pendingTaskAttempt }),
  };
}

function rowFromCassandra(row: Record<string, unknown>, historyShardId: number): CassandraHistoryCallbackRow {
  if (!(row.task_data instanceof Uint8Array) || row.task_encoding !== 'json/plain') {
    throw new TypeError('Cassandra callback delivery row has an invalid payload or encoding');
  }
  const taskId = cassandraInt64(row.task_id, 'callback delivery ID');
  const locator: CassandraHistoryCallbackLocator = {
    historyShardId: safeShardId(historyShardId),
    namespaceId: types.Uuid.fromString(String(row.namespace_id)).toString(),
    workflowId: String(row.workflow_id),
    runId: types.Uuid.fromString(String(row.run_id)).toString(),
    taskId,
  };
  const payload = Uint8Array.from(row.task_data);
  const stored = decodeStored(payload);
  return {
    locator,
    record: recordFromStored(locator, stored),
    ...(stored.pendingTaskAttempt === undefined ? {} : { pendingTaskAttempt: stored.pendingTaskAttempt }),
    payload,
  };
}

export class CassandraHistoryCallbackStore {
  constructor(private readonly connection: CassandraConnection) {}

  create(
    historyShardId: number,
    key: WorkflowKey,
    taskId: bigint,
    input: {
      callback: Record<string, unknown>;
      trigger: CallbackTriggerKind;
      updateId?: string;
      registrationEventId: number;
      callbackIndex: number;
      registrationTime: number;
      requestId?: string;
      state?: CallbackDeliveryState;
      triggerEventId?: number;
      nextAttemptScheduleTime?: number;
    },
  ): CassandraHistoryCallbackRow {
    const locator: CassandraHistoryCallbackLocator = {
      historyShardId: safeShardId(historyShardId),
      namespaceId: types.Uuid.fromString(key.namespaceId).toString(),
      workflowId: key.workflowId,
      runId: types.Uuid.fromString(key.runId).toString(),
      taskId: cassandraInt64(taskId, 'callback delivery ID'),
    };
    if (!input.callback || typeof input.callback !== 'object' || Array.isArray(input.callback) ||
      !triggers.has(input.trigger) || !Number.isSafeInteger(input.registrationEventId) || input.registrationEventId < 1 ||
      !Number.isSafeInteger(input.callbackIndex) || input.callbackIndex < 0 ||
      !Number.isSafeInteger(input.registrationTime) || !Number.isFinite(new Date(input.registrationTime).getTime())) {
      throw new TypeError('Cassandra callback delivery registration is invalid');
    }
    const stored: StoredCallback = {
      formatVersion: 1,
      callback: input.callback,
      trigger: input.trigger,
      ...(input.updateId === undefined ? {} : { updateId: input.updateId }),
      registrationEventId: input.registrationEventId,
      callbackIndex: input.callbackIndex,
      registrationTime: input.registrationTime,
      state: input.state ?? 'standby',
      attempt: 0,
      blockedReason: '',
      requestId: input.requestId ?? randomUUID(),
      ...(input.triggerEventId === undefined ? {} : { triggerEventId: input.triggerEventId }),
      ...(input.nextAttemptScheduleTime === undefined ? {} : {
        nextAttemptScheduleTime: input.nextAttemptScheduleTime,
      }),
    };
    const payload = callbackPayload(stored);
    return { locator, record: recordFromStored(locator, stored), payload };
  }

  insertStatement(row: CassandraHistoryCallbackRow): CassandraStatement {
    return {
      query: `INSERT INTO executions(
          shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [...callbackKey(row.locator), Buffer.from(row.payload), 'json/plain'],
    };
  }

  deleteStatements(row: CassandraHistoryCallbackRow): CassandraStatement[] {
    return [
      {
        query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
          AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = 'json/plain'`,
        parameters: [...callbackKey(row.locator), Buffer.from(row.payload)],
      },
      ...this.dueIndexStatements(row, undefined),
    ];
  }

  updateStatement(row: CassandraHistoryCallbackRow, patch: CassandraHistoryCallbackUpdate): CassandraStatement {
    const previous = decodeStored(row.payload);
    const payload = callbackPayload({ ...previous, ...patch, formatVersion: 1 });
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = 'json/plain'
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = 'json/plain'`,
      parameters: [Buffer.from(payload), ...callbackKey(row.locator), Buffer.from(row.payload)],
    };
  }

  dueIndexStatements(
    previous: CassandraHistoryCallbackRow | undefined,
    next: CassandraHistoryCallbackRow | undefined,
  ): CassandraStatement[] {
    const previousDueAt = previous ? dueTime(previous) : undefined;
    const nextDueAt = next ? dueTime(next) : undefined;
    if (previousDueAt === nextDueAt) return [];
    const statements: CassandraStatement[] = [];
    if (previous && previousDueAt !== undefined) {
      statements.push({
        query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
          AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
        parameters: dueKey(previous, previousDueAt),
      });
    }
    if (next && nextDueAt !== undefined) {
      statements.push({
        query: `INSERT INTO executions(
            shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        parameters: [...dueKey(next, nextDueAt), duePayload(next, nextDueAt), 'json/plain'],
      });
    }
    return statements;
  }

  updatedRow(row: CassandraHistoryCallbackRow, patch: CassandraHistoryCallbackUpdate): CassandraHistoryCallbackRow {
    const payload = callbackPayload({ ...decodeStored(row.payload), ...patch, formatVersion: 1 });
    const stored = decodeStored(payload);
    return {
      locator: row.locator,
      record: recordFromStored(row.locator, stored),
      ...(stored.pendingTaskAttempt === undefined ? {} : { pendingTaskAttempt: stored.pendingTaskAttempt }),
      payload,
    };
  }

  async getById(id: string): Promise<CassandraHistoryCallbackRow | undefined> {
    const locator = parseCassandraHistoryCallbackId(id);
    if (!locator) return undefined;
    const row = await this.get(locator);
    return row?.record.id === id ? row : undefined;
  }

  async get(locator: CassandraHistoryCallbackLocator): Promise<CassandraHistoryCallbackRow | undefined> {
    const result = await this.connection.execute(`SELECT namespace_id, workflow_id, run_id, task_id, task_data, task_encoding
      FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, callbackKey(locator));
    const row = result.rows[0] as unknown as Record<string, unknown> | undefined;
    if (!row) return undefined;
    return rowFromCassandra(row, locator.historyShardId);
  }

  async listForWorkflow(
    historyShardId: number,
    key: WorkflowKey,
    trigger?: CallbackTriggerKind,
  ): Promise<CassandraHistoryCallbackRow[]> {
    const safeShard = safeShardId(historyShardId);
    const rows: CassandraHistoryCallbackRow[] = [];
    for await (const rawRow of this.scanRows<Record<string, unknown>>(`SELECT namespace_id, workflow_id, run_id, task_id, task_data, task_encoding
      FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`, [
      safeShard,
      callbackRowType,
      types.Uuid.fromString(key.namespaceId),
      key.workflowId,
      types.Uuid.fromString(key.runId),
    ])) {
      const row = rowFromCassandra(rawRow, safeShard);
      if (trigger === undefined || row.record.trigger === trigger) rows.push(row);
    }
    return rows.sort((left, right) => left.record.registrationEventId - right.record.registrationEventId ||
      left.record.callbackIndex - right.record.callbackIndex || left.record.registrationTime - right.record.registrationTime);
  }

  async listForShard(historyShardId: number): Promise<CassandraHistoryCallbackRow[]> {
    const safeShard = safeShardId(historyShardId);
    const rows: CassandraHistoryCallbackRow[] = [];
    for await (const row of this.scanRows<Record<string, unknown>>(`SELECT namespace_id, workflow_id, run_id, task_id, task_data, task_encoding
      FROM executions WHERE shard_id = ? AND type = ?`, [safeShard, callbackRowType])) {
      rows.push(rowFromCassandra(row, safeShard));
    }
    return rows;
  }

  async listDue(
    historyShardId: number,
    namespaceId: string,
    now: number,
    limit: number,
  ): Promise<Array<{ locator: CassandraHistoryCallbackLocator; dueAt: number }>> {
    const safeShard = safeShardId(historyShardId);
    const safeNow = safeTimestamp(now, 'delivery poll time');
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 10_000) {
      throw new RangeError('Cassandra callback due page size must be between 1 and 10000');
    }
    const page = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts <= ? LIMIT ?`, [
      safeShard,
      callbackDueRowType,
      types.Uuid.fromString(namespaceId),
      callbackDueWorkflowId,
      callbackDueRunId,
      new Date(safeNow),
      limit,
    ]);
    return page.rows.map(row => {
      if (!(row.task_data instanceof Uint8Array) || row.task_encoding !== 'json/plain') {
        throw new TypeError('Cassandra callback due index row has an invalid payload or encoding');
      }
      let value: unknown;
      try {
        value = JSON.parse(Buffer.from(row.task_data).toString('utf8')) as unknown;
      } catch (error) {
        throw new TypeError('Cassandra callback due index payload is invalid JSON', { cause: error });
      }
      if (!value || typeof value !== 'object' || Array.isArray(value)) {
        throw new TypeError('Cassandra callback due index payload must be an object');
      }
      const parsed = value as Record<string, unknown>;
      if (parsed.formatVersion !== 1 || Number(parsed.historyShardId) !== safeShard ||
        typeof parsed.namespaceId !== 'string' || typeof parsed.workflowId !== 'string' ||
        typeof parsed.runId !== 'string' || !Number.isSafeInteger(Number(parsed.dueAt)) ||
        Number(parsed.dueAt) > safeNow) {
        throw new TypeError('Cassandra callback due index payload has invalid fields');
      }
      return {
        locator: {
          historyShardId: safeShard,
          namespaceId: types.Uuid.fromString(parsed.namespaceId).toString(),
          workflowId: parsed.workflowId,
          runId: types.Uuid.fromString(parsed.runId).toString(),
          taskId: cassandraInt64(parsed.taskId, 'callback due delivery ID'),
        },
        dueAt: Number(parsed.dueAt),
      };
    });
  }

  async list(
    historyShardId: number,
    key: WorkflowKey,
    trigger?: CallbackTriggerKind,
  ): Promise<CallbackDeliveryRecord[]> {
    return (await this.listForWorkflow(historyShardId, key, trigger)).map(row => row.record);
  }

  async update(
    row: CassandraHistoryCallbackRow,
    rangeId: bigint,
    patch: CassandraHistoryCallbackUpdate,
  ): Promise<CassandraHistoryCallbackRow | undefined> {
    const updated = this.updatedRow(row, patch);
    if (!await commitCassandraHistoryShardBatch(
      this.connection,
      row.locator.historyShardId,
      cassandraInt64(rangeId, 'expected shard range ID'),
      [this.updateStatement(row, patch), ...this.dueIndexStatements(row, updated)],
    )) return undefined;
    return updated;
  }

  private async *scanRows<Row>(query: string, parameters: readonly unknown[]): AsyncGenerator<Row> {
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(query, parameters, {
        fetchSize: callbackListReadPageSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) yield row as unknown as Row;
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
  }
}
