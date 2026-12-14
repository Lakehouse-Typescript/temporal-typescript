import { randomBytes } from 'node:crypto';
import { types } from 'cassandra-driver';
import type { TaskKind, WorkflowKey } from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { isCassandraHistoryTaskKind } from './cassandra-history-task-codec.js';
import { cassandraHistoryTaskLeaseGuardStatement, type CassandraHistoryTask } from './cassandra-history-tasks.js';
import { CassandraRowType } from './cassandra-row-types.js';

const taskLeaseRowType = CassandraRowType.historyTaskLease;
const defaultVisibilityTime = new Date(Date.UTC(2000, 0, 1));
export const CASSANDRA_HISTORY_TASK_TOKEN_PREFIX = 'cassandra-history-task:';

export interface CassandraHistoryTaskLease extends WorkflowKey {
  historyShardId: number;
  taskId: bigint;
  storageKind: CassandraHistoryTask['kind'];
  storageRowType: number;
  storageVisibilityTimeMs: number;
  kind: TaskKind;
  taskToken: string;
  leaseOwner: string;
  leaseUntil: number;
  attempt: number;
  payload: Uint8Array;
}

export interface CassandraHistoryTaskLeaseLocator extends WorkflowKey {
  historyShardId: number;
  taskId: bigint;
}

interface StoredLease {
  taskId: string;
  storageKind: CassandraHistoryTask['kind'];
  storageRowType: number;
  storageVisibilityTimeMs: number;
  kind: TaskKind;
  taskToken: string;
  leaseOwner: string;
  leaseUntil: number;
  attempt: number;
}

function safeShardId(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new RangeError('Cassandra History task lease shard ID must be a positive Cassandra int');
  }
  return value;
}

function leaseRowKey(locator: CassandraHistoryTaskLeaseLocator): unknown[] {
  return [
    safeShardId(locator.historyShardId),
    taskLeaseRowType,
    types.Uuid.fromString(locator.namespaceId),
    locator.workflowId,
    types.Uuid.fromString(locator.runId),
    defaultVisibilityTime,
    cassandraInt64(locator.taskId, 'History task lease task ID'),
  ];
}

function locatorForTask(task: CassandraHistoryTask): CassandraHistoryTaskLeaseLocator {
  const lookup = task.lookup;
  if (!lookup?.namespaceId || !lookup.workflowId || !lookup.runId) {
    throw new TypeError('Cassandra History task lease requires task identity metadata');
  }
  return {
    historyShardId: safeShardId(task.shardId),
    namespaceId: types.Uuid.fromString(lookup.namespaceId).toString(),
    workflowId: lookup.workflowId,
    runId: types.Uuid.fromString(lookup.runId).toString(),
    taskId: cassandraInt64(task.taskId, 'History task lease task ID'),
  };
}

function decodeStoredLease(
  data: Uint8Array,
  taskEncoding: unknown,
  locator: CassandraHistoryTaskLeaseLocator,
): StoredLease {
  if (taskEncoding !== 'json/plain') throw new TypeError('Cassandra History task lease uses an unsupported encoding');
  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(data).toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra History task lease payload is invalid JSON', { cause: error });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra History task lease payload is invalid');
  }
  const payload = value as Record<string, unknown>;
  const taskId = cassandraInt64(payload.taskId, 'History task lease task ID');
  const storageKind = payload.storageKind;
  const storageRowType = Number(payload.storageRowType);
  const storageVisibilityTimeMs = Number(payload.storageVisibilityTimeMs);
  const kind = payload.kind;
  const leaseUntil = Number(payload.leaseUntil);
  const attempt = Number(payload.attempt);
  if (payload.formatVersion !== 1 || taskId !== locator.taskId ||
    !['transfer', 'timer', 'replication', 'visibility', 'history'].includes(String(storageKind)) ||
    !Number.isSafeInteger(storageRowType) || storageRowType < 1 ||
    !Number.isSafeInteger(storageVisibilityTimeMs) || !Number.isFinite(new Date(storageVisibilityTimeMs).getTime()) ||
    !isCassandraHistoryTaskKind(kind) ||
    typeof payload.taskToken !== 'string' || !payload.taskToken.startsWith(CASSANDRA_HISTORY_TASK_TOKEN_PREFIX) ||
    typeof payload.leaseOwner !== 'string' || !payload.leaseOwner ||
    !Number.isSafeInteger(leaseUntil) || leaseUntil < 0 ||
    !Number.isSafeInteger(attempt) || attempt < 1) {
    throw new TypeError('Cassandra History task lease payload has invalid fields');
  }
  return {
    taskId: taskId.toString(),
    storageKind: storageKind as CassandraHistoryTask['kind'],
    storageRowType,
    storageVisibilityTimeMs,
    kind,
    taskToken: payload.taskToken,
    leaseOwner: payload.leaseOwner,
    leaseUntil,
    attempt,
  };
}

function storedLeasePayload(lease: StoredLease): Uint8Array {
  return Buffer.from(JSON.stringify({ formatVersion: 1, ...lease }), 'utf8');
}

function leaseToken(locator: CassandraHistoryTaskLeaseLocator): string {
  const payload = {
    historyShardId: locator.historyShardId,
    namespaceId: locator.namespaceId,
    workflowId: locator.workflowId,
    runId: locator.runId,
    taskId: locator.taskId.toString(),
    nonce: randomBytes(32).toString('base64url'),
  };
  return `${CASSANDRA_HISTORY_TASK_TOKEN_PREFIX}${Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url')}`;
}

export function parseCassandraHistoryTaskLeaseToken(token: string): CassandraHistoryTaskLeaseLocator | undefined {
  if (!token.startsWith(CASSANDRA_HISTORY_TASK_TOKEN_PREFIX)) return undefined;
  const encoded = token.slice(CASSANDRA_HISTORY_TASK_TOKEN_PREFIX.length);
  let payload: unknown;
  try {
    const bytes = Buffer.from(encoded, 'base64url');
    if (!encoded || bytes.toString('base64url') !== encoded) return undefined;
    payload = JSON.parse(bytes.toString('utf8')) as unknown;
  } catch {
    return undefined;
  }
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return undefined;
  const value = payload as Record<string, unknown>;
  if (!Number.isSafeInteger(value.historyShardId) || Number(value.historyShardId) < 1 ||
    typeof value.namespaceId !== 'string' || typeof value.workflowId !== 'string' || !value.workflowId ||
    typeof value.runId !== 'string' || typeof value.nonce !== 'string' || !value.nonce) return undefined;
  try {
    return {
      historyShardId: safeShardId(Number(value.historyShardId)),
      namespaceId: types.Uuid.fromString(value.namespaceId).toString(),
      workflowId: value.workflowId,
      runId: types.Uuid.fromString(value.runId).toString(),
      taskId: cassandraInt64(value.taskId, 'History task lease task ID'),
    };
  } catch {
    return undefined;
  }
}

export class CassandraHistoryTaskLeaseStore {
  constructor(private readonly connection: CassandraConnection) {}

  async lease(
    task: CassandraHistoryTask,
    owner: string,
    leaseMs: number,
    now: number,
    rangeId: bigint,
  ): Promise<CassandraHistoryTaskLease | undefined> {
    if (!owner || !Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(now + leaseMs)) {
      throw new TypeError('Cassandra History task lease request is invalid');
    }
    const lookup = task.lookup;
    if (!lookup?.taskKind || !isCassandraHistoryTaskKind(lookup.taskKind) ||
      !Number.isSafeInteger(lookup.scheduledEventId) || lookup.scheduledEventId! < 0) {
      throw new TypeError('Cassandra History task lease requires a supported task kind and scheduled event ID');
    }
    const locator = locatorForTask(task);
    const key = leaseRowKey(locator);
    for (let retries = 0; retries < 4; retries += 1) {
      const previous = await this.read(locator);
      const leaseNow = Math.max(now, Date.now());
      if (previous && previous.leaseUntil > leaseNow) return undefined;
      if (!Number.isSafeInteger(leaseNow + leaseMs)) {
        throw new RangeError('Cassandra History task lease expiration is outside the safe integer range');
      }
      const attempt = Math.max(previous?.attempt ?? 0, lookup.attempt ?? 0) + 1;
      if (!Number.isSafeInteger(attempt) || attempt > 2_147_483_647) {
        throw new RangeError('Cassandra History task lease attempt exceeds the safe integer range');
      }
      const next: StoredLease = {
        taskId: locator.taskId.toString(),
        storageKind: task.kind,
        storageRowType: task.rowType,
        storageVisibilityTimeMs: task.visibilityTimeMs,
        kind: lookup.taskKind,
        taskToken: leaseToken(locator),
        leaseOwner: owner,
        leaseUntil: leaseNow + leaseMs,
        attempt,
      };
      const payload = storedLeasePayload(next);
      const statement: CassandraStatement = previous ? {
        query: `UPDATE executions SET task_data = ?, task_encoding = 'json/plain'
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = 'json/plain'`,
        parameters: [payload, ...key, previous.payload],
      } : {
        query: `INSERT INTO executions(
            shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
        parameters: [...key, payload, 'json/plain'],
      };
      if (!await commitCassandraHistoryShardBatch(this.connection, locator.historyShardId, rangeId, [
        cassandraHistoryTaskLeaseGuardStatement(task),
        statement,
      ])) continue;
      return {
        ...locator,
        storageKind: next.storageKind,
        storageRowType: next.storageRowType,
        storageVisibilityTimeMs: next.storageVisibilityTimeMs,
        kind: next.kind,
        taskToken: next.taskToken,
        leaseOwner: next.leaseOwner,
        leaseUntil: next.leaseUntil,
        attempt: next.attempt,
        payload,
      };
    }
    return undefined;
  }

  async renew(
    lease: CassandraHistoryTaskLease,
    leaseMs: number,
    now: number,
    rangeId: bigint,
  ): Promise<CassandraHistoryTaskLease | undefined> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(now + leaseMs)) {
      throw new TypeError('Cassandra History task lease renewal request is invalid');
    }
    for (let retries = 0; retries < 4; retries += 1) {
      const current = await this.getByLocator(lease);
      const renewalNow = Math.max(now, Date.now());
      if (!current || current.taskToken !== lease.taskToken || current.leaseOwner !== lease.leaseOwner ||
        current.leaseUntil <= renewalNow) return undefined;
      if (!Number.isSafeInteger(renewalNow + leaseMs)) {
        throw new RangeError('Cassandra History task lease renewal expiration is outside the safe integer range');
      }
      const leaseUntil = renewalNow + leaseMs;
      if (leaseUntil <= current.leaseUntil) return current;
      const next: StoredLease = {
        taskId: current.taskId.toString(),
        storageKind: current.storageKind,
        storageRowType: current.storageRowType,
        storageVisibilityTimeMs: current.storageVisibilityTimeMs,
        kind: current.kind,
        taskToken: current.taskToken,
        leaseOwner: current.leaseOwner,
        leaseUntil,
        attempt: current.attempt,
      };
      const payload = storedLeasePayload(next);
      const applied = await commitCassandraHistoryShardBatch(this.connection, current.historyShardId, rangeId, [{
        query: `UPDATE executions SET task_data = ?, task_encoding = 'json/plain'
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = 'json/plain'`,
        parameters: [payload, ...leaseRowKey(current), current.payload],
      }]);
      if (applied) return { ...current, leaseUntil, payload };
    }
    return undefined;
  }

  /** Reads the current row even when its lease has expired, for recovery and completion checks. */
  async getByLocator(locator: CassandraHistoryTaskLeaseLocator): Promise<CassandraHistoryTaskLease | undefined> {
    return this.read(locator);
  }

  async getByToken(token: string, now = Date.now()): Promise<CassandraHistoryTaskLease | undefined> {
    const locator = parseCassandraHistoryTaskLeaseToken(token);
    if (!locator) return undefined;
    const lease = await this.getByLocator(locator);
    const lookupNow = Math.max(now, Date.now());
    return lease?.taskToken === token && lease.leaseUntil > lookupNow ? lease : undefined;
  }

  async getByTask(task: CassandraHistoryTask, now = Date.now()): Promise<CassandraHistoryTaskLease | undefined> {
    const lease = await this.getByLocator(locatorForTask(task));
    const lookupNow = Math.max(now, Date.now());
    return lease && lease.leaseUntil > lookupNow ? lease : undefined;
  }

  deleteStatement(lease: CassandraHistoryTaskLease): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = 'json/plain'`,
      parameters: [...leaseRowKey(lease), lease.payload],
    };
  }

  deleteStatementForTask(task: CassandraHistoryTask): CassandraStatement | undefined {
    if (!task.lookup) return undefined;
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: leaseRowKey(locatorForTask(task)),
    };
  }

  private async read(locator: CassandraHistoryTaskLeaseLocator): Promise<CassandraHistoryTaskLease | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`, leaseRowKey(locator));
    const row = result.rows[0] as { task_data?: unknown; task_encoding?: unknown } | undefined;
    if (!row) return undefined;
    if (!(row.task_data instanceof Uint8Array)) {
      throw new TypeError('Cassandra History task lease row has no payload');
    }
    const stored = decodeStoredLease(row.task_data, row.task_encoding, locator);
    return {
      ...locator,
      storageKind: stored.storageKind,
      storageRowType: stored.storageRowType,
      storageVisibilityTimeMs: stored.storageVisibilityTimeMs,
      kind: stored.kind,
      taskToken: stored.taskToken,
      leaseOwner: stored.leaseOwner,
      leaseUntil: stored.leaseUntil,
      attempt: stored.attempt,
      payload: Buffer.from(row.task_data),
    };
  }
}
