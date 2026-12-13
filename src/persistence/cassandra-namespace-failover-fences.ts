import { AsyncLocalStorage } from 'node:async_hooks';
import { types } from 'cassandra-driver';
import { forEachConcurrentCount } from '../async-concurrency.js';
import {
  NamespaceFailoverFenceLostError,
  NamespaceProgressStoppedError,
} from '../domain.js';
import { CassandraRowType } from './cassandra-row-types.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';

const namespaceFenceWorkflowId = '__ts_namespace_failover_fence_v1__';
const namespaceFenceRunId = types.Uuid.fromString('30000000-1000-f000-f000-000000000002');
const namespaceFenceVisibilityTime = new Date(Date.UTC(2000, 0, 1));
const namespaceFenceTaskId = -13n;
const namespaceFenceEncoding = 'namespace-failover-fence-v1';
const maxCachedNamespaceFailoverFences = 50_000;

const GET_FENCE = `SELECT task_data, task_encoding FROM executions
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ?`;
const INSERT_FENCE = `INSERT INTO executions(
    shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`;
const UPDATE_FENCE = `UPDATE executions SET task_data = ?
  WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
    AND run_id = ? AND visibility_ts = ? AND task_id = ? IF task_data = ? AND task_encoding = ?`;
const ASSERT_FENCE = UPDATE_FENCE;

export interface CassandraNamespaceFailoverFenceToken {
  namespaceId: string;
  failoverVersion: bigint;
  activeClusterName: string;
  localClusterName: string;
  allowInactive: boolean;
}

type NamespaceFailoverFenceResolver = (
  namespaceId: string,
) => Promise<CassandraNamespaceFailoverFenceToken | undefined>;

const fenceContext = new AsyncLocalStorage<ReadonlyMap<string, CassandraNamespaceFailoverFenceToken>>();
const stores = new WeakMap<CassandraConnection, CassandraNamespaceFailoverFenceStore>();
const resolvers = new WeakMap<CassandraConnection, NamespaceFailoverFenceResolver>();
const initializedFences = new WeakMap<CassandraConnection, Map<string, bigint>>();

function normalizedNamespaceId(namespaceId: string): string {
  return types.Uuid.fromString(namespaceId).toString();
}

function fenceKey(shardId: number, namespaceId: string): unknown[] {
  if (!Number.isSafeInteger(shardId) || shardId < 1 || shardId > 2_147_483_647) {
    throw new RangeError(`History shard ID ${shardId} must be a positive Cassandra int`);
  }
  return [
    shardId,
    CassandraRowType.namespaceFailoverFence,
    types.Uuid.fromString(namespaceId),
    namespaceFenceWorkflowId,
    namespaceFenceRunId,
    namespaceFenceVisibilityTime,
    namespaceFenceTaskId,
  ];
}

function fenceData(failoverVersion: bigint): Buffer {
  return Buffer.from(cassandraInt64(failoverVersion, 'namespace failover fence version').toString(), 'utf8');
}

function parseFenceVersion(row: Record<string, unknown> | undefined): bigint | undefined {
  if (!row) return undefined;
  if (row.task_encoding !== namespaceFenceEncoding || !(row.task_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra namespace failover fence row has an unsupported encoding');
  }
  const value = Buffer.from(row.task_data).toString('utf8');
  if (!/^(0|[1-9][0-9]*)$/.test(value)) {
    throw new TypeError('Cassandra namespace failover fence row has an invalid version');
  }
  return cassandraInt64(BigInt(value), 'namespace failover fence version');
}

function cacheKey(shardId: number, namespaceId: string): string {
  return `${shardId}\0${normalizedNamespaceId(namespaceId)}`;
}

function cacheFor(connection: CassandraConnection): Map<string, bigint> {
  let cache = initializedFences.get(connection);
  if (!cache) {
    cache = new Map();
    initializedFences.set(connection, cache);
  }
  return cache;
}

function cacheFence(cache: Map<string, bigint>, key: string, version: bigint): void {
  cache.delete(key);
  cache.set(key, version);
  while (cache.size > maxCachedNamespaceFailoverFences) {
    const oldestKey = cache.keys().next().value;
    if (oldestKey === undefined) return;
    cache.delete(oldestKey);
  }
}

function namespaceFenceLost(namespaceId: string, expected: bigint, actual: bigint | undefined): NamespaceFailoverFenceLostError {
  return new NamespaceFailoverFenceLostError(namespaceId, Number(expected), actual === undefined ? undefined : Number(actual));
}

export function registerCassandraNamespaceFailoverFenceStore(
  connection: CassandraConnection,
  store: CassandraNamespaceFailoverFenceStore,
  resolver: NamespaceFailoverFenceResolver,
): void {
  stores.set(connection, store);
  resolvers.set(connection, resolver);
}

export function currentCassandraNamespaceFailoverFences(): ReadonlyMap<string, CassandraNamespaceFailoverFenceToken> {
  return fenceContext.getStore() ?? new Map();
}

export function withCassandraNamespaceFailoverFence<T>(
  token: CassandraNamespaceFailoverFenceToken,
  operation: () => Promise<T>,
): Promise<T> {
  const namespaceId = normalizedNamespaceId(token.namespaceId);
  const parent = currentCassandraNamespaceFailoverFences();
  const next = new Map(parent);
  next.set(namespaceId, { ...token, namespaceId, failoverVersion: cassandraInt64(token.failoverVersion, 'namespace failover version') });
  return fenceContext.run(next, operation);
}

/** Per-shard namespace epochs share the executions partition with workflow mutations. */
export class CassandraNamespaceFailoverFenceStore {
  constructor(private readonly connection: CassandraConnection) {}

  async fenceNamespaceAcrossShards(
    namespaceId: string,
    previousVersion: number | bigint,
    nextVersion: number | bigint,
    historyShardCount: number,
  ): Promise<void> {
    const previous = cassandraInt64(previousVersion, 'previous namespace failover version');
    const next = cassandraInt64(nextVersion, 'next namespace failover version');
    if (next <= previous) throw new RangeError('Namespace failover fencing must advance the failover version');
    if (!Number.isSafeInteger(historyShardCount) || historyShardCount < 1) {
      throw new RangeError('History shard count must be a positive safe integer');
    }
    await forEachConcurrentCount(historyShardCount, 16,
      index => this.advanceFence(index + 1, namespaceId, previous, next));
  }

  async ensureFence(shardId: number, namespaceId: string, failoverVersion: number | bigint): Promise<void> {
    const expected = cassandraInt64(failoverVersion, 'namespace failover version');
    const id = normalizedNamespaceId(namespaceId);
    const key = cacheKey(shardId, id);
    const cache = cacheFor(this.connection);
    if (cache.get(key) === expected) {
      cache.delete(key);
      cache.set(key, expected);
      return;
    }

    let current = await this.readFence(shardId, id);
    if (current === undefined) {
      const inserted = await this.connection.execute(INSERT_FENCE, [
        ...fenceKey(shardId, id), fenceData(expected), namespaceFenceEncoding,
      ], this.connection.conditionalOptions());
      if (inserted.wasApplied()) {
        cacheFence(cache, key, expected);
        return;
      }
      current = await this.readFence(shardId, id);
    }
    if (current !== expected) {
      cache.delete(key);
      throw namespaceFenceLost(id, expected, current);
    }
    cacheFence(cache, key, expected);
  }

  async readFence(shardId: number, namespaceId: string): Promise<bigint | undefined> {
    const result = await this.connection.execute(GET_FENCE, fenceKey(shardId, namespaceId));
    return parseFenceVersion(result.rows[0] as Record<string, unknown> | undefined);
  }

  guardStatement(shardId: number, namespaceId: string, failoverVersion: number | bigint): {
    query: string;
    parameters: unknown[];
  } {
    const data = fenceData(cassandraInt64(failoverVersion, 'namespace failover version'));
    return {
      query: ASSERT_FENCE,
      parameters: [data, ...fenceKey(shardId, namespaceId), data, namespaceFenceEncoding],
    };
  }

  private async advanceFence(
    shardId: number,
    namespaceId: string,
    previousVersion: bigint,
    nextVersion: bigint,
  ): Promise<void> {
    const id = normalizedNamespaceId(namespaceId);
    const key = cacheKey(shardId, id);
    const cache = cacheFor(this.connection);
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.readFence(shardId, id);
      if (current === nextVersion) {
        cacheFence(cache, key, nextVersion);
        return;
      }
      if (current === undefined) {
        const inserted = await this.connection.execute(INSERT_FENCE, [
          ...fenceKey(shardId, id), fenceData(nextVersion), namespaceFenceEncoding,
        ], this.connection.conditionalOptions());
        if (inserted.wasApplied()) {
          cacheFence(cache, key, nextVersion);
          return;
        }
        continue;
      }
      if (current !== previousVersion) throw namespaceFenceLost(id, previousVersion, current);
      const from = fenceData(previousVersion);
      const updated = await this.connection.execute(UPDATE_FENCE, [
        fenceData(nextVersion), ...fenceKey(shardId, id), from, namespaceFenceEncoding,
      ], this.connection.conditionalOptions());
      if (updated.wasApplied()) {
        cacheFence(cache, key, nextVersion);
        return;
      }
    }
    const actual = await this.readFence(shardId, id);
    if (actual !== nextVersion) throw namespaceFenceLost(id, nextVersion, actual);
    cacheFence(cache, key, nextVersion);
  }
}

/** Resolve every namespace touched by a shard batch so mixed-namespace batches get all guards. */
export async function cassandraNamespaceFailoverGuardsForBatch(
  connection: CassandraConnection,
  shardId: number,
  statements: readonly { query: string; parameters?: readonly unknown[] }[],
): Promise<{
  guards: Array<{ query: string; parameters: unknown[] }>;
  tokens: ReadonlyMap<string, CassandraNamespaceFailoverFenceToken>;
}> {
  const store = stores.get(connection);
  if (!store) throw new Error('Cassandra namespace failover fence store is not registered');
  const tokens = new Map(currentCassandraNamespaceFailoverFences());
  for (const statement of statements) {
    const namespaceId = namespaceIdFromExecutionMutation(statement);
    if (!namespaceId || tokens.has(namespaceId)) continue;
    const token = await resolvers.get(connection)?.(namespaceId);
    if (token) tokens.set(namespaceId, token);
  }

  const guards: Array<{ query: string; parameters: unknown[] }> = [];
  for (const [namespaceId, token] of tokens) {
    if (!token.allowInactive && token.activeClusterName !== token.localClusterName) {
      throw new NamespaceProgressStoppedError(namespaceId, 1, token.activeClusterName, token.localClusterName);
    }
    await store.ensureFence(shardId, namespaceId, token.failoverVersion);
    guards.push(store.guardStatement(shardId, namespaceId, token.failoverVersion));
  }
  return { guards, tokens };
}

export async function assertCassandraNamespaceFailoverFencesStillMatch(
  connection: CassandraConnection,
  shardId: number,
  tokens: ReadonlyMap<string, CassandraNamespaceFailoverFenceToken>,
): Promise<void> {
  const store = stores.get(connection);
  if (!store) throw new Error('Cassandra namespace failover fence store is not registered');
  for (const [namespaceId, token] of tokens) {
    const current = await store.readFence(shardId, namespaceId);
    if (current !== token.failoverVersion) throw namespaceFenceLost(namespaceId, token.failoverVersion, current);
  }
}

function namespaceIdFromExecutionMutation(statement: {
  query: string;
  parameters?: readonly unknown[];
}): string | undefined {
  const query = statement.query;
  if (!/^(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+executions\b/i.test(query.trim())) {
    throw new TypeError('A Cassandra History shard batch can only contain executions table statements');
  }
  const parameters = statement.parameters ?? [];
  const insert = /INSERT\s+INTO\s+executions\s*\(([^)]*)\)\s*VALUES\s*\(([^)]*)\)/i.exec(query);
  let parameterIndex: number;
  if (insert) {
    const columns = insert[1]!.split(',').map(column => column.trim().toLowerCase());
    parameterIndex = columns.indexOf('namespace_id');
  } else {
    const whereIndex = query.search(/\bWHERE\b/i);
    if (whereIndex < 0) throw new TypeError('A Cassandra executions mutation is missing its WHERE clause');
    const beforeWhere = query.slice(0, whereIndex);
    const whereClause = query.slice(whereIndex);
    const namespaceMatch = /\bnamespace_id\s*=\s*\?/i.exec(whereClause);
    if (!namespaceMatch) throw new TypeError('A Cassandra executions mutation is missing its namespace key');
    parameterIndex = (beforeWhere.match(/\?/g)?.length ?? 0) +
      (whereClause.slice(0, namespaceMatch.index).match(/\?/g)?.length ?? 0);
  }
  if (parameterIndex < 0) throw new TypeError('A Cassandra executions mutation is missing its namespace key');
  const value = parameters[parameterIndex];
  if (value === undefined || value === null) throw new TypeError('A Cassandra executions mutation has an invalid namespace key');
  try {
    return normalizedNamespaceId(typeof value === 'string' ? value : String(value));
  } catch (error) {
    throw new TypeError('A Cassandra executions mutation has an invalid namespace UUID', { cause: error });
  }
}
