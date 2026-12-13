/**
 * Opens the Matching task store on every backend behind the `AsyncMatchingTaskStore` interface the
 * Matching service calls: SQLite (in memory) and the Cassandra fake always, PostgreSQL and MySQL on a
 * fresh database when TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL are set. Contract suites
 * loop over `matchingStoreBackends` and pass `matchingStoreTestOptions(backend)` so unset backends skip.
 *
 * Every store is closed (and its database dropped, in that order) when the test that opened it ends.
 *
 * The Cassandra store's constructor is private and `connect()` dials a cluster, so the helper swaps
 * `CassandraConnection.connect` for the duration of the call and hands the store a per-store view of
 * a shared `FakeCassandraConnection`. Closing a store closes only its view, so several "hosts" (or a
 * restarted host) can share one fake.
 *
 * `AggregatingFakeCassandra` extends the fake with the aggregate SELECTs the Matching store sends
 * (`MIN(col)`, `MAX(col)` and `GROUP BY` with `COUNT(*)`), which the fake itself rejects. The
 * statement is rewritten to a plain `SELECT *` with the same WHERE clause, so the fake still enforces
 * key restrictions, and the aggregate is computed over every page.
 */
import type { TestContext } from 'node:test';
import type { MatchingTaskSnapshot } from '../../src/domain.js';
import {
  CassandraMatchingTaskStore,
  type CassandraMatchingHostOptions,
} from '../../src/matching/cassandra-matching-task-store.js';
import { asyncifyMatchingTaskStore, type AsyncMatchingTaskStore } from '../../src/matching/matching-task-store.js';
import { matchingTaskPartitionIndex } from '../../src/matching/task-queue-partitions.js';
import { connectMySqlMatchingTaskStore } from '../../src/matching/mysql-matching-task-store.js';
import { PostgresMatchingTaskStore } from '../../src/matching/postgres-matching-task-store.js';
import { SQLiteMatchingTaskStore } from '../../src/matching/sqlite-matching-task-store.js';
import { CassandraConnection, type CassandraStatement } from '../../src/persistence/cassandra.js';
import { createFreshDatabase, sqlTestOptions, type FreshDatabase } from '../sql-test-databases.js';
import { FakeCassandraConnection, type FakeCassandraOptions, type FakeResultSet } from './cassandra-fake.js';

export type MatchingStoreBackend = 'sqlite' | 'postgres' | 'mysql' | 'cassandra';

export const matchingStoreBackends: readonly MatchingStoreBackend[] = ['sqlite', 'postgres', 'mysql', 'cassandra'];

export const MATCHING_STORE_TEST_SHARD_COUNT = 16;
export const MATCHING_STORE_TEST_HOST_NAME = 'matching-contract-host';
export const MATCHING_STORE_TEST_ADDRESS = '127.0.0.1:17235';

/** `test(name, matchingStoreTestOptions(backend), …)`: SQLite and Cassandra always run, SQL backends skip when unset. */
export function matchingStoreTestOptions(backend: MatchingStoreBackend, timeout = 600_000): { skip: string | false; timeout: number } {
  return backend === 'postgres' || backend === 'mysql' ? sqlTestOptions(backend, timeout) : { skip: false, timeout };
}

let temporalTaskSequence = 1_000;

/** A task ID with `prefix` whose hash partition is `partitionId`, so ordering tests stay inside one partition. */
export function matchingTaskIdInPartition(prefix: string, partitionId: number): string {
  for (let index = 0; ; index += 1) {
    const id = `${prefix}-${index}`;
    if (matchingTaskPartitionIndex(id) === partitionId) return id;
  }
}

/** A queued activity task snapshot (revision 1, available ten seconds ago) with a fresh Temporal task ID. */
export function matchingTaskSnapshot(
  namespaceId: string,
  taskQueue: string,
  overrides: Partial<MatchingTaskSnapshot> & { id: string },
): MatchingTaskSnapshot {
  const now = Date.now();
  return {
    temporalTaskId: String(temporalTaskSequence++),
    namespaceId,
    pollNamespaceId: namespaceId,
    workflowId: `wf-${overrides.id}`,
    runId: `run-${overrides.id}`,
    kind: 'activity',
    taskQueue,
    scheduledEventId: 5,
    availableAt: now - 10_000,
    attempt: 1,
    createdAt: now - 10_000,
    priorityKey: 3,
    fairnessKey: '',
    fairnessWeight: 1,
    state: 'queued',
    revision: 1,
    ...overrides,
  };
}

type AggregateSelector =
  | { kind: 'column'; column: string; alias: string }
  | { kind: 'count'; alias: string }
  | { kind: 'min' | 'max'; column: string; alias: string };

interface AggregateSelect {
  rewritten: string;
  selectors: AggregateSelector[];
  groupBy: string[];
}

function parseAggregateSelect(query: string): AggregateSelect | undefined {
  const match = /^\s*SELECT\s+([\s\S]+?)\s+FROM\s+([\s\S]+?)(?:\s+GROUP\s+BY\s+([\w\s,]+?))?\s*;?\s*$/i.exec(query);
  if (!match) return undefined;
  const [, selectList, fromClause, groupByList] = match;
  if (!groupByList && !/\b(?:MIN|MAX)\s*\(/i.test(selectList!)) return undefined;
  const selectors = selectList!.split(',').map((raw): AggregateSelector => {
    const item = raw.trim();
    const aggregate = /^(COUNT|MIN|MAX)\s*\(\s*(\*|\w+)\s*\)(?:\s+AS\s+(\w+))?$/i.exec(item);
    if (aggregate) {
      const kind = aggregate[1]!.toLowerCase() as 'count' | 'min' | 'max';
      const alias = aggregate[3] ?? (kind === 'count' ? 'count' : `system.${kind}(${aggregate[2]})`);
      return kind === 'count' ? { kind, alias } : { kind, column: aggregate[2]!, alias };
    }
    const column = /^(\w+)(?:\s+AS\s+(\w+))?$/i.exec(item);
    if (!column) throw new Error(`AggregatingFakeCassandra cannot parse selector ${item}`);
    return { kind: 'column', column: column[1]!, alias: column[2] ?? column[1]! };
  });
  return {
    rewritten: `SELECT * FROM ${fromClause}`,
    selectors,
    groupBy: groupByList ? groupByList.split(',').map(column => column.trim()) : [],
  };
}

function compareCells(left: unknown, right: unknown): number {
  const normalize = (value: unknown): unknown => value instanceof Date ? value.getTime() : value;
  const a = normalize(left) as number | bigint | string;
  const b = normalize(right) as number | bigint | string;
  return a < b ? -1 : a > b ? 1 : 0;
}

function fakeResultSet(rows: Array<Record<string, unknown>>): FakeResultSet {
  return {
    rows,
    rowLength: rows.length,
    pageState: null,
    wasApplied: () => true,
    first: () => rows[0] ?? null,
  };
}

/** The Cassandra fake plus the aggregate SELECTs (`MIN`, `MAX`, `GROUP BY … COUNT(*)`) Matching sends. */
export class AggregatingFakeCassandra extends FakeCassandraConnection {
  /** Aggregate statements answered by this extension, as sent by the store. */
  readonly aggregateQueries: string[] = [];

  override async execute(
    query: string,
    parameters: readonly unknown[] = [],
    options: Record<string, unknown> = {},
  ): Promise<FakeResultSet> {
    const aggregate = parseAggregateSelect(query);
    if (!aggregate) return super.execute(query, parameters, options);
    this.aggregateQueries.push(query);
    const rows: Array<Record<string, unknown>> = [];
    let pageState: string | undefined;
    do {
      const page = await super.execute(aggregate.rewritten, parameters, {
        ...options,
        fetchSize: 5_000,
        ...(pageState ? { pageState } : {}),
      });
      rows.push(...page.rows);
      pageState = page.pageState ?? undefined;
    } while (pageState);
    const groups = new Map<string, Array<Record<string, unknown>>>();
    for (const row of rows) {
      const key = JSON.stringify(aggregate.groupBy.map(column => String(row[column])));
      groups.set(key, [...groups.get(key) ?? [], row]);
    }
    if (aggregate.groupBy.length === 0 && groups.size === 0) groups.set('[]', []);
    const result = [...groups.values()].map(group => {
      const output: Record<string, unknown> = {};
      for (const selector of aggregate.selectors) {
        if (selector.kind === 'count') output[selector.alias] = BigInt(group.length);
        else if (selector.kind === 'column') output[selector.alias] = group[0]?.[selector.column] ?? null;
        else {
          const values = group.map(row => row[selector.column]).filter(value => value !== null && value !== undefined);
          output[selector.alias] = values.length === 0 ? null : values.reduce((best, value) => {
            const delta = compareCells(value, best);
            return selector.kind === 'min' ? (delta < 0 ? value : best) : (delta > 0 ? value : best);
          });
        }
      }
      return output;
    });
    return fakeResultSet(result);
  }
}

export async function createAggregatingFakeCassandra(options: FakeCassandraOptions = {}): Promise<AggregatingFakeCassandra> {
  return new AggregatingFakeCassandra(options).initializeSchemas();
}

/** A per-store view of a shared fake: closing it rejects later calls through it but leaves the fake open. */
export function fakeConnectionView(fake: FakeCassandraConnection): CassandraConnection {
  let closed = false;
  const guard = (): void => {
    if (closed) throw new Error('Cassandra connection is closed');
  };
  const view = {
    keyspace: fake.keyspace,
    execute: (query: string, parameters?: readonly unknown[], options?: Record<string, unknown>) => {
      guard();
      return fake.execute(query, parameters, options);
    },
    batch: (statements: readonly CassandraStatement[], options?: Record<string, unknown>) => {
      guard();
      return fake.batch(statements, options);
    },
    conditionalOptions: (options?: Record<string, unknown>) => fake.conditionalOptions(options),
    close: async () => { closed = true; },
  };
  return view as unknown as CassandraConnection;
}

export interface CassandraMatchingStoreOptions extends CassandraMatchingHostOptions {
  /** Share a fake between stores (several hosts, or a restarted host); a new fake is created otherwise. */
  fake?: AggregatingFakeCassandra;
  /** Open with `connectReader` (no host lease) instead of `connect`. */
  reader?: boolean;
  historyShardCount?: number;
}

export interface OpenedCassandraMatchingStore {
  store: CassandraMatchingTaskStore;
  fake: AggregatingFakeCassandra;
}

/** Opens a `CassandraMatchingTaskStore` on the (aggregating) Cassandra fake; it is closed when `context` ends. */
export async function openCassandraMatchingStore(
  context: Pick<TestContext, 'after'>,
  options: CassandraMatchingStoreOptions = {},
): Promise<OpenedCassandraMatchingStore> {
  const { fake: sharedFake, reader, historyShardCount, ...hostOptions } = options;
  const fake = sharedFake ?? await createAggregatingFakeCassandra();
  const connect = CassandraConnection.connect;
  const stub = (async () => fakeConnectionView(fake)) as typeof CassandraConnection.connect;
  CassandraConnection.connect = stub;
  let store: CassandraMatchingTaskStore;
  try {
    const shardCount = historyShardCount ?? MATCHING_STORE_TEST_SHARD_COUNT;
    store = reader
      ? await CassandraMatchingTaskStore.connectReader(undefined, shardCount)
      : await CassandraMatchingTaskStore.connect(undefined, shardCount, {
        hostName: MATCHING_STORE_TEST_HOST_NAME,
        address: MATCHING_STORE_TEST_ADDRESS,
        leaseMs: 15_000,
        ...hostOptions,
      });
  } finally {
    CassandraConnection.connect = connect;
  }
  context.after(() => store.close());
  return { store, fake };
}

export interface OpenedMatchingStore {
  backend: MatchingStoreBackend;
  store: AsyncMatchingTaskStore;
  /** The Cassandra fake behind a Cassandra store, for failure injection and `dump`. */
  fake: AggregatingFakeCassandra | undefined;
  /** The fresh database behind a PostgreSQL / MySQL store. */
  database: FreshDatabase | undefined;
  hostName: string;
  address: string;
}

/** Opens a Matching task store for `backend`; it is closed (then its database dropped) when `context` ends. */
export async function openMatchingStore(
  context: Pick<TestContext, 'after'>,
  backend: MatchingStoreBackend,
  hostOptions: { hostId?: string; hostName?: string; address?: string } = {},
): Promise<OpenedMatchingStore> {
  const hostName = hostOptions.hostName ?? MATCHING_STORE_TEST_HOST_NAME;
  const address = hostOptions.address ?? MATCHING_STORE_TEST_ADDRESS;
  if (backend === 'sqlite') {
    const sqlite = new SQLiteMatchingTaskStore(':memory:', MATCHING_STORE_TEST_SHARD_COUNT, { hostName, address });
    context.after(() => sqlite.close());
    return { backend, store: asyncifyMatchingTaskStore(sqlite), fake: undefined, database: undefined, hostName, address };
  }
  if (backend === 'cassandra') {
    const { store, fake } = await openCassandraMatchingStore(context, { ...hostOptions, hostName, address });
    return { backend, store, fake, database: undefined, hostName, address };
  }
  const database = await createFreshDatabase(backend);
  const options = { ...hostOptions, hostName, address, leaseMs: 15_000 };
  let store: AsyncMatchingTaskStore;
  try {
    store = backend === 'mysql'
      ? await connectMySqlMatchingTaskStore(database.url, MATCHING_STORE_TEST_SHARD_COUNT, options)
      : await PostgresMatchingTaskStore.connect(database.url, MATCHING_STORE_TEST_SHARD_COUNT, options);
  } catch (error) {
    await database.drop();
    throw error;
  }
  context.after(async () => {
    try {
      await store.close();
    } finally {
      await database.drop();
    }
  });
  return { backend, store, fake: undefined, database, hostName, address };
}
