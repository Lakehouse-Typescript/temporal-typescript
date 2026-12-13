/**
 * Opens the History (event) store on each relational backend behind the `NativeAsyncEventStore`
 * interface the services call: SQLite (in memory) always, PostgreSQL and MySQL on a fresh database
 * when TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL are set. Contract suites loop over
 * `historyStoreBackends` and pass `historyStoreTestOptions(backend)` so unset backends skip.
 *
 * The store is closed and its database dropped (in that order) when the test that opened it ends.
 */
import type { TestContext } from 'node:test';
import { connectMySqlHistoryExecutionStore } from '../../src/persistence/mysql-history-execution-store.js';
import {
  PostgresHistoryExecutionStore,
  type PostgresHistoryExecutionStoreOptions,
} from '../../src/persistence/postgres-history-execution-store.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../../src/persistence/sqlite-store.js';
import type { NativeAsyncEventStore } from '../../src/persistence/store.js';
import { createFreshDatabase, sqlTestOptions, type FreshDatabase } from '../sql-test-databases.js';

export type HistoryStoreBackend = 'sqlite' | 'postgres' | 'mysql';

export const historyStoreBackends: readonly HistoryStoreBackend[] = ['sqlite', 'postgres', 'mysql'];

export const HISTORY_STORE_TEST_CLUSTER = 'contract-test-cluster';
export const HISTORY_STORE_TEST_SHARD_COUNT = 16;

/** `test(name, historyStoreTestOptions(backend), …)`: SQLite always runs, SQL backends skip when unset. */
export function historyStoreTestOptions(backend: HistoryStoreBackend, timeout = 600_000): { skip: string | false; timeout: number } {
  return backend === 'sqlite' ? { skip: false, timeout } : sqlTestOptions(backend, timeout);
}

export interface OpenedHistoryStore {
  backend: HistoryStoreBackend;
  store: NativeAsyncEventStore;
  /** The fresh database behind a PostgreSQL / MySQL store; undefined for SQLite. */
  database: FreshDatabase | undefined;
}

export type HistoryStoreTestOptions = Omit<PostgresHistoryExecutionStoreOptions, 'ownsPool' | 'historyNotificationPool'>;

/**
 * Opens a History store for `backend`. The store is closed, and then its database dropped, when
 * `context` finishes.
 */
export async function openHistoryStore(
  context: Pick<TestContext, 'after'>,
  backend: HistoryStoreBackend,
  options: HistoryStoreTestOptions = {},
): Promise<OpenedHistoryStore> {
  const shardCount = options.historyShardCount ?? HISTORY_STORE_TEST_SHARD_COUNT;
  const clusterName = options.localClusterName ?? HISTORY_STORE_TEST_CLUSTER;
  if (backend === 'sqlite') {
    const sqlite = new SQLiteEventStore(
      ':memory:',
      clusterName,
      options.initialFailoverVersion ?? 1,
      options.failoverVersionIncrement ?? 1,
      options.matchingTaskOutboxMode ?? 'enabled',
      shardCount,
    );
    context.after(() => sqlite.close());
    return { backend, store: asyncifySQLiteEventStore(sqlite), database: undefined };
  }
  const database = await createFreshDatabase(backend);
  const storeOptions: PostgresHistoryExecutionStoreOptions = {
    poolSize: 4,
    backgroundProcessor: false,
    ...options,
    historyShardCount: shardCount,
    localClusterName: clusterName,
  };
  let store: PostgresHistoryExecutionStore;
  try {
    store = backend === 'mysql'
      ? await connectMySqlHistoryExecutionStore(database.url, storeOptions)
      : await PostgresHistoryExecutionStore.connect(database.url, storeOptions);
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
  return { backend, store, database };
}
