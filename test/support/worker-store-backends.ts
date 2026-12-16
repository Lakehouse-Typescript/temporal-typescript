/**
 * Backends for the worker / workflow-rule persistence contract suites: the relational History store
 * (SQLite always; PostgreSQL and MySQL when their test URLs are set) and the Cassandra sub-stores
 * on the in-memory Cassandra fake. Each suite adapts its backend to one interface so the same
 * assertions run everywhere and backend differences surface as failures.
 */
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import type { NativeAsyncEventStore } from '../../src/persistence/store.js';
import { createFakeCassandra, type FakeCassandraConnection } from './cassandra-fake.js';
import {
  historyStoreBackends,
  historyStoreTestOptions,
  openHistoryStore,
  type HistoryStoreBackend,
  type HistoryStoreTestOptions,
} from './history-store-backends.js';

export type StoreContractBackend = HistoryStoreBackend | 'cassandra';

export const storeContractBackends: readonly StoreContractBackend[] = [...historyStoreBackends, 'cassandra'];

/** SQL backends skip when their URL is unset. */
function storeContractTestOptions(backend: StoreContractBackend): { skip: string | false; timeout: number } {
  return backend === 'cassandra' ? { skip: false, timeout: 120_000 } : historyStoreTestOptions(backend);
}

/** A suite can open a fresh database for every case, so its timeout applies to each test. */
export function storeContractSuiteOptions(backend: StoreContractBackend): { skip: string | false } {
  return { skip: storeContractTestOptions(backend).skip };
}

export function storeContractTest(backend: StoreContractBackend):
  (name: string, run: (context: TestContext) => void | Promise<void>) => Promise<void> {
  const { timeout } = storeContractTestOptions(backend);
  return (name, run) => test(name, { timeout }, run);
}

export type StoreContractTarget =
  | { backend: HistoryStoreBackend; history: NativeAsyncEventStore; fake: undefined }
  | { backend: 'cassandra'; history: undefined; fake: FakeCassandraConnection };

/**
 * Opens a fresh store for `backend`; it is closed (and its database dropped) when `context` ends.
 * `historyOptions` reach the PostgreSQL / MySQL store (e.g. `backgroundProcessor: true` to run
 * namespace deletion as the cluster leader).
 */
export async function openStoreContractTarget(
  context: Pick<TestContext, 'after'>,
  backend: StoreContractBackend,
  historyOptions: HistoryStoreTestOptions = {},
): Promise<StoreContractTarget> {
  if (backend === 'cassandra') {
    const fake = await createFakeCassandra();
    context.after(() => fake.close());
    return { backend, history: undefined, fake };
  }
  const { store } = await openHistoryStore(context, backend, historyOptions);
  return { backend, history: store, fake: undefined };
}

/**
 * Creates a namespace the relational stores accept writes for (they refuse writes to unknown
 * namespaces); on Cassandra the worker sub-stores only need a UUID.
 */
export async function createContractNamespace(target: StoreContractTarget): Promise<string> {
  const id = randomUUID();
  if (target.history) {
    await target.history.ensureNamespace({
      id,
      name: `contract-${id}`,
      description: '',
      ownerEmail: '',
      retentionSeconds: 86_400,
      createdAt: 1,
    });
  }
  return id;
}

/**
 * Makes the next statement (or `BATCH#n`) whose text matches `pattern` throw `simulated crash`;
 * statements before it run normally and the hook disarms itself after firing. Returns a function
 * that reports whether the crash fired.
 */
export function crashOnce(fake: FakeCassandraConnection, pattern: RegExp): () => boolean {
  let fired = false;
  fake.beforeExecute = query => {
    if (fired || !pattern.test(query.replace(/\s+/g, ' ').trim())) return;
    fired = true;
    fake.beforeExecute = undefined;
    throw new Error('simulated crash');
  };
  return () => fired;
}
