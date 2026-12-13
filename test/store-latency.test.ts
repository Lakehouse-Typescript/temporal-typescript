import assert from 'node:assert/strict';
import { test } from 'node:test';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { instrumentStoreLatency } from '../src/persistence/store-latency.js';
import { PrometheusRpcMetrics } from '../src/transport/metrics.js';

interface Recorded { operation: string; durationSeconds: number; failed: boolean }

class FakeStore {
  readonly #rows = new Map<string, string>([['a', 'alpha']]);
  readonly name = 'fake';

  get(id: string): string | undefined {
    return this.#rows.get(id);
  }

  fail(): never {
    throw new Error('constraint violated');
  }

  async load(id: string): Promise<string | undefined> {
    await new Promise(resolve => setTimeout(resolve, 5));
    return this.#rows.get(id);
  }

  async reject(): Promise<never> {
    await Promise.resolve();
    throw new Error('connection reset');
  }

  waitForChange(): Promise<'changed'> {
    return Promise.resolve('changed');
  }
}

test('every store call reports its method, duration and outcome, and the store behaves as before', async () => {
  const recorded: Recorded[] = [];
  const store = instrumentStoreLatency(new FakeStore(), (operation, durationSeconds, failed) => {
    recorded.push({ operation, durationSeconds, failed });
  });

  assert.equal(store.get('a'), 'alpha', 'methods run against the real store, private fields included');
  assert.throws(() => store.fail(), /constraint violated/);
  assert.equal(await store.load('a'), 'alpha');
  await assert.rejects(store.reject(), /connection reset/);
  assert.equal(await store.waitForChange(), 'changed');
  assert.equal(store.name, 'fake');
  assert.ok(store instanceof FakeStore);

  assert.deepEqual(recorded.map(({ operation, failed }) => [operation, failed]), [
    ['get', false], ['fail', true], ['load', false], ['reject', true],
  ], 'long polls are not timed');
  const load = recorded.find(entry => entry.operation === 'load')!;
  assert.ok(load.durationSeconds >= 0.003, `an async call is timed until it settles (${load.durationSeconds}s)`);
});

test('store calls appear as a per-operation latency histogram and error counter', async () => {
  const metrics = new PrometheusRpcMetrics();
  const sqlite = new SQLiteEventStore(':memory:', 'metrics-cluster');
  try {
    const store = instrumentStoreLatency(asyncifySQLiteEventStore(sqlite),
      (operation, seconds, failed) => metrics.recordPersistenceOperation(operation, seconds, failed));
    await store.ensureNamespace({
      id: 'orders-id', name: 'orders', description: '', ownerEmail: '', retentionSeconds: 86_400, createdAt: Date.now(),
    });
    assert.equal((await store.getNamespaceByName('orders'))?.name, 'orders');
  } finally {
    sqlite.close();
  }

  // Fixed durations for the bucket checks: a real call's duration depends on the machine's load.
  metrics.recordPersistenceOperation('listHistory', 0.001, false);
  metrics.recordPersistenceOperation('listHistory', 0.003, true);

  const text = metrics.render();
  assert.match(text, /^# TYPE temporal_persistence_latency_seconds histogram$/m);
  assert.match(text, /^temporal_persistence_latency_seconds_count\{operation="ensureNamespace"\} 1$/m);
  assert.match(text, /^temporal_persistence_latency_seconds_count\{operation="getNamespaceByName"\} 1$/m);
  assert.match(text, /^temporal_persistence_errors_total\{operation="getNamespaceByName"\} 0$/m);
  assert.match(text, /^temporal_persistence_latency_seconds_bucket\{operation="listHistory",le="0\.0025"\} 1$/m,
    'buckets are cumulative: the 3 ms call is not counted at 2.5 ms');
  assert.match(text, /^temporal_persistence_latency_seconds_bucket\{operation="listHistory",le="0\.005"\} 2$/m);
  assert.match(text, /^temporal_persistence_latency_seconds_bucket\{operation="listHistory",le="\+Inf"\} 2$/m);
  assert.match(text, /^temporal_persistence_errors_total\{operation="listHistory"\} 1$/m);
});
