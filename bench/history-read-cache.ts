/**
 * Run with node --import tsx bench/history-read-cache.ts. Measures the cache without database or RPC latency.
 * Frozen views model a run already read by a worker. Cold reads include copying bytes from the in-memory store.
 */
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { HistoryReadCache } from '../src/history/history-read-cache.js';
import { markerEvent, workflowKey } from '../test/support/history-contract-fixtures.js';

async function measure(label: string, iterations: number, run: () => Promise<unknown>): Promise<void> {
  for (let i = 0; i < Math.min(iterations, 20); i++) await run();
  const samples: number[] = [];
  for (let sample = 0; sample < 7; sample++) {
    const start = performance.now();
    for (let i = 0; i < iterations; i++) await run();
    samples.push((performance.now() - start) * 1_000 / iterations);
  }
  samples.sort((a, b) => a - b);
  console.log(`${label}: ${samples[3]!.toFixed(2)} us/op (median of 7 batches)`);
}

for (const count of [1_000, 10_000]) {
  const key = workflowKey('bench', 'history-cache');
  const events = Array.from({ length: count }, (_, i) => markerEvent(i + 1));
  const cache = new HistoryReadCache({
    getWorkflowHistoryReadVersion: () => String(count + 1),
    listHistory: async () => events.map(event => Uint8Array.from(event)),
    listHistoryPage: async () => { throw new Error('unexpected page miss'); },
  });
  console.log(`${count} events`);
  await measure('cold view', 6, () => {
    cache.clear();
    return cache.listHistoryView(key);
  });
  const view = await cache.listHistoryView(key);
  assert.ok(Object.isFrozen(view));
  assert.deepEqual(await cache.listHistory(key), view);
  assert.deepEqual(await cache.listHistoryPage(key, 0, count), view);
  assert.deepEqual(await cache.listHistoryPage(key, 100, 512), view.slice(100, 612));
  await measure('mutable copy', 500, () => cache.listHistory(key));
  await measure('full page', 500, () => cache.listHistoryPage(key, 0, count));
  await measure('partial page', 500, () => cache.listHistoryPage(key, 100, 512));
  const snapshot = Object.freeze([...view, markerEvent(count + 1)]);
  const version = String(count + 2);
  const transaction = { getWorkflowHistoryReadVersion: async () => version };
  await measure('remember task snapshot', 50, () => cache.rememberTaskStartHistory(key, transaction, snapshot, version));
  assert.equal((await cache.taskStartHistory(key, transaction)).history, snapshot);
}
